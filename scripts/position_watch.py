#!/usr/bin/env python3
"""Fast script position-watch for the paper-trading desk (built 2026-12-11,
user-approved; tightened 30s -> 5s same day per user request for per-second
watching — 5s is the hook system's minimum poll interval). Polls DexScreener
every ~5s for open paper positions and
wakes the agent ONLY on an exit trigger, replacing the blind window of the
1-minute agent watch cron for rug/2x/stop detection (OWLS rugged -91.7%
unseen in 8 min; STC 1.91x -> -97% in ~3 min). Exit RULES are unchanged —
this script only detects; the wake worker verifies live and books the exit.

State: ~/hooks/state/position-watch/positions.json — list of open positions
written by the entry worker, removed by whoever books the exit:
  {ca, symbol, slot, entry_mc, entry_liq, entry_ts, target_mc, stop_mc,
   last_mc, last_ts, peak_mc, woken: {trigger: ts}}
No positions -> silent, zero API calls, near-zero cost.

Triggers (any one wakes):
  target_2x     mc >= target_mc (2x entry)
  stop          mc <= stop_mc (0.6x entry, -40%)
  dump_interread inter-read move < -25% vs previous poll (<=3 min old)
  dump_m5       DexScreener m5 < -25%
  liq_removed   liquidity <= 50% of entry liquidity
  quote_removed SOL quote reserve <= 50% of first-seen quote reserve
  quote_dump    inter-read SOL quote reserve drop > 25% (<=3 min old)
  stop_jupiter / target_jupiter
                Jupiter mcap breaches stop/target before DexScreener.
                JUPITER-TOUCH RULE (user-approved 2026-12-16 "Booki 3al
                Jupiter touch", after Enrique Dex peak $75,506 missed the
                $75,574 target by $68 while Jupiter touched $76,119.88,
                then rugged -96.85%): target_jupiter books the 2x exit at
                the Jupiter MC (trigger logged target_2x_jupiter) IF the
                on-chain quote vault reserve is healthy (>=50% of
                entry_reserve/entry_quote); collapsed reserve = no fake
                2x, rug/liquidity exit path applies. DexScreener >= target
                still books as target_2x. Worker verifies vault on-chain.

RUG-WATCH v1 (2026-12-12, user-approved): quote-reserve tracking uses
DexScreener liquidity.quote (SOL amount in the main pair) — a liquidity
pull shows there even when USD liquidity is distorted by price. Applied
ONLY when the pair quote token is SOL/WSOL; other quotes are logged in
state (quote_symbol) and ignored. entry_quote is first-seen (first poll
after entry), not a true entry print. Jupiter corroboration is fetched
at most once per 10s per position and ONLY when m5 is negative or MC is
within 25% above stop / 20% below target (keyless limit 0.5 rps; max 2
positions => <=0.2 rps). Jupiter only wakes the worker, who live-
verifies before booking — it never books anything itself. All new legs
fail open on missing data / fetch errors.
A trigger re-wakes at most every 5 min while the position stays in state,
so a failed exit booking cannot spam, but also cannot be lost.

RUG-WATCH v2 (2026-12-12, user-approved): rug_watch_daemon.py holds a
Solana websocket accountSubscribe on each open position's SOL vault and
writes ws-triggers.json the moment the on-chain SOL reserve collapses
(ws_quote_removed <=50% first-seen, ws_quote_dump >25% single update).
This script surfaces fresh ws triggers for open CAs as wake triggers
(same 5-min rewake guard; worker live-verifies before booking). The
daemon heartbeat (ws-status.json) is checked when positions exist: if
stale >60s, this script makes ONE bounded recovery attempt (install
unit copy from ~/hooks/systemd/ if missing + systemctl start) and
fails open to the normal 5s polling either way — stale ws state is
never trusted silently.

Prints one JSON object: {"wake": bool, "triggers": [...], "positions": n}
Dry run (HATCH_HOOK_DRY_RUN=1) never writes state.
"""
import json
import os
import shutil
import subprocess
import time
import urllib.request

import positions_store
import shadow_track

HOME = os.path.expanduser("~")
STATE_DIR = os.path.join(HOME, "hooks", "state", "position-watch")
STATE_FILE = os.environ.get("POSITIONS_FILE") or os.path.join(STATE_DIR, "positions.json")
DRY_RUN = os.environ.get("HATCH_HOOK_DRY_RUN") == "1"
REWAKE_SECS = 300
WSOL = "So11111111111111111111111111111111111111112"
JUP_MIN_INTERVAL = 10  # secs between Jupiter fetches per position
WS_TRIGGERS_FILE = os.path.join(STATE_DIR, "ws-triggers.json")
WS_STATUS_FILE = os.path.join(STATE_DIR, "ws-status.json")
WS_UNIT_SRC = os.path.join(HOME, "hooks", "systemd", "rug-watch.service")
WS_UNIT_DST = "/etc/systemd/system/rug-watch.service"
WS_STALE_SECS = 60


def load_ws_triggers():
    try:
        with open(WS_TRIGGERS_FILE) as f:
            data = json.load(f)
        return data.get("triggers") or []
    except Exception:
        return []


def ws_daemon_stale(now):
    try:
        with open(WS_STATUS_FILE) as f:
            return now - (json.load(f).get("ts") or 0) > WS_STALE_SECS
    except Exception:
        return True


def try_recover_daemon():
    """One bounded recovery attempt; fail open. Covers VM replacement
    (unit copy under home survives, /etc copy may not)."""
    if DRY_RUN:
        return "dry-run"
    try:
        if not os.path.exists(WS_UNIT_DST) and os.path.exists(WS_UNIT_SRC):
            shutil.copyfile(WS_UNIT_SRC, WS_UNIT_DST)
            subprocess.run(["systemctl", "daemon-reload"],
                           timeout=10, capture_output=True)
            subprocess.run(["systemctl", "enable", "rug-watch.service"],
                           timeout=10, capture_output=True)
        r = subprocess.run(["systemctl", "start", "rug-watch.service"],
                           timeout=10, capture_output=True, text=True)
        return f"start rc={r.returncode}"
    except Exception as e:
        return f"recovery failed: {e}"


def load_positions():
    try:
        return positions_store.list_positions(STATE_FILE)
    except Exception:
        return []


def save_field_updates(updates):
    """Merge this poll's changed fields per CA under the store lock
    (2026-12-16 race fix): fresh read inside the lock, so a position
    added/removed since our poll read is never dropped or resurrected
    by writing back a stale whole list."""
    if DRY_RUN:
        return None
    errors = []
    for ca, fields in updates.items():
        if not fields:
            continue
        try:
            positions_store.update_fields(ca, fields, STATE_FILE)
        except Exception as e:
            errors.append(f"update {ca[:6]}: {e}")
    return "; ".join(errors) or None


def fetch_pair(ca):
    req = urllib.request.Request(
        f"https://api.dexscreener.com/latest/dex/tokens/{ca}",
        headers={"User-Agent": "Mozilla/5.0"},
    )
    with urllib.request.urlopen(req, timeout=10) as r:
        detail = json.load(r)
    pairs = (detail or {}).get("pairs") or []
    sol = [p for p in pairs if p.get("chainId") == "solana"]
    pool = sol if sol else pairs
    if not pool:
        return None
    return max(pool, key=lambda p: (p.get("liquidity") or {}).get("usd") or 0)


def fetch_jupiter_mcap(ca):
    """Jupiter mcap for CA, or None on any error (fail open)."""
    req = urllib.request.Request(
        f"https://api.jup.ag/tokens/v2/search?query={ca}",
        headers={"User-Agent": "Mozilla/5.0",
                 "Accept": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=5) as r:
        data = json.load(r)
    rows = data if isinstance(data, list) else []
    for row in rows:
        if isinstance(row, dict) and row.get("id") == ca:
            return row.get("mcap") or row.get("fdv")
    # No exact id match: accept a single-row answer, else unknown.
    if len(rows) == 1 and isinstance(rows[0], dict):
        return rows[0].get("mcap") or rows[0].get("fdv")
    return None



def jupiter_touch_decision(jup_mc, target_mc, vault_reserve, entry_reserve,
                           dex_mc):
    """Jupiter-touch booking decision (2026-12-16 user-approved).
    Returns action string; the wake worker still verifies the vault
    on-chain before booking (script payload reserve is DexScreener
    quote, preliminary only, can lag a rug ~1 min per POICHONK)."""
    if dex_mc and target_mc and dex_mc >= target_mc:
        return "book_target_2x"
    if not jup_mc or not target_mc or jup_mc < target_mc:
        return "silent"
    if vault_reserve is None or not entry_reserve:
        return "verify_vault_onchain"
    if vault_reserve >= entry_reserve * 0.5:
        return "book_target_2x_jupiter"
    return "rug_path_no_fake_2x"


def shadow_poll(now):
    """SHADOW open-exit tracking (2026-12-21, user-approved): tokens whose
    live 2x exit already booked keep being polled (<=1 fetch/min each,
    4h window) to measure a hypothetical trailing exit. Never wakes,
    never books anything live, fails open. See shadow_track.py."""
    def fetch_mc(ca):
        pair = fetch_pair(ca)
        if not pair:
            return None
        return pair.get("marketCap") or pair.get("fdv") or None
    return shadow_track.poll_due(fetch_mc, now=now, dry_run=DRY_RUN)


def main():
    positions = load_positions()
    result = {"wake": False, "triggers": [], "positions": len(positions),
              "error": None}
    now = time.time()
    result["shadow"] = shadow_poll(now)
    if not positions:
        print(json.dumps(result))
        return
    field_updates = {}
    # Rug-watch v2: daemon heartbeat + fresh on-chain triggers.
    if ws_daemon_stale(now):
        result["ws_daemon"] = "stale: " + try_recover_daemon()
    ws_fresh = {}
    for t in load_ws_triggers():
        age_ms = now * 1000 - (t.get("detected_ts_ms") or 0)
        if 0 <= age_ms <= 600_000 and t.get("ca"):
            ws_fresh.setdefault(t["ca"], []).append(t)
    for pos in positions:
        ca = pos.get("ca")
        if not ca:
            continue
        upd = field_updates.setdefault(ca, {})

        def setf(key, value, _pos=pos, _upd=upd):
            _pos[key] = value
            _upd[key] = value
        try:
            pair = fetch_pair(ca)
        except Exception as e:
            result["error"] = f"fetch {ca[:6]}: {e}"
            continue
        if pair is None:
            continue
        mc = pair.get("marketCap") or pair.get("fdv") or 0
        liq = (pair.get("liquidity") or {}).get("usd") or 0
        m5 = (pair.get("priceChange") or {}).get("m5")
        if not mc:
            continue
        entry_mc = pos.get("entry_mc") or mc
        target = pos.get("target_mc") or entry_mc * 2
        stop = pos.get("stop_mc") or entry_mc * 0.6
        entry_liq = pos.get("entry_liq") or liq
        last_mc = pos.get("last_mc")
        last_ts = pos.get("last_ts") or 0

        fired = []
        if mc >= target:
            fired.append("target_2x")
        if mc <= stop:
            fired.append("stop")
        if last_mc and (now - last_ts) <= 180 and mc < last_mc * 0.75:
            fired.append("dump_interread")
        if m5 is not None and m5 < -25.0:
            fired.append("dump_m5")
        if entry_liq and liq <= entry_liq * 0.5:
            fired.append("liq_removed")

        # --- Rug-watch v1: SOL quote reserve ---
        liq_obj = pair.get("liquidity") or {}
        quote_amt = liq_obj.get("quote")
        qt = pair.get("quoteToken") or {}
        quote_symbol = qt.get("symbol")
        is_sol_quote = (qt.get("address") == WSOL
                        or (quote_symbol or "").upper() in ("SOL", "WSOL"))
        setf("quote_symbol", quote_symbol)
        last_quote = pos.get("last_quote")
        if is_sol_quote and quote_amt:
            if not pos.get("entry_quote"):
                setf("entry_quote", quote_amt)
            entry_quote = pos.get("entry_quote") or quote_amt
            if quote_amt <= entry_quote * 0.5:
                fired.append("quote_removed")
            if (last_quote and (now - last_ts) <= 180
                    and quote_amt < last_quote * 0.75):
                fired.append("quote_dump")
            setf("last_quote", quote_amt)
        # --- Rug-watch v1: Jupiter corroboration (rate-safe) ---
        jup_mc = None
        near_edge = (mc <= stop * 1.25) or (mc >= target * 0.8)
        if ((m5 is not None and m5 < 0) or near_edge) and \
                now - (pos.get("last_jup_ts") or 0) >= JUP_MIN_INTERVAL:
            setf("last_jup_ts", now)
            try:
                jup_mc = fetch_jupiter_mcap(ca)
            except Exception:
                jup_mc = None  # fail open
            if jup_mc:
                setf("last_jup_mc", jup_mc)
                if jup_mc <= stop and mc > stop:
                    fired.append("stop_jupiter")
                if jup_mc >= target and mc < target:
                    fired.append("target_jupiter")

        ws_detail = {}
        for t in ws_fresh.get(ca, []):
            name = t.get("trigger")
            if name in ("ws_quote_removed", "ws_quote_dump"):
                if name not in fired:
                    fired.append(name)
                ws_detail[name] = t

        # Fix pack A 2026-12-14: update peak BEFORE building trigger
        # payloads so peak_mc/peak_multiple ride the wake (exit worker
        # logs peak in paper log + trade ledger).
        setf("peak_mc", max(pos.get("peak_mc") or mc, mc))
        woken = pos.setdefault("woken", {})
        for trig in fired:
            if now - (woken.get(trig) or 0) >= REWAKE_SECS:
                woken[trig] = now
                upd.setdefault("woken", {})[trig] = now
                result["triggers"].append({
                    "ca": ca,
                    "symbol": pos.get("symbol") or "?",
                    "slot": pos.get("slot"),
                    "trigger": trig,
                    "entry_mc": entry_mc,
                    "mc": mc,
                    "liq": liq,
                    "m5": m5,
                    "target_mc": target,
                    "stop_mc": stop,
                    "pnl_pct": round((mc / entry_mc - 1) * 100, 1),
                    "peak_mc": pos.get("peak_mc"),
                    "peak_multiple": round(pos["peak_mc"] / entry_mc, 3) if entry_mc else None,
                    "quote": quote_amt if is_sol_quote else None,
                    "entry_quote": pos.get("entry_quote"),
                    "quote_symbol": quote_symbol,
                    "jup_mc": jup_mc,
                    "reserve_pct_of_entry": (
                        round(quote_amt / pos["entry_quote"] * 100, 1)
                        if is_sol_quote and quote_amt and pos.get("entry_quote")
                        else None),
                    "jup_touch_decision_prelim": (
                        jupiter_touch_decision(
                            jup_mc, target,
                            quote_amt if is_sol_quote else None,
                            pos.get("entry_quote"), mc)
                        if trig == "target_jupiter" else None),
                    "ws": ws_detail.get(trig),
                })
        setf("last_mc", mc)
        setf("last_ts", now)
        setf("peak_mc", max(pos.get("peak_mc") or mc, mc))
    if field_updates:
        err = save_field_updates(field_updates)
        if err and not result["error"]:
            result["error"] = err
    result["wake"] = len(result["triggers"]) > 0
    print(json.dumps(result))


if __name__ == "__main__":
    main()
