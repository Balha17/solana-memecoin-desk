#!/usr/bin/env python3
"""Top20-recheck watchlist poller (built 2026-12-13, user-approved
audit fix; evidence GAS 2026-12-12: Top20-only skip at $40,953, the
re-check only arrived ~46 min later at the $129K peak when insiders/
targeting had already failed — the 20-min re-check window existed but
nothing woke the full check while the tape was rising).

Polls every 60s. Reads live `top20-recheck` entries from the shared
suppression state (20-min TTL, written by full-check workers with
baseline MC/liq since 2026-12-13). For those CAs ONLY, one DexScreener
read each; zero API calls when the watchlist is empty. Wakes the agent
ONLY when a watchlist token shows MC + liquidity both rising vs its
skip baseline (MC at least +1% to ignore print noise; or both rising
vs the last watchlist read when no baseline was recorded) AND it is
still in the entry band (MC $20K-$150K, liq >= $10K, m5 > -20%).
Expired entries expire silently (suppression.load prunes by TTL).
One wake per watchlist entry (dedupe by CA + entry ts in own state);
after the wake, the existing suppression logic governs (entry, or
second Top20-only fail -> normal 1h top10 suppression).

This script never enters, never books, never changes a gate: the wake
worker runs the FULL check; entry still requires Top20 <=30% highest
vote + every other gate + MC/liq rising together.

State: ~/hooks/state/top20-recheck-watch/state.json
  {ca: {"entry_ts": int, "woken": bool, "last_mc": float, "last_liq": float}}
Dry run (HATCH_HOOK_DRY_RUN=1) never writes state.
Prints one JSON object: {"wake": bool, "candidates": [...], "checked": n}
"""
import json
import os
import sys
import time
import urllib.request

HOME = os.path.expanduser("~")
sys.path.insert(0, os.path.join(HOME, "hooks", "scripts"))
import suppression  # noqa: E402

STATE_DIR = os.path.join(HOME, "hooks", "state", "top20-recheck-watch")
STATE_FILE = os.path.join(STATE_DIR, "state.json")
DRY_RUN = os.environ.get("HATCH_HOOK_DRY_RUN") == "1"

MC_MIN, MC_MAX, LIQ_MIN, M5_MIN = 50000, 150000, 10000, -20.0


def fetch_tape(ca):
    """Main-pair (max liquidity) MC/liq/m5 from DexScreener, or None."""
    req = urllib.request.Request(
        f"https://api.dexscreener.com/latest/dex/tokens/{ca}",
        headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=10) as r:
        data = json.load(r)
    pairs = [p for p in (data.get("pairs") or [])
             if p.get("chainId") == "solana"]
    if not pairs:
        return None
    main = max(pairs, key=lambda p: (p.get("liquidity") or {}).get("usd") or 0)
    mc = main.get("marketCap") or main.get("fdv")
    liq = (main.get("liquidity") or {}).get("usd")
    m5 = (main.get("priceChange") or {}).get("m5")
    if not mc or not liq:
        return None
    return {"mc": float(mc), "liq": float(liq),
            "m5": float(m5) if m5 is not None else None,
            "symbol": (main.get("baseToken") or {}).get("symbol")}


def _load_state():
    try:
        with open(STATE_FILE) as f:
            d = json.load(f)
            return d if isinstance(d, dict) else {}
    except Exception:
        return {}


def _save_state(state):
    if DRY_RUN:
        return
    os.makedirs(STATE_DIR, exist_ok=True)
    tmp = STATE_FILE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(state, f)
    os.replace(tmp, STATE_FILE)


def evaluate(entries, state, fetch=fetch_tape, now=None):
    """entries: {ca: suppression entry} live top20-recheck only.
    Returns (candidates, new_state, checked). Pure given fetch."""
    now = now if now is not None else time.time()
    candidates, checked = [], 0
    new_state = {}
    for ca, entry in entries.items():
        prev = state.get(ca) or {}
        same_entry = prev.get("entry_ts") == entry.get("ts")
        rec = {"entry_ts": entry.get("ts"),
               "woken": bool(prev.get("woken")) if same_entry else False,
               "last_mc": prev.get("last_mc") if same_entry else None,
               "last_liq": prev.get("last_liq") if same_entry else None}
        new_state[ca] = rec
        if rec["woken"]:
            continue  # dedupe: one wake per watchlist entry
        if entry.get("reason") == "age-defer":
            # Age-defer recheck (2026-12-21): wake once after wake_after
            # (pair age ~62m) if still in band; worker full-checks and
            # enforces MC+liq rising + all gates. No rising-vs-baseline
            # requirement here so a flat-but-alive tape still rechecks.
            wake_after = entry.get("wake_after") or (entry.get("ts", now) + 1800)
            if now < wake_after:
                continue
            checked += 1
            try:
                tape = fetch(ca)
            except Exception:
                tape = None
            if not tape:
                continue
            rec["last_mc"], rec["last_liq"] = tape["mc"], tape["liq"]
            in_band = (MC_MIN <= tape["mc"] <= MC_MAX
                       and tape["liq"] >= LIQ_MIN
                       and (tape["m5"] is None or tape["m5"] > M5_MIN))
            if in_band:
                rec["woken"] = True
                candidates.append({
                    "ca": ca,
                    "symbol": entry.get("symbol") or tape.get("symbol"),
                    "reason": "age-defer-recheck",
                    "baseline_mc": entry.get("baseline_mc"),
                    "baseline_liq": entry.get("baseline_liq"),
                    "mc": tape["mc"], "liq": tape["liq"], "m5": tape["m5"],
                    "skip_ts": entry.get("ts"),
                    "age_secs": int(now - entry.get("ts", now)),
                })
            continue
        checked += 1
        try:
            tape = fetch(ca)
        except Exception:
            tape = None
        if not tape:
            continue
        base_mc = entry.get("baseline_mc") or rec["last_mc"]
        base_liq = entry.get("baseline_liq") or rec["last_liq"]
        rec["last_mc"], rec["last_liq"] = tape["mc"], tape["liq"]
        if base_mc is None or base_liq is None:
            continue  # first read becomes the baseline, no wake yet
        rising = tape["mc"] >= base_mc * 1.01 and tape["liq"] > base_liq
        in_band = (MC_MIN <= tape["mc"] <= MC_MAX
                   and tape["liq"] >= LIQ_MIN
                   and (tape["m5"] is None or tape["m5"] > M5_MIN))
        if rising and in_band:
            rec["woken"] = True
            candidates.append({
                "ca": ca,
                "symbol": entry.get("symbol") or tape.get("symbol"),
                "reason": "top20-recheck-watchlist",
                "baseline_mc": base_mc, "baseline_liq": base_liq,
                "mc": tape["mc"], "liq": tape["liq"], "m5": tape["m5"],
                "skip_ts": entry.get("ts"),
                "age_secs": int(now - entry.get("ts", now)),
            })
    return candidates, new_state, checked


def main():
    entries = {ca: e for ca, e in suppression.load().items()
               if e.get("reason") in ("top20-recheck", "age-defer")}
    if not entries:
        # Zero API calls; still prune own state of expired entries.
        if _load_state():
            _save_state({})
        print(json.dumps({"wake": False, "candidates": [], "checked": 0}))
        return 0
    candidates, new_state, checked = evaluate(entries, _load_state())
    _save_state(new_state)
    print(json.dumps({"wake": bool(candidates),
                      "candidates": candidates, "checked": checked}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
