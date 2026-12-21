#!/usr/bin/env python3
"""Migration-watch hook script (built 2026-12-20, user-approved;
companion to migration_listener.py).

Polls every 5s. Reads graduations queued by the listener daemon
(~/hooks/state/migration-watch/pending.json) and applies the SAME
cheap filter + RugCheck pre-screen as gmgn/anaxer/defined pollers
(imported from gmgn_watch.py, not re-implemented): MC $50K-$150K,
liq >=$10K, 1h vol >=$5K, 1h buys >=20, -10% < 1h chg <1000%,
pair age <24h. Deliberately NO 5-min pair-age deferral: waking
seconds after graduation is this skill's whole point, and the full
gate prompt's graduation-age guard already governs young pairs.
No gate is changed or loosened; the wake worker runs the identical
full check (devMints<=20 hard gate included).

Per queued CA:
  - suppressed (suppression.py) or already an open position or
    already woken by this hook in 24h -> resolve, no wake.
  - DexScreener has no pair yet (indexing lag) -> keep pending,
    retry at most every 15s per CA, expire after 10 min.
  - cheap filter fail -> resolve as cheap_fail (pollers /
    resurrection may still surface it later; nothing suppressed).
  - m5 < -10% at read -> keep pending (dip may recover), expire
    after 10 min like anaxer m5 deferral.
  - RugCheck pre-screen False -> resolve prescreen_rejected;
    None + seeded shape -> keep pending (LP leak fix parity).
  - pass -> candidate in wake payload (max 3 per wake; extras stay
    pending for the next poll), marked woken in own state.

Every resolution appends to measurements.jsonl (shared with the
daemon) so the nightly audit can count: detected -> queued ->
cheap_pass/woken -> entered (join ca to trade-ledger.jsonl), plus
secs_since_graduation at wake and cheap_fail reasons. Audit should
report migration wakes separately for the first week (measured
alone per user instruction) and flag wake-noise if cheap_pass
wakes mostly die on gates the pre-screen cannot see.

Daemon supervision: heartbeat status.json stale >60s -> ONE bounded
recovery attempt (install unit copy from ~/hooks/systemd/ if
missing + systemctl start), mirroring position_watch.py; fail open
either way, polling discovery is untouched.

State: ~/hooks/state/migration-watch/{pending,state,status}.json,
measurements.jsonl. Dry run (HATCH_HOOK_DRY_RUN=1) writes nothing.
Prints {"wake": bool, "candidates": [...], "checked": n}.
"""
import json
import os
import shutil
import subprocess
import sys
import time

HOME = os.path.expanduser("~")
sys.path.insert(0, os.path.join(HOME, "hooks", "scripts"))
import suppression  # noqa: E402
from gmgn_watch import (fetch_json, main_pair, metrics_from_pair,  # noqa: E402
                        passes, rugcheck_prescreen, seeded_shape)

STATE_DIR = os.path.join(HOME, "hooks", "state", "migration-watch")
PENDING_FILE = os.path.join(STATE_DIR, "pending.json")
STATE_FILE = os.path.join(STATE_DIR, "state.json")
STATUS_FILE = os.path.join(STATE_DIR, "status.json")
MEASURE_FILE = os.path.join(STATE_DIR, "measurements.jsonl")
POSITIONS_FILE = os.path.join(
    HOME, "hooks", "state", "position-watch", "positions.json")
UNIT_SRC = os.path.join(HOME, "hooks", "systemd",
                        "migration-watch.service")
UNIT_DST = "/etc/systemd/system/migration-watch.service"
DRY_RUN = os.environ.get("HATCH_HOOK_DRY_RUN") == "1"
PENDING_TTL = 600
RETRY_SECS = 15
WOKEN_DEDUPE_SECS = 86400
MAX_WAKE = 3
DAEMON_STALE_SECS = 60


def load_json(path, default):
    try:
        with open(path) as f:
            d = json.load(f)
            return d if isinstance(d, type(default)) else default
    except Exception:
        return default


def save_json(path, data):
    if DRY_RUN:
        return
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(data, f)
    os.replace(tmp, path)


def measure(event, ca, **kw):
    if DRY_RUN:
        return
    try:
        os.makedirs(STATE_DIR, exist_ok=True)
        with open(MEASURE_FILE, "a") as f:
            f.write(json.dumps(
                {"ts": time.time(), "event": event, "ca": ca, **kw})
                + "\n")
    except Exception:
        pass


def daemon_stale(now):
    try:
        with open(STATUS_FILE) as f:
            return now - (json.load(f).get("ts") or 0) \
                > DAEMON_STALE_SECS
    except Exception:
        return True


def try_recover_daemon():
    if DRY_RUN:
        return "dry-run"
    try:
        if not os.path.exists(UNIT_DST) and os.path.exists(UNIT_SRC):
            shutil.copyfile(UNIT_SRC, UNIT_DST)
            subprocess.run(["systemctl", "daemon-reload"],
                           timeout=10, capture_output=True)
            subprocess.run(["systemctl", "enable",
                            "migration-watch.service"],
                           timeout=10, capture_output=True)
        r = subprocess.run(["systemctl", "start",
                            "migration-watch.service"],
                           timeout=10, capture_output=True, text=True)
        return f"start rc={r.returncode}"
    except Exception as e:
        return f"recovery failed: {e}"


def evaluate(pending, state, now=None, fetch_detail=None,
             prescreen=None, is_suppressed=None, position_cas=None):
    """Pure given injected fetch/prescreen. Returns
    (candidates, new_pending, new_state, checked, resolutions)
    where resolutions = [(event, ca, kw)] for measurement log."""
    now = now if now is not None else time.time()
    fetch_detail = fetch_detail or (
        lambda ca: fetch_json(
            f"https://api.dexscreener.com/latest/dex/tokens/{ca}"))
    prescreen = prescreen or rugcheck_prescreen
    is_suppressed = is_suppressed or suppression.is_suppressed
    if position_cas is None:
        position_cas = {p.get("ca") for p in
                        load_json(POSITIONS_FILE, [])
                        if isinstance(p, dict)}
    candidates, resolutions = [], []
    new_pending = {}
    woken = {ca: ts for ca, ts in (state.get("woken") or {}).items()
             if now - ts < WOKEN_DEDUPE_SECS}
    last_try = dict(state.get("last_try") or {})
    checked = 0
    for ca, entry in sorted(
            pending.items(),
            key=lambda kv: kv[1].get("detected_ts") or 0):
        detected = entry.get("detected_ts") or now
        age = now - detected
        base = {"kind": entry.get("kind"),
                "signature": entry.get("signature"),
                "secs_since_graduation": round(age, 1)}
        if age > PENDING_TTL:
            resolutions.append(("expired", ca, base))
            continue
        if ca in position_cas:
            resolutions.append(("position_skip", ca, base))
            continue
        if ca in woken:
            resolutions.append(("already_woken", ca, base))
            continue
        if is_suppressed(ca):
            resolutions.append(("suppressed_skip", ca, base))
            continue
        if now - last_try.get(ca, 0) < RETRY_SECS and \
                entry.get("tried"):
            new_pending[ca] = entry
            continue
        checked += 1
        last_try[ca] = now
        entry = {**entry, "tried": True}
        try:
            detail = fetch_detail(ca)
        except Exception:
            detail = None
        pair = main_pair(detail)
        if pair is None:
            new_pending[ca] = entry  # indexing lag; retry till TTL
            continue
        m = metrics_from_pair(pair)
        symbol = (pair.get("baseToken") or {}).get("symbol") or "?"
        if not passes(m) and age < 120 and m["liq"] < 10000:
            # Indexing grace (live evidence 2026-12-20 first queue:
            # HHMvsTo3...pump at Complete+1.2s, DexScreener main pair
            # was still the dead bonding-curve pair, mc $36 liq $0):
            # a sub-$10K-liquidity read in the first 2 min is the
            # pre-migration pair, not a verdict. Retry till the
            # PumpSwap pair indexes; genuine dumps resolve at 120s.
            new_pending[ca] = entry
            continue
        if not passes(m):
            resolutions.append(("cheap_fail", ca,
                                {**base, "symbol": symbol, **m}))
            continue
        if m.get("chg_m5") is not None and m["chg_m5"] < -10.0:
            new_pending[ca] = entry  # m5 dip deferral, anaxer parity
            continue
        pre = prescreen(ca)
        if pre is None and seeded_shape(m):
            new_pending[ca] = entry
            continue
        if pre is False:
            resolutions.append(("prescreen_rejected", ca,
                                {**base, "symbol": symbol, **m}))
            continue
        if len(candidates) >= MAX_WAKE:
            new_pending[ca] = entry  # wake next poll, still fresh
            continue
        woken[ca] = now
        candidates.append({
            "symbol": symbol, "ca": ca, "source": "migration-listener",
            **m,
            "migration": {
                "kind": entry.get("kind"),
                "signature": entry.get("signature"),
                "detected_ts": detected,
                "secs_since_graduation": round(age, 1),
                "pair_age_secs": round(m["age_h"] * 3600),
            },
        })
        resolutions.append(("woken", ca,
                            {**base, "symbol": symbol, **m}))
    new_state = {"woken": woken,
                 "last_try": {ca: ts for ca, ts in last_try.items()
                              if ca in new_pending}}
    return candidates, new_pending, new_state, checked, resolutions


def main():
    now = time.time()
    recovery = None
    if daemon_stale(now):
        recovery = try_recover_daemon()
    pending = load_json(PENDING_FILE, {})
    if not pending:
        print(json.dumps({"wake": False, "candidates": [],
                          "checked": 0, "recovery": recovery}))
        return 0
    candidates, new_pending, new_state, checked, resolutions = \
        evaluate(pending, load_json(STATE_FILE, {}), now=now)
    for event, ca, kw in resolutions:
        measure(event, ca, **kw)
    # Merge: daemon may have queued new CAs while we evaluated.
    current = load_json(PENDING_FILE, {})
    for ca, entry in current.items():
        if ca not in pending:
            new_pending[ca] = entry
    save_json(PENDING_FILE, new_pending)
    save_json(STATE_FILE, new_state)
    print(json.dumps({"wake": bool(candidates),
                      "candidates": candidates, "checked": checked,
                      "recovery": recovery}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
