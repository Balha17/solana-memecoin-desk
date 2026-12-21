#!/usr/bin/env python3
"""SHADOW variable sizing + SHADOW open-exit tracking (built 2026-12-21,
user-approved: "Shadow el sizing w el exit el maftou7, live yab9a $10 w 2x").

Instrumentation ONLY. Live behavior is unchanged: $10/trade, sell 100% at
2x, stop -40%, all gates unchanged. Nothing here gates, sizes, enters, or
exits a live position; results feed learning_report.py counters only, and
any live sizing/open-exit decision goes to the user after the review point
(20-30 scored entries / 10 tracked 2x wins).

1) Shadow sizing tiers (from confidence score at entry):
     score < 70  -> $5    (marginal book, hypothetical half size)
     70 <= score < 85 -> $10  (same as live)
     score >= 85 -> $15   (clean book, hypothetical 1.5x size)
     no score    -> null  (unscored entries are never shadow-sized/backfilled)
   Shadow PnL at exit = actual return applied to the shadow size
   (computed in learning_report.py from ledger entry/exit pairs).

2) Shadow open exit: after a live 2x exit is booked (target_2x or
   target_2x_jupiter), the token keeps being tracked for a bounded 4h
   window to measure what an open/trailing exit would have captured.
   Hypothetical rule: trailing stop -25% from the post-exit peak
   (peak starts at the booked exit MC); first poll at/below 0.75x peak
   is the hypothetical exit at that poll's MC -- a rug straight from the
   peak therefore books near zero, honestly. If the window ends first,
   the hypothetical exit is the last polled MC (time exit).
   Polling: position_watch.py calls poll_due() on its normal 5s cycle;
   each tracker is actually fetched at most once per 60s (DexScreener
   rate-safe: a handful of trackers = a few req/min), never wakes the
   agent, and fails open on any fetch error (tracker just waits).
   Completed trackers append one line to shadow-open-exit.jsonl.

State: ~/hooks/state/position-watch/shadow-open-exit.json (active list)
Results: ~/workspace/memecoin-paper-trading/shadow-open-exit.jsonl
Env overrides (tests): SHADOW_STATE_FILE, SHADOW_RESULTS_FILE.

CLI:
  shadow_track.py register '<JSON>'  {ca, symbol, entry_mc, exit_mc,
                                      booked_proceeds, trigger, exit_ts?}
  shadow_track.py size <score>       -> {shadow_size_usd, shadow_tier}
  shadow_track.py list               -> active trackers JSON
Registration is idempotent per (ca, entry_mc): a duplicate register for
an active tracker is a no-op. Registration failure must never block or
delay exit booking (caller logs and moves on).
"""
import json
import os
import sys
import time

HOME = os.path.expanduser("~")
STATE_FILE = os.environ.get("SHADOW_STATE_FILE") or os.path.join(
    HOME, "hooks", "state", "position-watch", "shadow-open-exit.json")
RESULTS_FILE = os.environ.get("SHADOW_RESULTS_FILE") or os.path.join(
    HOME, "workspace", "memecoin-paper-trading", "shadow-open-exit.jsonl")

VERSION = 1
WINDOW_SECS = 4 * 3600      # bounded post-2x tracking window
POLL_SECS = 60              # per-tracker DexScreener fetch cadence
TRAIL_DROP = 0.25           # hypothetical trailing stop from peak
LIVE_SIZE = 10.0


def shadow_size_for_score(score):
    """(shadow_size_usd, shadow_tier) for a confidence score, else nulls."""
    if isinstance(score, bool) or not isinstance(score, (int, float)):
        return None, None
    if score < 70:
        return 5.0, "<70"
    if score < 85:
        return 10.0, "70-84"
    return 15.0, "85+"


def _load_state():
    try:
        with open(STATE_FILE) as f:
            data = json.load(f)
        return data if isinstance(data, list) else []
    except Exception:
        return []


def _save_state(trackers):
    os.makedirs(os.path.dirname(STATE_FILE), exist_ok=True)
    tmp = STATE_FILE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(trackers, f)
    os.replace(tmp, STATE_FILE)


def register(payload, now=None):
    """Start tracking a token whose live 2x exit was just booked.
    Returns the tracker dict, or None if payload unusable/duplicate."""
    now = now or time.time()
    ca = payload.get("ca")
    entry_mc = payload.get("entry_mc")
    exit_mc = payload.get("exit_mc")
    if not ca or not entry_mc or not exit_mc:
        return None
    trackers = _load_state()
    for t in trackers:
        if t.get("ca") == ca and t.get("entry_mc") == entry_mc:
            return None  # already tracking this exit; idempotent
    exit_ts = payload.get("exit_ts") or now
    tracker = {
        "ca": ca,
        "symbol": payload.get("symbol") or "?",
        "entry_mc": entry_mc,
        "exit_mc": exit_mc,
        "exit_ts": exit_ts,
        "trigger": payload.get("trigger"),
        "booked_proceeds": payload.get("booked_proceeds"),
        "peak_mc": exit_mc,
        "peak_ts": exit_ts,
        "last_mc": exit_mc,
        "last_poll_ts": exit_ts,
        "deadline_ts": exit_ts + WINDOW_SECS,
        "status": "tracking",
        "shadow_version": VERSION,
    }
    trackers.append(tracker)
    _save_state(trackers)
    return tracker


def update_tracker(tracker, mc, now):
    """Pure trailing-rule step. Returns completed result dict or None.
    mc=None means fetch failed: only the deadline can close it, at last_mc."""
    if mc:
        tracker["last_mc"] = mc
        tracker["last_poll_ts"] = now
        if mc > tracker["peak_mc"]:
            tracker["peak_mc"] = mc
            tracker["peak_ts"] = now
        if mc <= tracker["peak_mc"] * (1 - TRAIL_DROP):
            return _complete(tracker, mc, now, "trailing_stop")
    if now >= tracker["deadline_ts"]:
        return _complete(tracker, tracker["last_mc"], now, "window_end")
    return None


def _complete(tracker, trail_exit_mc, now, reason):
    entry_mc = tracker["entry_mc"]
    booked = tracker.get("booked_proceeds")
    if booked is None:
        booked = LIVE_SIZE * tracker["exit_mc"] / entry_mc
    trail_proceeds = LIVE_SIZE * trail_exit_mc / entry_mc
    return {
        "ca": tracker["ca"],
        "symbol": tracker["symbol"],
        "entry_mc": entry_mc,
        "exit_mc": tracker["exit_mc"],
        "exit_ts": tracker["exit_ts"],
        "trigger": tracker.get("trigger"),
        "booked_proceeds": round(booked, 4),
        "booked_pnl": round(booked - LIVE_SIZE, 4),
        "peak_mc": tracker["peak_mc"],
        "peak_multiple": round(tracker["peak_mc"] / entry_mc, 3),
        "peak_after_exit_min": round((tracker["peak_ts"] - tracker["exit_ts"]) / 60, 1),
        "trail_exit_mc": trail_exit_mc,
        "trail_exit_reason": reason,
        "trail_proceeds": round(trail_proceeds, 4),
        "trail_pnl": round(trail_proceeds - LIVE_SIZE, 4),
        "rug_after_2x": trail_exit_mc < entry_mc,
        "tracked_min": round((now - tracker["exit_ts"]) / 60, 1),
        "completed_ts": now,
        "shadow_version": VERSION,
    }


def poll_due(fetch_mc, now=None, dry_run=False):
    """Poll trackers due for a fetch; complete/append finished ones.
    fetch_mc(ca) -> mc or None (raise = treated as None). Never raises.
    Returns {"active": n, "polled": n, "completed": n}."""
    now = now or time.time()
    summary = {"active": 0, "polled": 0, "completed": 0}
    try:
        trackers = _load_state()
        if not trackers:
            return summary
        still, done = [], []
        for t in trackers:
            result = None
            if now - (t.get("last_poll_ts") or 0) >= POLL_SECS:
                summary["polled"] += 1
                try:
                    mc = fetch_mc(t["ca"])
                except Exception:
                    mc = None
                result = update_tracker(t, mc, now)
            elif now >= t.get("deadline_ts", 0):
                result = update_tracker(t, None, now)
            (done if result else still).append(result or t)
        summary["active"] = len(still)
        summary["completed"] = len(done)
        if not dry_run:
            if done:
                os.makedirs(os.path.dirname(RESULTS_FILE), exist_ok=True)
                with open(RESULTS_FILE, "a") as f:
                    for r in done:
                        f.write(json.dumps(r) + "\n")
            _save_state(still)
    except Exception:
        pass  # shadow must never break the live position watch
    return summary


def main(argv):
    cmd = argv[1] if len(argv) > 1 else ""
    if cmd == "register":
        try:
            payload = json.loads(argv[2]) if len(argv) > 2 else {}
        except Exception:
            payload = {}
        print(json.dumps({"registered": register(payload)}))
    elif cmd == "size":
        try:
            score = float(argv[2])
        except Exception:
            score = None
        size, tier = shadow_size_for_score(score)
        print(json.dumps({"shadow_size_usd": size, "shadow_tier": tier,
                          "shadow_version": VERSION}))
    elif cmd == "list":
        print(json.dumps(_load_state()))
    else:
        print(json.dumps({"error": "usage: register '<JSON>' | size <score> | list"}))
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
