#!/usr/bin/env python3
"""Shared 1-hour suppression for the memecoin paper-trading watchers.

Problem (2026-12-02 ~20:33 CET): a token that fails the FULL check on
dump gates or 2x-targeting keeps re-waking from the other feeds, because
each poller script keeps its own seen.json — Mmmmm woke 3x in 56 min
(19:37 GMGN, 20:22 Anaxer, 20:33 Defined), all SKIP on targeting;
GROKAMI re-woke on the same -26.5% 1m value; geeg woke 7x in a day on
2026-12-01. The poller scripts only run the cheap filter + RugCheck
pre-screen, so they cannot know the full check already failed.

Rule: when a per-wake worker's verdict is SKIP on a dump gate
(5m < -20%, 1m < -15% — the 15m leg was dropped 2026-12-10 with
Solana Tracker, DexScreener has no 15m window), on 2x-targeting (holders +
liquidity NOT rising together), on concentration (Top20 >30% or
Top10 >30%), on a durable
Bubblemaps cluster >30% ex-pool, or on a main-pool LP that is not
burned/locked (the main-pool LP burn gate), the worker records the CA
here. The Top10 leg was added 2026-12-02 ~21:00 CET: Gemini woke 2x
in 41 min on the same Top10 fail (33.20% at 20:02, 25.03% at 20:44);
geeg woke 7x in a day on Top10. The cluster leg was added
2026-12-03 ~06:00 CET: BUFFVAULT was fully verified 4x in ~3.5h
(05:16 deferral, 05:32 re-check cluster 63.67% ex-pool, 05:57 Defined
wake) — a cluster cannot unwind within an hour, so each re-wake
costs a full 5-layer check for a verdict already decided. The lpburn
leg was added 2026-12-03 ~09:47 CET: PENDINK (Anaxer) failed only on
an unburned main-pool LP (most-liquid PumpSwap pool $21,812 liq,
lpBurn 0%, ST 'LP Burned' danger; only the smaller $12,331 pool burned
100%) with everything else green (holders 1,314, Top10 ~6% three-way,
snipers 0%, dev 0%, avg trade $44) — the exact GLIDEPUP / SDROP2
shape; an unburned main-pool LP will not get burned within an hour.
Do NOT record Bubblemaps-unindexed (404) deferrals here — the
deferred re-check owns those — and do NOT record dust-only fails.
(gmgn_watch.py, anaxer_watch.py, defined_watch.py) then refuse to
wake that CA for 1 hour. The hourly snapshot script
(gmgn_hourly_snapshot.py) is the resurrection path: it may still wake
a suppressed CA, but ONLY when its MC and liquidity are both rising
vs the previous 10-min snapshot.

State file: ~/hooks/state/suppression.json
  {ca: {"reason": "dump-5m"|"dump-15m"|"dump-1m"|"targeting"|"top10"|"cluster"|"lpburn",
        "ts": <epoch seconds of the full-check fail>,
        "symbol": <str|None>}}
Entries expire 1h after `ts`. "dump-15m" stays in REASONS only for
legacy entries written before the 15m gate was dropped (2026-12-10);
no prompt lists it anymore, so no new entry uses it.
Entries expire 1h after `ts`. Readers prune in memory and fail OPEN
(a missing/corrupt file never blocks a wake). Writers prune before
writing and use an atomic tmp+replace under a file lock, so concurrent
workers cannot clobber each other; a writer that cannot parse the
existing state file refuses the write and logs the failure to
suppression-errors.log instead of overwriting live entries (fix
2026-12-03, QI/BPAD loss class).

Pollers only READ this file (they never write it) — the fail signal
comes from the worker, which runs `python3 suppression.py record
<CA> <reason> [symbol]` from its verdict path (see the hook prompts).
Do NOT record Bubblemaps-deferred candidates here (the re-check owns
them) or fails on other gates (snipers/dev/dust are already terminal
per script state or need no suppression).
"""
import fcntl
import json
import os
import sys
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

HOME = os.path.expanduser("~")
STATE_DIR = os.path.join(HOME, "hooks", "state")
SUPPRESSION_FILE = os.path.join(STATE_DIR, "suppression.json")
LOCK_FILE = os.path.join(STATE_DIR, "suppression.lock")
ERROR_LOG = os.path.join(STATE_DIR, "suppression-errors.log")

SUPPRESS_SECS = 3600  # 1 hour from the full-check fail
REASONS = {"dump-5m", "dump-15m", "dump-1m", "targeting", "top10",
           "cluster", "lpburn", "top20-recheck", "diy-defer",
           "diy-unverified", "b1-reentry", "floor", "devmints",
           "age-defer"}  # age-defer: clean candidate aged 30-60m deferred
# to a recheck after age 60m (2026-12-21 user-approved; 30-60m bucket
# 0 wins/12 entries/-$24.82). Per-entry ttl until ~age 90m + wake_after
# epoch (age ~62m) read by top20_recheck_watch.py.  # floor: clean
# $20-50K candidate blocked only by the $50K entry floor (2026-12-16);
# 1h TTL so the audit counts distinct floor-blocked candidates.
# devmints: Jupiter devMints > 20 hard-gate fail (2026-12-20 user-approved
# tightening); default 1h TTL, count only increases so it cannot unwind.
# Per-reason TTLs (2026-12-12, user-approved audit proposal): a
# Top20-ONLY fail (every other gate passes, Top10 backstop and cluster
# pass) gets a 20-minute re-check window instead of 1h suppression, so
# the pollers can wake it again in 15-30 min if the book disperses
# under 30% while MC + liquidity rise. No gate threshold changes.
REASON_TTL = {"top20-recheck": 1200, "diy-defer": 180,
              "diy-unverified": 3600}  # fix pack A 2026-12-14: DIY
# no-signatures deferral re-wakes after 3 min (Alchemy indexing lag);
# second consecutive failure suppresses 1h to prevent wake loops.


def _log_error(msg):
    """Append a timestamped failure line to the error log. Never raises:
    logging must not break a verdict path that is already failing."""
    try:
        os.makedirs(STATE_DIR, exist_ok=True)
        with open(ERROR_LOG, "a") as f:
            f.write(f"{time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())} "
                    f"suppression.py: {msg}\n")
    except Exception:
        pass


def _load_strict(now):
    """Like load(), but raises instead of returning {} when the state
    file exists, is non-empty, and cannot be parsed. A writer must
    never turn a transient read failure into a clobber of every live
    entry — that is the QI/BPAD class of loss (2026-12-03 ~14:33 CET:
    both records vanished, probable concurrent-write race). Missing
    or empty files still start fresh."""
    try:
        with open(SUPPRESSION_FILE) as f:
            raw = f.read()
    except FileNotFoundError:
        return {}
    except Exception as e:
        raise RuntimeError(f"cannot read {SUPPRESSION_FILE}: {e}")
    if not raw.strip():
        return {}
    try:
        data = json.loads(raw)
    except Exception as e:
        raise RuntimeError(f"cannot parse {SUPPRESSION_FILE}: {e}")
    if not isinstance(data, dict):
        raise RuntimeError(f"{SUPPRESSION_FILE} is not a JSON object")
    return _prune(data, now)


def _entry_ttl(e):
    # b1-reentry (fix pack B 2026-12-14) stores its own ttl: seconds
    # to next Africa/Tunis midnight, so same-day re-entry block ends
    # at day rollover, never bleeding into the next day.
    ttl = e.get("ttl")
    if isinstance(ttl, (int, float)) and ttl > 0:
        return ttl
    return REASON_TTL.get(e.get("reason"), SUPPRESS_SECS)


def _prune(data, now):
    """Drop entries older than the window. Never raises."""
    try:
        return {ca: e for ca, e in (data or {}).items()
                if isinstance(e, dict)
                and isinstance(e.get("ts"), (int, float))
                and (now - e["ts"]) < _entry_ttl(e)}
    except Exception:
        return {}


def load(now=None):
    """Read the suppression map, pruned to live entries. Fail open."""
    now = now if now is not None else time.time()
    try:
        with open(SUPPRESSION_FILE) as f:
            data = json.load(f)
            return _prune(data if isinstance(data, dict) else {}, now)
    except Exception:
        return {}


def is_suppressed(ca, now=None):
    """True if this CA failed the full check on dump gates / targeting
    within the last hour. Fail open on any read error."""
    now = now if now is not None else time.time()
    try:
        return ca in load(now)
    except Exception:
        return False


def suppressed_entry(ca, now=None):
    """The live entry for a CA, or None (fail open)."""
    now = now if now is not None else time.time()
    try:
        return load(now).get(ca)
    except Exception:
        return None


def _atomic_write(path, data):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(data, f)
    os.replace(tmp, path)


def record(ca, reason, symbol=None, now=None, mc=None, liq=None,
           ttl=None, wake_after=None):
    """Record a full-check dump/targeting/concentration/cluster/lpburn fail. Returns
    the entry.
    Raises ValueError on a bad reason. Prunes expired entries first
    and writes atomically under a lock so concurrent workers cannot
    clobber each other. A later fail for the same CA refreshes the
    1h window (the newest fail is the freshest evidence)."""
    if reason not in REASONS:
        raise ValueError(f"unknown suppression reason {reason!r}; "
                         f"expected one of {sorted(REASONS)}")
    if not ca:
        raise ValueError("empty CA")
    now = now if now is not None else time.time()
    os.makedirs(STATE_DIR, exist_ok=True)
    entry = {"reason": reason, "ts": int(now),
             "symbol": symbol or None}
    if reason == "b1-reentry":
        tz = ZoneInfo("Africa/Tunis")
        local = datetime.fromtimestamp(now, tz)
        midnight = (local + timedelta(days=1)).replace(
            hour=0, minute=0, second=0, microsecond=0)
        entry["ttl"] = max(60, int(midnight.timestamp() - now))
    # Per-entry TTL / wake time (age-defer 2026-12-21): ttl overrides
    # REASON_TTL via _entry_ttl; wake_after is the epoch a watchlist
    # poller may re-wake the CA for its deferred recheck.
    try:
        if ttl is not None and float(ttl) > 0:
            entry["ttl"] = int(float(ttl))
    except (TypeError, ValueError):
        pass
    try:
        if wake_after is not None and float(wake_after) > 0:
            entry["wake_after"] = int(float(wake_after))
    except (TypeError, ValueError):
        pass
    # Baseline tape at skip (2026-12-13, Top20-recheck watchlist):
    # additive, optional; old entries without them still load/prune.
    for key, val in (("baseline_mc", mc), ("baseline_liq", liq)):
        try:
            if val is not None and float(val) > 0:
                entry[key] = float(val)
        except (TypeError, ValueError):
            pass
    with open(LOCK_FILE, "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            # Strict read: a corrupt/unreadable state file aborts the
            # write instead of silently deleting every live entry.
            data = _load_strict(now)
            data[ca] = entry
            _atomic_write(SUPPRESSION_FILE, data)
        except Exception as e:
            # Logged once here (record() re-raises; main() only prints).
            _log_error(f"record FAILED ca={ca} reason={reason}: {e}")
            raise
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)
    return entry


def _usage():
    return ("usage: suppression.py record <CA> <reason> [symbol] [--mc USD] [--liq USD] [--ttl SECS] [--wake-after EPOCH]\n"
            "       suppression.py check <CA>   (exit 0 = suppressed)\n"
            "       suppression.py list\n"
            f"reasons: {', '.join(sorted(REASONS))}")


def main(argv):
    if len(argv) < 2:
        print(_usage())
        return 2
    cmd = argv[1]
    if cmd == "record":
        if len(argv) < 4:
            print(_usage())
            return 2
        rest = argv[4:]
        symbol = rest[0] if rest and not rest[0].startswith("--") else None
        opts = {}
        i = 0
        while i < len(rest):
            if rest[i] in ("--mc", "--liq", "--ttl", "--wake-after") and i + 1 < len(rest):
                opts[rest[i][2:]] = rest[i + 1]; i += 2
            else:
                i += 1
        try:
            entry = record(argv[2], argv[3], symbol,
                           mc=opts.get("mc"), liq=opts.get("liq"),
                           ttl=opts.get("ttl"),
                           wake_after=opts.get("wake-after"))
        except ValueError as e:
            print(f"suppression.py: {e}")
            return 2
        except Exception as e:
            # Already logged once inside record(); print only.
            print(f"suppression.py: record failed: {e}", file=sys.stderr)
            return 3
        print(json.dumps({"ca": argv[2], **entry}))
        return 0
    if cmd == "check":
        if len(argv) < 3:
            print(_usage())
            return 2
        entry = suppressed_entry(argv[2])
        print(json.dumps({"ca": argv[2], "suppressed": entry is not None,
                          "entry": entry}))
        return 0 if entry is not None else 1
    if cmd == "list":
        print(json.dumps(load(), indent=2))
        return 0
    print(_usage())
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
