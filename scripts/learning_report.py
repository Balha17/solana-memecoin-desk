#!/usr/bin/env python3
"""Feature-mining report from the structured paper-trading ledger.
Flag/counter only: never changes gates or thresholds."""
import json
import statistics
from pathlib import Path

LEDGER = Path.home() / "workspace/memecoin-paper-trading/trade-ledger.jsonl"
SHADOW_RESULTS = Path.home() / "workspace/memecoin-paper-trading/shadow-open-exit.jsonl"
SHADOW_STATE = Path.home() / "hooks/state/position-watch/shadow-open-exit.json"

def load_pairs():
    rows = [json.loads(x) for x in LEDGER.read_text().splitlines() if x.strip()]
    entries = [r for r in rows if r.get("event") != "exit"]
    exits = [r for r in rows if r.get("event") == "exit"]
    used, pairs = set(), []
    for e in entries:
        for i, x in enumerate(exits):
            if i not in used and x["ca"] == e["ca"] and x["ts"] >= e["ts"] and x["entry_mc"] == e["entry_mc"]:
                used.add(i); pairs.append((e, x)); break
    return pairs

def stats(xs):
    return {
        "entries": len(xs),
        "wins_2x": sum(x["pnl_pct"] >= 100 for x in xs),
        "rugs": sum(x["pnl_pct"] <= -90 for x in xs),
        "pnl": round(sum(x["proceeds"] - 10 for x in xs), 2),
        "peak_1_8x": sum(x["peak_multiple"] >= 1.8 for x in xs),
    }

BUCKETS = [("<50", None, 50), ("50-69", 50, 70), ("70-84", 70, 85), ("85+", 85, None)]

def scored_pairs():
    """Entries carrying a numeric confidence_score recorded at booking time
    (never backfilled), paired with their exits. Pairing is independent of
    load_pairs(): an exit line is any row with exit_mc, an entry line is a
    row with entry_mc and no exit_mc -- exit rows in the ledger do not all
    carry event="exit", and scored sections must not silently drop a pair.
    Existing sections above keep their original pairing untouched."""
    rows = [json.loads(x) for x in LEDGER.read_text().splitlines() if x.strip()]
    entries = [r for r in rows if "entry_mc" in r and "exit_mc" not in r
               and isinstance(r.get("confidence_score"), (int, float))
               and not isinstance(r.get("confidence_score"), bool)]
    exits = [r for r in rows if "exit_mc" in r]
    used, pairs = set(), []
    for e in entries:
        for i, x in enumerate(exits):
            if i not in used and x["ca"] == e["ca"] and x["ts"] >= e["ts"] \
                    and x.get("entry_mc") == e["entry_mc"]:
                used.add(i); pairs.append((e, x)); break
    return entries, pairs

def calibration():
    """Confidence-score calibration (added 2026-12-21, flag/counter only)."""
    entries, pairs = scored_pairs()
    buckets = {}
    for label, lo, hi in BUCKETS:
        xs = [x for e, x in pairs
              if (lo is None or e["confidence_score"] >= lo)
              and (hi is None or e["confidence_score"] < hi)]
        n = len(xs)
        buckets[label] = {
            "n": n,
            "win_pct": round(100.0 * sum(x["pnl_pct"] >= 100 for x in xs) / n, 1) if n else None,
            "rug_pct": round(100.0 * sum(x["pnl_pct"] <= -90 for x in xs) / n, 1) if n else None,
            "pnl": round(sum(x["proceeds"] - 10 for x in xs), 2),
            "conclusive": n >= 10,
        }
    return {
        "scored_entries": len(entries),
        "scored_pairs_closed": len(pairs),
        "buckets": buckets,
        "note": "flag/counter only; bucket n<10 = not conclusive; no tightening "
                "proposal from calibration until a bucket reaches >=10 cases "
                "and passes the blocked-rug/missed-2x check",
    }

TIERS = ["<70", "70-84", "85+"]

def shadow_sizing():
    """SHADOW variable sizing (added 2026-12-21, user-approved; live stays
    $10/trade). Counts ONLY closed pairs whose entry carries a recorded
    shadow_size_usd (never backfilled). Shadow PnL = actual return applied
    to the shadow size, so rug/stop returns scale proportionally."""
    _, pairs = scored_pairs()
    sized = [(e, x) for e, x in pairs
             if isinstance(e.get("shadow_size_usd"), (int, float))
             and not isinstance(e.get("shadow_size_usd"), bool)]
    def pnl(x, size):
        if isinstance(x.get("proceeds"), (int, float)):
            return size * (x["proceeds"] / 10 - 1)
        return size * x["pnl_pct"] / 100
    tiers = {}
    for tier in TIERS:
        xs = [(e, x) for e, x in sized if e.get("shadow_tier") == tier]
        n = len(xs)
        tiers[tier] = {
            "n": n,
            "win_pct": round(100.0 * sum(x["pnl_pct"] >= 100 for _, x in xs) / n, 1) if n else None,
            "rug_pct": round(100.0 * sum(x["pnl_pct"] <= -90 for _, x in xs) / n, 1) if n else None,
            "shadow_pnl": round(sum(pnl(x, e["shadow_size_usd"]) for e, x in xs), 2),
            "actual_pnl": round(sum(pnl(x, 10) for _, x in xs), 2),
            "conclusive": n >= 10,
        }
    return {
        "sized_pairs_closed": len(sized),
        "shadow_sized_pnl": round(sum(pnl(x, e["shadow_size_usd"]) for e, x in sized), 2),
        "actual_fixed10_pnl_same_pairs": round(sum(pnl(x, 10) for _, x in sized), 2),
        "tiers": tiers,
        "note": "shadow only, live stays $10/trade; tier n<10 = not conclusive; "
                "live sizing decision goes to the user at 20-30 scored entries",
    }

def shadow_open_exit():
    """SHADOW open/trailing exit (added 2026-12-21, user-approved; live
    exit stays sell 100% at 2x). Completed post-2x trackers from
    shadow-open-exit.jsonl: hypothetical -25% trailing stop from the
    post-exit peak over a 4h window vs the booked 2x."""
    done = []
    if SHADOW_RESULTS.exists():
        done = [json.loads(x) for x in SHADOW_RESULTS.read_text().splitlines() if x.strip()]
    active = 0
    try:
        active = len(json.loads(SHADOW_STATE.read_text()))
    except Exception:
        pass
    n = len(done)
    return {
        "tracked_completed": n,
        "tracking_active": active,
        "median_peak_multiple": round(statistics.median(r["peak_multiple"] for r in done), 3) if n else None,
        "trailing_pnl": round(sum(r["trail_pnl"] for r in done), 2),
        "booked_2x_pnl_same": round(sum(r["booked_pnl"] for r in done), 2),
        "rug_after_2x": sum(1 for r in done if r.get("rug_after_2x")),
        "conclusive": n >= 10,
        "note": "shadow only, live exit stays 100% at 2x; n<10 tracked wins = "
                "not conclusive; live open-exit decision goes to the user at "
                "10 tracked wins",
    }

def split(pairs, fn):
    groups = {}
    for e, x in pairs:
        try: key = fn(e)
        except Exception: key = "unknown"
        groups.setdefault(key, []).append(x)
    return {k: stats(v) for k, v in sorted(groups.items())}

def main():
    pairs = load_pairs()
    actual = round(sum(x["proceeds"] - 10 for _, x in pairs), 2)
    shadow_18 = round(sum((8 if x["peak_multiple"] >= 1.8 else x["proceeds"] - 10) for _, x in pairs), 2)
    report = {
        "pairs": len(pairs),
        "actual_pnl": actual,
        "shadow_1_8x_exit_pnl": shadow_18,
        "shadow_1_8x_hits": sum(x["peak_multiple"] >= 1.8 for _, x in pairs),
        "mc_band": split(pairs, lambda e: "50-75K" if e["entry_mc"] < 75000 else "75-100K" if e["entry_mc"] < 100000 else "100-125K" if e["entry_mc"] < 125000 else "125-150K"),
        "age": split(pairs, lambda e: "<0.5h" if e["age_h"] < .5 else "0.5-1h" if e["age_h"] < 1 else ">1h"),
        "dev_mints": split(pairs, lambda e: "1" if e["dev_mints"] == 1 else "2-20" if e["dev_mints"] <= 20 else ">20"),
        "top20": split(pairs, lambda e: "<10%" if e["top20_highest"] < 10 else "10-20%" if e["top20_highest"] < 20 else "20-30%"),
        "cluster": split(pairs, lambda e: "<3%" if e["cluster"] < 3 else "3-10%" if e["cluster"] < 10 else "10-30%"),
        "confidence_calibration": calibration(),
        "shadow_sizing": shadow_sizing(),
        "shadow_open_exit": shadow_open_exit(),
    }
    print(json.dumps(report, indent=2))

if __name__ == "__main__":
    main()
