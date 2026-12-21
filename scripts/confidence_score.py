#!/usr/bin/env python3
"""Deterministic entry confidence score (0-100) for paper-trading entries.

Instrumentation ONLY (built 2026-12-21): the score is logged at entry
booking time, before the outcome is known, so the nightly learning report
can calibrate score buckets against win/rug/PnL. It never gates, blocks,
sizes, or exits anything. No gate threshold lives here as a rule -- the
limits below are only the reference points the existing gates already use,
so "margin from the limit" can be measured.

Semantics: 50 = every input sat exactly on its gate limit (just passed);
~90+ = clean book with wide margins; below 50 = worse than just-passing on
the weighted average (possible via holders/MC/rising legs). Each component
subscore is 0..1 with 0.5 at the gate limit and 1.0 at the clean end.

Missing/invalid inputs are never faked: the score renormalizes over the
available component weights and reports inputs_used / inputs_missing /
coverage_pct. No usable input at all -> confidence_score null.

Usage:
  confidence_score.py '<JSON>'          # JSON object as argv[1]
  echo '<JSON>' | confidence_score.py   # or stdin
Input keys (all optional, verified entry numbers only):
  top20_highest, cluster, snipers, bundlers, dev, insiders  (percent)
  dev_mints (count), holders (count), entry_mc (USD)
  holders_rising_pct, liq_rising_pct (percent change over the check window)
Output: one JSON object {confidence_score, confidence_version,
  confidence_components, confidence_inputs_used, confidence_inputs_missing,
  confidence_coverage_pct, shadow_size_usd, shadow_tier, shadow_version}.
  The shadow_* fields (added 2026-12-21, user-approved) are the SHADOW
  variable-size tier for the score (<70->$5, 70-84->$10, 85+->$15, null
  score->null; tiers live in shadow_track.py). Shadow only: the live
  entry is always $10 regardless. Always exits 0 on parseable input; a
  scorer failure must never block entry booking (caller logs nulls instead).
"""
import json
import math
import sys

try:
    from shadow_track import shadow_size_for_score, VERSION as SHADOW_VERSION
except Exception:  # scorer must never fail because of shadow wiring
    SHADOW_VERSION = None

    def shadow_size_for_score(score):
        return None, None

VERSION = 1

# component -> (weight, kind, reference)
# kind "pct_limit": subscore = clamp(1 - 0.5 * value/limit, 0, 1)
COMPONENTS = {
    "top20":    (18, "pct_limit", 30.0),   # ex-pool Top20 <= 30%
    "cluster":  (12, "pct_limit", 30.0),   # Bubblemaps cluster <= 30%
    "snipers":  (10, "pct_limit", 10.0),   # snipers < 10%
    "bundlers": (10, "pct_limit", 15.0),   # bundlers < 15%
    "insiders": (10, "pct_limit", 5.0),    # insider-held supply <= 5%
    "dev":      (8,  "pct_limit", 10.0),   # dev held <= 10%
    "dev_mints": (10, "dev_mints", 20.0),  # devMints <= 20 (hard gate)
    "holders":  (8,  "holders", 300.0),    # holders > 300
    "mc_band":  (7,  "mc_band", None),     # $50K-$150K, peak near $90K
    "rising":   (7,  "rising", None),      # holders+liq rising strength
}

# input JSON key -> component name (rising takes two keys, handled apart)
KEYMAP = {
    "top20_highest": "top20",
    "cluster": "cluster",
    "snipers": "snipers",
    "bundlers": "bundlers",
    "insiders": "insiders",
    "dev": "dev",
    "dev_mints": "dev_mints",
    "holders": "holders",
    "entry_mc": "mc_band",
}
RISING_KEYS = ("holders_rising_pct", "liq_rising_pct")


def clamp(x, lo=0.0, hi=1.0):
    return max(lo, min(hi, x))


def num(v):
    """Finite number or None. Booleans are not numbers here."""
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        return None
    return float(v) if math.isfinite(v) else None


def subscore(name, value):
    _, kind, ref = COMPONENTS[name]
    if kind == "pct_limit":
        return clamp(1.0 - 0.5 * max(value, 0.0) / ref)
    if kind == "dev_mints":
        # log scale: 1 mint -> 1.0, 20 (gate limit) -> 0.5, above -> <0.5
        return clamp(1.0 - 0.5 * math.log(max(value, 1.0)) / math.log(ref))
    if kind == "holders":
        # log scale: 300 (gate floor) -> 0.5, 1500+ -> 1.0
        if value <= 0:
            return 0.0
        return clamp(0.5 + 0.5 * math.log(value / ref) / math.log(5.0))
    if kind == "mc_band":
        # piecewise linear: $50K/$150K edges -> 0.5, $90K peak -> 1.0
        # (ledger: 75-100K was the strongest sub-band; 50-75K weakest)
        if value <= 90000:
            return clamp(0.5 + 0.5 * (value - 50000) / 40000)
        return clamp(1.0 - 0.5 * (value - 90000) / 60000)
    raise ValueError(name)


def rising_subscore(values):
    # each leg: 0% -> 0.5 (flat, just-passing), >=+10% -> 1.0, negative < 0.5
    legs = [clamp(0.5 + 0.05 * v) for v in values]
    return sum(legs) / len(legs)


def score(inputs):
    if not isinstance(inputs, dict):
        inputs = {}
    components, used = {}, []
    for key, name in KEYMAP.items():
        v = num(inputs.get(key))
        if v is None:
            continue
        weight = COMPONENTS[name][0]
        s = subscore(name, v)
        components[name] = {"value": v, "weight": weight,
                            "subscore": round(s, 4),
                            "points": round(weight * s, 2)}
        used.append(key)
    rising_vals = [num(inputs.get(k)) for k in RISING_KEYS]
    rising_vals = [v for v in rising_vals if v is not None]
    if rising_vals:
        weight = COMPONENTS["rising"][0]
        s = rising_subscore(rising_vals)
        components["rising"] = {"value": rising_vals, "weight": weight,
                                "subscore": round(s, 4),
                                "points": round(weight * s, 2)}
        used.extend(k for k in RISING_KEYS if num(inputs.get(k)) is not None)
    total_weight = sum(c[0] for c in COMPONENTS.values())
    avail_weight = sum(c["weight"] for c in components.values())
    all_keys = list(KEYMAP) + list(RISING_KEYS)
    result = {
        "confidence_score": None,
        "confidence_version": VERSION,
        "confidence_components": components,
        "confidence_inputs_used": used,
        "confidence_inputs_missing": [k for k in all_keys if k not in used],
        "confidence_coverage_pct": round(100.0 * avail_weight / total_weight, 1),
    }
    if avail_weight:
        raw = sum(c["points"] for c in components.values())
        result["confidence_score"] = round(100.0 * raw / avail_weight, 1)
    size, tier = shadow_size_for_score(result["confidence_score"])
    result["shadow_size_usd"] = size
    result["shadow_tier"] = tier
    result["shadow_version"] = SHADOW_VERSION
    return result


def main(argv):
    raw = argv[1] if len(argv) > 1 else sys.stdin.read()
    try:
        inputs = json.loads(raw) if raw.strip() else {}
    except Exception:
        inputs = {}
    print(json.dumps(score(inputs)))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
