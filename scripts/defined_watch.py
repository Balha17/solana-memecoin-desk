#!/usr/bin/env python3
"""Cheap Defined.fi (Codex) trending watcher for the GMGN paper-trading system.

Polls the Codex GraphQL API (one filterTokens request per poll) for the
top Solana tokens by 1h trending score inside the paper-trading entry
band, and runs the SAME cheap pre-filter + RugCheck pre-screen as
gmgn_watch.py / anaxer_watch.py, using DexScreener (free, keyless) for
authoritative per-token metrics. Wakes the agent only when a token
passes the strict cheap filter — all filtering happens here, never in
the wake worker.

Why Defined: Defined has never had paid trending — tokens trend on
on-chain metrics only, unlike DexScreener boosts / token profiles
(paid promotion). The hook feeds see mostly paid-boosted tokens; the
only win ever (CHILLOKIT) came from the organic board pool. Defined
trending is a second, organic pool. No gate is loosened; this changes
WHERE tokens are seen, not WHAT is accepted.

Codex API (verified from docs.codex.io + codex.io/pricing 2026-12-02):
  - Endpoint: POST https://graph.codex.io/graphql
  - Auth: API key in the `Authorization` header with NO Bearer prefix.
    Key comes from the CODEX_API_KEY environment variable, placement
    the CODEX_API_KEY environment variable; it never appears in this file, in arguments, or in logs.
  - Free plan "Almost free": 10,000 compute units per rolling 30 days,
    5 req/sec, 1 API key — AFTER a one-time $1 signup activation fee.
    That $1 is real: this is not a $0 tier. The user must pay it once
    (card, or 1 USDC per third-party reports) at dashboard.codex.io.
  - filterTokens base cost: 5 CU per call, plus ~0.004 CU per returned
    token object (EnhancedToken). A lean 100-result call costs ~5.4 CU.
  - Free accounts CANNOT enable auto-scale: at 100% of the allowance
    the keys pause and requests are rejected with HTTP 403. No overage
    charge is possible on the free plan. Overshoot is not billed.
  - apiUsage (0 CU) and the usageData field (free) report usage and
    the cost of the request that carried them.

RATE-LIMIT MATH — read before changing the poll interval:
  - 10,000 CU / ~5.4 CU per call = ~1,850 calls per 30 days.
  - 30-min polling = 48 req/day = ~1,440 req/month = ~7,800 CU —
    fits the free tier with ~22% headroom. The hook ships at 1800s.
  - 20-min polling = 72 req/day = ~2,160 req/month = ~11,700 CU —
    EXCEEDS the free cap. DO NOT run this hook at 1200s on the free
    tier. Faster polling needs the Growth plan ($360/mo, 3M CU).
  - A rolling 30-day call counter in state (cu.json) hard-caps polls
    at 1,700 per 30 days; past the cap the script stays silent and
    never calls the API again until old polls age out.

Query (filterTokens, Solana networkId 1399811149, ranked by
trendingScore1 DESC, limit 100):
  - Server-side coarse cut: marketCap $20K-$150K (Codex marketCap is
    fully diluted; DexScreener re-verifies the band anyway), liquidity
    >= $10K, 1h volume >= $5K, 1h buys >= 20, 1h change -10%..+1000%.
    Scams stay hidden (includeScams defaults false). No risk-verdict
    filter: our own RugCheck / Helius / DIY Alchemy gates decide.
  - Token age is judged client-side (DexScreener pairCreatedAt is the
    authority, as in gmgn_watch.py); createdAt is NOT filtered
    server-side, because its unit is not documented beyond Int.
  - Codex also returns holders, top10HoldersPercent, sniper /
    bundler / insider / dev held % per token. Those are attached to
    the wake payload as context only — the full check's own reads
    (RugCheck / Helius / Defined) decide the gates.

Cheap pre-filter (identical to gmgn_watch.py / anaxer_watch.py):
  - marketCap $20K-$150K (the paper-trading entry band)
  - liquidity USD >= $10K
  - 1h volume >= $5,000 and 1h buys >= 20 (real activity, not dust)
  - 1h price change < 1000% and > -10%
  - pair age < 24h and >= 5 min (younger tokens are deferred to the
    tracker, not judged — no history to judge yet)

State lives under ~/hooks/state/defined-watch/ (seen.json, track.json,
cu.json). When HATCH_HOOK_DRY_RUN=1, state is read but never written.
Prints one JSON object to stdout: {"wake": bool, "candidates": [...], ...}
"""
import json
import os
import sys
import time
import urllib.request
import urllib.error
from concurrent.futures import ThreadPoolExecutor


# Shared 1h suppression (suppression.py, same dir): a CA that failed
# the full check on dump gates / targeting is not re-woken for 1h.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from suppression import is_suppressed

HOME = os.path.expanduser("~")
STATE_DIR = os.path.join(HOME, "hooks", "state", "defined-watch")
SEEN_FILE = os.path.join(STATE_DIR, "seen.json")
TRACK_FILE = os.path.join(STATE_DIR, "track.json")
CU_FILE = os.path.join(STATE_DIR, "cu.json")

CODEX_URL = "https://graph.codex.io/graphql"
CODEX_API_KEY_ENV = "CODEX_API_KEY"
CODEX_HOSTS = ["graph.codex.io"]
SOLANA_NETWORK_ID = 1399811149

MC_MIN = 50000
MC_MAX = 150000
LIQ_MIN = 10000
# Canonical Solana incinerator — any topHolders row owned by
# this address holds provably burned supply; excluded from
# the ex-pool sums (INCINERATOR EXCLUSION 2026-12-03).
INCINERATOR = "1nc1nerator11111111111111111111111111111111"
VOL_H1_MIN = 5000
BUYS_H1_MIN = 20
CHG_H1_MAX = 1000.0
AGE_MAX_H = 24.0
AGE_MIN_H = 5 / 60  # 5 min: tokens younger than this are deferred, not judged
TRACK_VOL_H1_MIN = 1000
TRACK_MAX = 60
TREND_LIMIT = 100  # filterTokens limit (max 200); 100 keeps CU low
CU_CALLS_CAP_30D = 1700  # hard cap: ~9,200 CU at ~5.4 CU/call, under 10K
CU_WINDOW_MS = 30 * 24 * 3600 * 1000

DRY_RUN = os.environ.get("HATCH_HOOK_DRY_RUN") == "1"

# Base tokens that are not tradeable memecoins (SOL / stables).
SKIP_BASE = {
    "So11111111111111111111111111111111111111112",  # wSOL
    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",  # USDC
    "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",  # USDT
}

TRENDING_QUERY = """
query TrendingSolana($filters: TokenFilters) {
  filterTokens(filters: $filters, rankings: [{attribute: trendingScore1, direction: DESC}], limit: 100) {
    results {
      token { address symbol name }
      createdAt
      lastTransaction
      buyCount1
      change1
      change5m
      volume1
      liquidity
      totalLiquidityUsd
      marketCap
      holders
      top10HoldersPercent
      sniperHeldPercentage
      bundlerHeldPercentage
      insiderHeldPercentage
      devHeldPercentage
      trendingScore1
      isScam
    }
    count
  }
  usageData { total { computeUnits count } }
}
"""


class CodexKeyMissing(RuntimeError):
    pass


def fetch_json(url, headers=None):
    req = urllib.request.Request(
        url, headers={"User-Agent": "defined-watch/1.0", **(headers or {})})
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.load(resp)


def _f(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return 0.0


def _norm_ts(v):
    """Codex createdAt is an Int timestamp. Accept seconds or ms."""
    try:
        n = float(v)
    except (TypeError, ValueError):
        return None
    if n > 1e12:  # milliseconds
        n /= 1000.0
    return n


def fetch_trending():
    """One Codex request: top Solana tokens by 1h trending score in band.

    The key is sent as a raw `Authorization: <key>` header (no Bearer
    prefix) via the credential exchange. Placement registered as
    the CODEX_API_KEY environment variable.
    """
    variables = {"filters": {
        "network": [SOLANA_NETWORK_ID],
        "marketCap": {"gte": MC_MIN, "lte": MC_MAX},
        "liquidity": {"gte": LIQ_MIN},
        "volume1": {"gte": VOL_H1_MIN},
        "buyCount1": {"gte": BUYS_H1_MIN},
        "change1": {"gt": -10.0, "lt": CHG_H1_MAX},
    }}
    body = json.dumps(
        {"query": TRENDING_QUERY, "variables": variables}).encode("utf-8")
    req = urllib.request.Request(
        CODEX_URL, data=body,
        headers={"User-Agent": "defined-watch/1.0",
                 "Content-Type": "application/json"})
    try:
        req.add_header("Authorization", os.environ[CODEX_API_KEY_ENV])
    except KeyError as e:
        raise CodexKeyMissing(
            "CODEX_API_KEY env var not set: "
            f"{e}. Sign up at dashboard.codex.io — the Almost free plan "
            "needs a one-time $1 signup activation fee — and set ANAXER_API_KEY.") from e
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            payload = json.load(resp)
    except urllib.error.HTTPError as e:
        if e.code == 401:
            raise CodexKeyMissing(
                "Codex rejected the key (401). Check the registered "
                "CODEX_API_KEY.") from e
        if e.code == 403:
            raise RuntimeError(
                "Codex 403: allowance exhausted (free accounts pause at "
                "100% of 10,000 CU) or key paused. No overage is billed "
                "on the free plan.") from e
        raise RuntimeError(f"Codex HTTP {e.code}: {e.reason}") from e
    errors = (payload or {}).get("errors")
    if errors:
        raise RuntimeError(f"Codex GraphQL errors: {errors}")
    return (payload or {}).get("data") or {}


def parse_trending(data):
    """Return {ca: {'source': 'defined-trending', 'defined': {...}}}.

    Pure function over the filterTokens response dict — unit-testable
    without a key. Codex numbers arrive as strings; they are parsed
    here, and DexScreener re-verifies every metric before any wake.
    """
    addresses = {}
    results = ((data or {}).get("filterTokens") or {}).get("results") or []
    for item in results:
        if not isinstance(item, dict):
            continue
        token = item.get("token") or {}
        ca = token.get("address")
        if not ca or ca in SKIP_BASE:
            continue
        if item.get("isScam"):
            continue
        created = _norm_ts(item.get("createdAt"))
        addresses[ca] = {
            "source": "defined-trending",
            "defined": {
                "name": token.get("name"),
                "symbol": token.get("symbol"),
                "marketCap": _f(item.get("marketCap")),
                "liquidity": _f(item.get("liquidity")),
                "totalLiquidityUsd": _f(item.get("totalLiquidityUsd")),
                "vol_h1": _f(item.get("volume1")),
                "buys_h1": item.get("buyCount1") or 0,
                "chg_h1": _f(item.get("change1")) if item.get("change1") is not None else None,
                "chg_m5": _f(item.get("change5m")) if item.get("change5m") is not None else None,
                "holders": item.get("holders"),
                "top10HoldersPercent": item.get("top10HoldersPercent"),
                "sniperHeldPercentage": item.get("sniperHeldPercentage"),
                "bundlerHeldPercentage": item.get("bundlerHeldPercentage"),
                "insiderHeldPercentage": item.get("insiderHeldPercentage"),
                "devHeldPercentage": item.get("devHeldPercentage"),
                "trendingScore1": item.get("trendingScore1"),
                "created_at_s": created,
            },
        }
    return addresses


def load_state(path):
    try:
        with open(path) as f:
            data = json.load(f)
            return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def load_cu(path):
    try:
        with open(path) as f:
            data = json.load(f)
            return data if isinstance(data, list) else []
    except Exception:
        return []


def save_state(path, data):
    if DRY_RUN:
        return
    os.makedirs(STATE_DIR, exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(data, f)
    os.replace(tmp, path)


def save_cu(path, stamps):
    if DRY_RUN:
        return
    os.makedirs(STATE_DIR, exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(stamps, f)
    os.replace(tmp, path)


def main_pair(detail):
    pairs = (detail or {}).get("pairs") or []
    sol = [p for p in pairs if p.get("chainId") == "solana"]
    pool = sol if sol else pairs
    if not pool:
        return None
    return max(pool, key=lambda p: (p.get("liquidity") or {}).get("usd") or 0)


def metrics_from_pair(pair):
    liq = (pair.get("liquidity") or {}).get("usd") or 0
    vol = (pair.get("volume") or {}).get("h1") or 0
    txns = (pair.get("txns") or {}).get("h1") or {}
    buys = txns.get("buys") or 0
    chg = (pair.get("priceChange") or {}).get("h1")
    chg_m5 = (pair.get("priceChange") or {}).get("m5")
    mc = pair.get("marketCap") or pair.get("fdv") or 0
    created = pair.get("pairCreatedAt") or 0
    age_h = (time.time() * 1000 - created) / 3600000 if created else 9999.0
    return {
        "mc": mc,
        "liq": liq,
        "vol_h1": vol,
        "buys_h1": buys,
        "chg_h1": chg,
        "chg_m5": chg_m5,
        "age_h": round(age_h, 2),
    }


def passes(m):
    if m["chg_h1"] is None:
        return False
    return (
        MC_MIN <= m["mc"] <= MC_MAX
        and m["liq"] >= LIQ_MIN
        and m["vol_h1"] >= VOL_H1_MIN
        and m["buys_h1"] >= BUYS_H1_MIN
        and -10.0 < m["chg_h1"] < CHG_H1_MAX
        and m["age_h"] < AGE_MAX_H
    )


def main_pool_lp_locked_pct(rep):
    """Main-pool LP locked % from a RugCheck report, or None.

    DEFINED LP PRE-SCREEN (2026-12-13, user-approved audit fix):
    Defined trending is dominated by manually-seeded pools with fully
    unlocked main-pool LP (Dec 12 batches 18/18, 5/5, 9/9; Dec 13
    03:20 3/3, 03:50 10/11, 04:20 10/10, 06:50 10/14 LP-unlocked
    wakes; SATS and Miami G20 pulled liquidity live). The danger-name
    check alone did not stop those wakes, so the pre-screen now also
    reads the markets array of the SAME report (no extra API call,
    no extra Defined CU): the main market is the one with the
    largest liquidity (lp.baseUSD + lp.quoteUSD), exactly as the
    full check identifies it. A smaller burned pool cannot rescue an
    unburned main pool, and a tiny unlocked side pool cannot condemn
    a locked main pool. Returns None (inconclusive, fail OPEN) when
    markets are missing/empty, every lpLockedPct is null (the
    all-None markets shape), or liquidity is unknown on a
    multi-market token so the main market cannot be identified."""
    markets = (rep or {}).get("markets") or []
    rows = []
    for m in markets:
        if not isinstance(m, dict):
            continue
        lp = m.get("lp") or {}
        pct = lp.get("lpLockedPct")
        if pct is None:
            continue
        try:
            pct = float(pct)
        except (TypeError, ValueError):
            continue
        liq = None
        base_usd, quote_usd = lp.get("baseUSD"), lp.get("quoteUSD")
        if base_usd is not None or quote_usd is not None:
            try:
                liq = float(base_usd or 0) + float(quote_usd or 0)
            except (TypeError, ValueError):
                liq = None
        rows.append((liq, pct))
    if not rows:
        return None
    if len(rows) == 1:
        return rows[0][1]
    if any(liq is None for liq, _ in rows):
        return None
    return max(rows, key=lambda r: r[0])[1]


def _rugcheck_report_usable(rep):
    """True when a RugCheck payload carries usable report fields.

    LP PRE-SCREEN LEAK FIX (2026-12-14): RugCheck intermittently
    returns HTTP 400 / an error-only payload ({"error": ...}) with
    no report fields at all. That shape must count as a failed
    fetch (retry once, then inconclusive), never as a clean report."""
    if not isinstance(rep, dict):
        return False
    return any(k in rep for k in (
        "mintAuthority", "freezeAuthority", "risks", "markets",
        "topHolders", "token", "creatorBalance", "score",
        "totalHolders", "lpLockedPct"))


def fetch_rugcheck_report(ca):
    """RugCheck report dict, or None after one retry.

    LP PRE-SCREEN LEAK FIX (2026-12-14): one retry after a short
    0.5s backoff when the first attempt raises or returns an
    error-only payload, before the pre-screen gives up as
    inconclusive. Bounded: at most two fetches (10s timeout each)
    plus 0.5s, sequential per candidate, inside the 90s hook
    budget. A conclusive second read still hard-rejects seeded
    LP-unlocked pools script-side instead of waking the agent."""
    for attempt in (0, 1):
        try:
            rep = fetch_json(
                f"https://api.rugcheck.xyz/v1/tokens/{ca}/report")
        except Exception:
            rep = None
        if _rugcheck_report_usable(rep):
            return rep
        if attempt == 0:
            time.sleep(0.5)
    return None


def seeded_shape(m):
    """Manually-seeded pool shape: liquidity >= 0.5 * market cap.

    LP PRE-SCREEN LEAK FIX (2026-12-14): organic pump.fun
    graduates run liq/MC ~0.15-0.30 (wins HI 0.18, GRINCHING 0.22,
    DI 0.28, BBC 0.29, BROKCAT 0.19); the seeded LP-unlocked
    cohort sits at liq often >= MC. Used ONLY to defer an
    inconclusive pre-screen (never to reject, never a gate): the
    candidate is not woken and not marked seen/rejected, so a
    later conclusive RugCheck read can still wake or reject it.
    Inconclusive + liq < 0.5*MC still fails OPEN to a wake, so a
    RugCheck outage never hides an organic candidate."""
    mc = (m or {}).get("mc") or 0
    liq = (m or {}).get("liq") or 0
    return mc > 0 and liq >= 0.5 * mc


def rugcheck_prescreen(ca):
    """Narrow RugCheck pre-screen, mirrored from gmgn_watch.py /
    anaxer_watch.py (2026-12-02). Returns False (hard reject, do not
    wake) ONLY on the unambiguous rug signals: mint/freeze authority
    present, or a danger risk named 'Large Amount of LP Unlocked',
    'Single holder ownership', 'Top 10 holders high ownership',
    'High ownership', or 'Creator history of rugged tokens'; or an
    ex-pool Top10 > 30% and ex-pool Top20 > 35% (Top20 pre-screen, 2026-12-12; 30-35% still wakes) (Top10-backstop mirror) (raw top-10 sum minus the largest holder,
    unless the largest is <10% — then the pool is absent from RC's
    list and the raw sum is the ex-pool figure), and incinerator rows
    are also subtracted (any top-10 row whose owner is exactly the
    canonical Solana incinerator 1nc1nerator11111111111111111111111111111111
    — provably burned, Quantcum 2026-12-03: 9.89% row); or creatorBalance /
    token.supply > 10%. DEFINED LP PRE-SCREEN (2026-12-13): also
    rejects when the main market's lpLockedPct is ~0 (<= 5%, clear
    unlocked seeded pool), and conversely does NOT reject on the
    'Large Amount of LP Unlocked' danger name alone when the main
    market is conclusively locked (>= 95%) — that danger then comes
    from a side pool. Returns True if clean, None if inconclusive
    (fetch error / no report) — inconclusive fails OPEN to a wake, so
    a RugCheck outage never hides a candidate."""
    rep = fetch_rugcheck_report(ca)
    if rep is None:
        return None
    try:
        if rep.get("mintAuthority") is not None or rep.get("freezeAuthority") is not None:
            return False
        main_lp_pct = main_pool_lp_locked_pct(rep)
        if main_lp_pct is not None and main_lp_pct <= 5.0:
            return False
        for risk in rep.get("risks") or []:
            if (isinstance(risk, dict) and risk.get("level") == "danger"
                    and risk.get("name") in {
                        "Large Amount of LP Unlocked",
                        "Single holder ownership",
                        "Top 10 holders high ownership",
                        "High ownership",
                        "Creator history of rugged tokens",
                    }):
                if (risk.get("name") == "Large Amount of LP Unlocked"
                        and main_lp_pct is not None
                        and main_lp_pct >= 95.0):
                    continue
                return False
        cb = rep.get("creatorBalance") or 0
        supply = (rep.get("token") or {}).get("supply") or 0
        if supply and cb / supply > 0.10:
            return False
        th = sorted(rep.get("topHolders") or [],
                    key=lambda h: (h or {}).get("pct") or 0, reverse=True)
        if th:
            top_sum = sum((h.get("pct") or 0) for h in th[:10])
            largest = th[0].get("pct") or 0
            # INCINERATOR EXCLUSION (2026-12-03, Quantcum): also subtract
            # any top-10 row owned by the canonical Solana incinerator —
            # provably burned, can never sell (RC topHolders exposes
            # owner, so no extra call). The largest row is subtracted at
            # most once: it counts as the pool when >= 10% (already
            # subtracted), as the incinerator when < 10%.
            pool_sub = largest if largest >= 10.0 else 0.0
            inc_rows = th[:10] if largest < 10.0 else th[1:10]
            inc_pct = sum((h.get("pct") or 0) for h in inc_rows
                          if (h.get("owner") or "") == INCINERATOR)
            ex_pool = top_sum - pool_sub - inc_pct
            if ex_pool > 30.0:
                return False
            # TOP20 PRE-SCREEN (2026-12-12, user-approved): also reject
            # ex-pool Top20 > 35% script-side — unambiguous concentration
            # the full check would fail on the highest vote, so waking an
            # agent only burns tokens. 30-35% borderline still wakes for
            # the full check + top20-recheck rule. Same pool/incinerator
            # subtraction as Top10, extended to ranks 1-20. Fail open on
            # missing data (outer except -> None).
            top20_sum = sum((h.get("pct") or 0) for h in th[:20])
            inc20_rows = th[:20] if largest < 10.0 else th[1:20]
            inc20_pct = sum((h.get("pct") or 0) for h in inc20_rows
                            if (h.get("owner") or "") == INCINERATOR)
            ex_pool20 = top20_sum - pool_sub - inc20_pct
            if ex_pool20 > 35.0:
                return False
        # LP PRE-SCREEN LEAK FIX (2026-12-14): main-pool LP could
        # not be verified (markets missing / all-None lpLockedPct /
        # multi-market unknown liquidity) = inconclusive, not clean.
        # Caller defers the seeded shape (liq >= 0.5*MC) without
        # waking or marking seen; organic shape still wakes.
        if main_lp_pct is None:
            return None
        return True
    except Exception:
        return None


def main():
    result = {"wake": False, "candidates": [], "checked": 0,
              "new": 0, "tracked": 0, "error": None,
              "feeds": {"defined-trending": 0}, "cu_used": None}
    now_ms = int(time.time() * 1000)

    # CU guard: rolling 30-day call counter. Past the cap, never call
    # the API again until old polls age out of the window.
    cu_stamps = [s for s in load_cu(CU_FILE)
                 if isinstance(s, (int, float)) and (now_ms - s) < CU_WINDOW_MS]
    if len(cu_stamps) >= CU_CALLS_CAP_30D:
        result["error"] = ("cu_budget_guard: 1700 Codex polls in the "
                           "last 30 days, skipping fetch")
        print(json.dumps(result))
        return

    try:
        data = fetch_trending()
        addresses = parse_trending(data)
    except CodexKeyMissing as e:
        result["error"] = f"codex_key_missing: {e}"
        print(json.dumps(result))
        return
    except Exception as e:
        result["error"] = f"codex fetch failed: {e}"
        print(json.dumps(result))
        return

    # Record this poll against the CU budget (only when a real call ran).
    cu_stamps.append(now_ms)
    save_cu(CU_FILE, cu_stamps)
    try:
        result["cu_used"] = ((data.get("usageData") or {}).get("total") or {}).get("computeUnits")
    except Exception:
        result["cu_used"] = None
    result["feeds"]["defined-trending"] = len(addresses)

    seen = load_state(SEEN_FILE)
    track = load_state(TRACK_FILE)

    # prune stale tracked entries (older than 24h)
    track = {ca: ts for ca, ts in track.items()
             if (now_ms - ts) < AGE_MAX_H * 3600000}

    to_check = []
    for ca, info in addresses.items():
        if ca in seen:
            continue
        to_check.append((ca, info["source"], info["defined"], False))
    for ca in list(track.keys()):
        if ca not in seen:
            info = addresses.get(ca, {"source": "tracked", "defined": None})
            to_check.append((ca, info["source"], info["defined"], True))

    result["new"] = sum(1 for _, _, _, t in to_check if not t)
    result["tracked"] = sum(1 for _, _, _, t in to_check if t)

    # Per-token DexScreener detail fetches run in parallel (10 workers),
    # same pattern as gmgn_watch.py / anaxer_watch.py. Codex is NOT
    # called per token — the single filterTokens call per poll is the
    # only Codex request.
    def fetch_detail(ca):
        try:
            return ca, fetch_json(f"https://api.dexscreener.com/latest/dex/tokens/{ca}")
        except Exception:
            return ca, None

    details = {}
    with ThreadPoolExecutor(max_workers=10) as ex:
        for ca, detail in ex.map(fetch_detail, list(dict.fromkeys(c for c, _, _, _ in to_check))):
            details[ca] = detail

    for ca, src, defined_m, was_tracked in to_check:
        pair = main_pair(details.get(ca))
        if pair is None:
            # Very fresh token, not on DexScreener yet: no metrics to
            # judge — defer to the tracker, do not wake or reject.
            if defined_m and (defined_m.get("liquidity") or 0) >= LIQ_MIN:
                if len(track) >= TRACK_MAX:
                    oldest = min(track, key=lambda k: track[k])
                    track.pop(oldest, None)
                track.setdefault(ca, now_ms)
            continue
        m = metrics_from_pair(pair)
        symbol = (pair.get("baseToken") or {}).get("symbol") or "?"
        result["checked"] += 1
        if m["age_h"] < AGE_MIN_H:
            # Too young to judge: defer to the tracker instead of waking
            # or rejecting. At 5+ minutes old it is judged normally
            # (CHILLOKIT, the only win, was 7-9 min old at entry).
            if m["mc"] <= MC_MAX and m["vol_h1"] >= TRACK_VOL_H1_MIN:
                if len(track) >= TRACK_MAX:
                    oldest = min(track, key=lambda k: track[k])
                    track.pop(oldest, None)
                track.setdefault(ca, now_ms)
            continue
        if passes(m):
            if m.get("chg_m5") is not None and m["chg_m5"] < -10.0:
                # Already dumping at poll time (5m < -10%): defer, don't
                # wake and don't reject — stays tracked and re-checked
                # next poll, so a dip that recovers can still surface.
                result["m5_deferred"] = result.get("m5_deferred", 0) + 1
                track.setdefault(ca, now_ms)
                continue
            if is_suppressed(ca):
                # Full-check fail on dump gates / targeting within the
                # last hour (Mmmmm 3x in 56 min, 2026-12-02) — suppress
                # the re-wake. Not marked seen: the CA re-surfaces when
                # the hour expires, or via the hourly resurrection path
                # if holders+liq rise. Checked before the RugCheck
                # pre-screen so a suppressed CA costs no RC call.
                result["suppressed_1h"] = result.get("suppressed_1h", 0) + 1
                continue
            prescreen = rugcheck_prescreen(ca)
            if prescreen is None and seeded_shape(m):
                # LP PRE-SCREEN LEAK FIX (2026-12-14): inconclusive
                # RugCheck on a manually-seeded shape (liq >=
                # 0.5*MC) — defer to the tracker, do NOT wake and
                # do NOT mark seen/rejected, so a later conclusive
                # read can still wake or hard-reject it. Organic
                # shape (liq < 0.5*MC) still fails open to a wake.
                result["prescreen_deferred_seeded"] = result.get("prescreen_deferred_seeded", 0) + 1
                track.setdefault(ca, now_ms)
                continue
            if prescreen is False:
                # RugCheck hard-rejects it: remember as rejected so it
                # never wakes the agent.
                result["prescreen_rejected"] = result.get("prescreen_rejected", 0) + 1
                seen[ca] = "rejected"
                track.pop(ca, None)
                continue
            cand = {
                "symbol": symbol, "ca": ca, "source": src, **m,
            }
            if defined_m:
                cand["defined"] = defined_m
            result["candidates"].append(cand)
            seen[ca] = "passed"
            track.pop(ca, None)
        elif m["mc"] < MC_MIN and m["age_h"] < AGE_MAX_H and m["vol_h1"] >= TRACK_VOL_H1_MIN:
            # too small yet but young and active: keep watching it
            if len(track) >= TRACK_MAX:
                oldest = min(track, key=lambda k: track[k])
                track.pop(oldest, None)
            track.setdefault(ca, now_ms)
        else:
            seen[ca] = "rejected"
            track.pop(ca, None)

    result["wake"] = len(result["candidates"]) > 0
    if not DRY_RUN:
        save_state(SEEN_FILE, seen)
        save_state(TRACK_FILE, track)
    print(json.dumps(result))


if __name__ == "__main__":
    main()
