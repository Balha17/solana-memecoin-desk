#!/usr/bin/env python3
"""Cheap multi-source watcher for the GMGN paper-trading system.

Polls free, keyless list feeds and per-token detail, applies a CHEAP
pre-filter, and reports whether any NEW token is worth waking the agent
for a full GMGN + verification check.

Sources (all free, no key):
  - DexScreener token-boosts top + latest, token-profiles latest
  - GeckoTerminal trending pools + new pools (solana)
    (Gecko gives full metrics inline: fdv/market-cap, reserve, h1
    volume/buys/change, pool creation time. Its market_cap_usd is
    null for pump.fun tokens, so fdv_usd is used as the MC proxy.)

Cheap pre-filter (all from pairs data):
  - marketCap $20K-$150K (the paper-trading entry band)
  - liquidity USD >= $10K
  - 1h volume >= $5,000 and 1h buys >= 20 (real activity, not dust)
  - 1h price change < 1000% (not already pumped 10x in 1h) and > -10%
    (not bleeding — a token at 1h < -10% fails positive momentum anyway;
    added 2026-12-01 ~15:10 CET after KRUSTY -14% and geeg -29.63%
    both woke and failed on momentum; no past entry ever had 1h < 0%)
  - pair age < 24h (fresh token)
  - pair age >= 5 min (younger tokens are deferred to the tracker,
    not judged — no history to judge yet)

For each candidate CA the DexScreener detail endpoint is tried first
(authoritative MC/liquidity); if it has no pair yet, the inline Gecko
metrics are used instead, so very fresh pools are not lost.

Tokens too small (MC < $20K) but young and active are TRACKED and
re-checked on later polls, so we catch them when they grow into the band.
Tokens failing hard filters are remembered as rejected and never re-wake.

State lives under ~/hooks/state/gmgn-watch/ (seen.json, track.json).
When HATCH_HOOK_DRY_RUN=1, state is read but never written.
Prints one JSON object to stdout: {"wake": bool, "candidates": [...], ...}
"""
import json
import os
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

# Shared 1h suppression (suppression.py, same dir): a CA that failed
# the full check on dump gates / targeting is not re-woken for 1h.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from suppression import is_suppressed

HOME = os.path.expanduser("~")
STATE_DIR = os.path.join(HOME, "hooks", "state", "gmgn-watch")
SEEN_FILE = os.path.join(STATE_DIR, "seen.json")
TRACK_FILE = os.path.join(STATE_DIR, "track.json")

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

DRY_RUN = os.environ.get("HATCH_HOOK_DRY_RUN") == "1"

# Base tokens that are not tradeable memecoins (SOL / stables).
SKIP_BASE = {
    "So11111111111111111111111111111111111111112",  # wSOL
    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",  # USDC
    "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",  # USDT
}


def fetch_json(url):
    req = urllib.request.Request(url, headers={"User-Agent": "gmgn-watch/1.0"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.load(resp)


def load_state(path):
    try:
        with open(path) as f:
            data = json.load(f)
            return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def save_state(path, data):
    if DRY_RUN:
        return
    os.makedirs(STATE_DIR, exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(data, f)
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


def _f(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return 0.0


def metrics_from_gecko(item):
    a = (item or {}).get("attributes") or {}
    mc_raw = a.get("market_cap_usd")
    mc = _f(mc_raw) if mc_raw is not None else _f(a.get("fdv_usd"))
    liq = _f(a.get("reserve_in_usd"))
    vol = _f((a.get("volume_usd") or {}).get("h1"))
    buys = ((a.get("transactions") or {}).get("h1") or {}).get("buys") or 0
    chg_raw = (a.get("price_change_percentage") or {}).get("h1")
    try:
        chg = float(chg_raw) if chg_raw is not None else None
    except (TypeError, ValueError):
        chg = None
    chg_m5_raw = (a.get("price_change_percentage") or {}).get("m5")
    try:
        chg_m5 = float(chg_m5_raw) if chg_m5_raw is not None else None
    except (TypeError, ValueError):
        chg_m5 = None
    created = a.get("pool_created_at") or ""
    age_h = 9999.0
    try:
        dt = datetime.strptime(created, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        age_h = (time.time() - dt.timestamp()) / 3600
    except (TypeError, ValueError):
        pass
    return {
        "mc": mc,
        "liq": liq,
        "vol_h1": vol,
        "buys_h1": buys,
        "chg_h1": chg,
        "chg_m5": chg_m5,
        "age_h": round(age_h, 2),
    }



def metrics_from_jupiter(item):
    """Jupiter Token API v2 inline metrics (toptrending/toporganicscore).
    Free/keyless, verified live 2026-12-11. Carries mcap, liquidity,
    stats1h/stats5m (priceChange, buy/sell volume, numBuys) and
    firstPool.createdAt — everything the cheap filter needs, so a
    Jupiter-only token (not boosted/profiled on DexScreener, not on
    Gecko trending/new) still gets judged. Used as fallback metrics
    exactly like Gecko's; DexScreener detail stays authoritative."""
    s1 = (item or {}).get("stats1h") or {}
    s5 = (item or {}).get("stats5m") or {}
    mc = _f(item.get("mcap")) or _f(item.get("fdv"))
    liq = _f(item.get("liquidity"))
    vol = _f(s1.get("buyVolume")) + _f(s1.get("sellVolume"))
    buys = s1.get("numBuys") or 0
    chg = s1.get("priceChange")
    chg_m5 = s5.get("priceChange")
    created = ((item.get("firstPool") or {}).get("createdAt")
               or item.get("graduatedAt") or "")
    age_h = 9999.0
    try:
        dt = datetime.strptime(created, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        age_h = (time.time() - dt.timestamp()) / 3600
    except (TypeError, ValueError):
        pass
    return {
        "mc": mc,
        "liq": liq,
        "vol_h1": vol,
        "buys_h1": buys,
        "chg_h1": chg,
        "chg_m5": chg_m5,
        "age_h": round(age_h, 2),
        "symbol": item.get("symbol") or "?",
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

    LP PRE-SCREEN (2026-12-13 defined_watch, ported to all pollers
    2026-12-14): manually-seeded pools with fully unlocked main-pool
    LP dominate some feeds. The danger-name check alone did not stop
    those wakes, so the pre-screen also reads the markets array of
    the SAME report (no extra API call): the main market is the one
    with the largest liquidity (lp.baseUSD + lp.quoteUSD), exactly
    as the full check identifies it. A smaller burned pool cannot
    rescue an unburned main pool, and a tiny unlocked side pool
    cannot condemn a locked main pool. Returns None (inconclusive)
    when markets are missing/empty, every lpLockedPct is null (the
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
    """Narrow RugCheck pre-screen, run only on cheap-filter passers.
    Returns False (hard reject, do not wake) ONLY on the unambiguous rug
    signals: mint/freeze authority present, or a danger risk named
    'Large Amount of LP Unlocked', 'Single holder ownership',
    'Top 10 holders high ownership' or 'High ownership'. Returns True if
    clean, None if inconclusive (fetch error / no report) — inconclusive
    fails OPEN to a wake, so a RugCheck outage never hides a candidate.
    Other danger risks (e.g. 'Low Liquidity', which can be a
    migrated-pool artifact) are left for the full verification on wake.
    The concentration names are pool-aware: pDOGE (pool holder 58.25%,
    top non-pool holder 21.18%) fires none of them, so the 20-70% Top10
    band still goes to the full check — only Xmas-type extremes
    (dev 80.24%) are pre-screened. Evidence 2026-12-01: 8+ wakes killed
    on LP-unlocked alone (KUXO, Diego, Bibi, NEX Ai, PUMPTRA x2, anon,
    Peace Coin) plus 200M, whose hook liquidity ($36.8K) was phantom
    vs $7 real on a Meteora DYN2 pool.

    Also rejects on an ex-pool Top10 > 30% and ex-pool Top20 > 35% (Top20 pre-screen, 2026-12-12; 30-35% still wakes) (Top10-backstop mirror): (sum of the top-10 holder
    pcts) minus the largest holder (the AMM pool reserve in practice).
    If the largest listed holder is under 10%, the pool is absent from
    RC's list — use the raw top-10 sum instead (PQB 2026-12-02: pool
    19.53% excluded, largest listed 3.89%, raw sum 23.10% vs Helius
    ex-pool 21.67%). Incinerator rows are also subtracted: any
    top-10 row whose owner is exactly the canonical Solana incinerator
    1nc1nerator11111111111111111111111111111111 (provably burned —
    Quantcum 2026-12-03: 9.89% row, RC ex-pool Top20 39.20% -> 29.31%).
    Also rejects when the creator still holds > 10% of supply
    (creatorBalance / token.supply) — the poller-level mirror of the
    full check's dev-hold cap. RC reports creatorBalance even when it
    omits the creator's Token-2022 account from topHolders (TIME
    14.22%, 雪球 16.09%, SLOPAGANDA 16.08% — all match ST dev %;
    controls TOAST/win/RIP.BUFFETT#1/SHEEP all 0%). Fail open when
    supply is missing."""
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


def collect():
    """Return {ca: {'source': str, 'gecko': metrics|None}} from all feeds.
    Each feed is fetched independently so one failure never kills the run.
    """
    addresses = {}
    feeds = {}

    def add_dex(items, source):
        n = 0
        for item in items or []:
            if isinstance(item, dict) and item.get("chainId") == "solana":
                ca = item.get("tokenAddress")
                if ca and ca not in SKIP_BASE:
                    addresses.setdefault(ca, {"source": source, "gecko": None})
                    n += 1
        feeds[source] = n

    def add_gecko(items, source):
        n = 0
        for item in items or []:
            rel = ((item or {}).get("relationships") or {}).get("base_token") or {}
            token_id = ((rel.get("data") or {}).get("id") or "")
            ca = token_id.replace("solana_", "")
            if ca and ca not in SKIP_BASE:
                entry = addresses.setdefault(ca, {"source": source, "gecko": None})
                if entry["gecko"] is None:
                    entry["gecko"] = metrics_from_gecko(item)
                n += 1
        feeds[source] = n


    def add_jupiter(items, source):
        n = 0
        for item in items or []:
            ca = (item or {}).get("id")
            if ca and ca not in SKIP_BASE:
                entry = addresses.setdefault(ca, {"source": source, "gecko": None})
                if entry["gecko"] is None:
                    entry["gecko"] = metrics_from_jupiter(item)
                n += 1
        feeds[source] = n

    feed_jobs = [
        ("https://api.dexscreener.com/token-boosts/top/v1", "boost-top", add_dex),
        ("https://api.dexscreener.com/token-boosts/latest/v1", "boost-latest", add_dex),
        ("https://api.dexscreener.com/token-profiles/latest/v1", "profile", add_dex),
        ("https://api.geckoterminal.com/api/v2/networks/solana/trending_pools", "gecko-trending", add_gecko),
        ("https://api.geckoterminal.com/api/v2/networks/solana/new_pools", "gecko-new", add_gecko),
        ("https://api.jup.ag/tokens/v2/toptrending/1h?limit=100", "jup-trending", add_jupiter),
        ("https://api.jup.ag/tokens/v2/toporganicscore/1h?limit=100", "jup-organic", add_jupiter),
    ]

    # Feeds are fetched in parallel (5 workers). Sequential fetches were
    # part of the timeout bottleneck (2026-12-01 ~23:50 CET: the watcher
    # hit 60s, then 90s, with ~86 tokens to check). The adders run
    # sequentially afterwards, so shared-dict handling is unchanged and
    # one feed failing still never kills the run.
    def fetch_feed(job):
        url, source, _adder = job
        try:
            data = fetch_json(url)
            items = data.get("data") if isinstance(data, dict) else data
            return source, items, None
        except Exception as e:
            return source, None, e

    adders = {source: adder for _url, source, adder in feed_jobs}
    with ThreadPoolExecutor(max_workers=7) as ex:
        for source, items, err in ex.map(fetch_feed, feed_jobs):
            if err is not None:
                feeds[source] = f"error: {err}"
            else:
                adders[source](items, source)

    return addresses, feeds


def main():
    result = {"wake": False, "candidates": [], "checked": 0,
              "new": 0, "tracked": 0, "error": None, "feeds": {}}
    try:
        addresses, feeds = collect()
    except Exception as e:
        result["error"] = f"collect failed: {e}"
        print(json.dumps(result))
        return
    result["feeds"] = feeds
    if not addresses and all(isinstance(v, str) for v in feeds.values()):
        result["error"] = "all feeds failed"
        print(json.dumps(result))
        return

    seen = load_state(SEEN_FILE)
    track = load_state(TRACK_FILE)
    now_ms = int(time.time() * 1000)

    # prune stale tracked entries (older than 24h)
    track = {ca: ts for ca, ts in track.items()
             if (now_ms - ts) < AGE_MAX_H * 3600000}

    to_check = []
    for ca, info in addresses.items():
        if ca in seen:
            continue
        to_check.append((ca, info["source"], info["gecko"], False))
    for ca in list(track.keys()):
        if ca not in seen:
            info = addresses.get(ca, {"source": "tracked", "gecko": None})
            to_check.append((ca, info["source"], info["gecko"], True))

    result["new"] = sum(1 for _, _, _, t in to_check if not t)
    result["tracked"] = sum(1 for _, _, _, t in to_check if t)

    # Per-token detail fetches run in parallel (10 workers). The old
    # sequential loop (~86 HTTP calls, one per token) was the timeout
    # bottleneck: 42s typical, 60s+ failures from 2026-12-01 ~23:40 CET,
    # then 90s+ even after the timeout was raised. Processing below is
    # unchanged (incl. the same-CA-twice quirk that the intra-payload
    # dump pre-reject relies on).
    def fetch_detail(ca):
        try:
            return ca, fetch_json(f"https://api.dexscreener.com/latest/dex/tokens/{ca}")
        except Exception:
            return ca, None

    details = {}
    with ThreadPoolExecutor(max_workers=10) as ex:
        for ca, detail in ex.map(fetch_detail, list(dict.fromkeys(c for c, _, _, _ in to_check))):
            details[ca] = detail

    for ca, src, gecko_m, was_tracked in to_check:
        m = None
        symbol = "?"
        pair = main_pair(details.get(ca))
        if pair is not None:
            m = metrics_from_pair(pair)
            symbol = (pair.get("baseToken") or {}).get("symbol") or "?"
        elif gecko_m is not None:
            # very fresh pool, not on DexScreener yet: use Gecko metrics
            m = gecko_m
        else:
            continue
        if symbol == "?" and m.get("symbol"):
            symbol = m["symbol"]
        result["checked"] += 1
        if m["age_h"] < AGE_MIN_H:
            # Too young to judge (no history, LP usually still unlocked):
            # defer to the tracker instead of waking or rejecting. At 5+
            # minutes old it is judged normally. Evidence 2026-12-01:
            # gecko-new kept waking the agent on ~2-min launches (ZOI,
            # CATIMUS, KYBER) that were all unjudgeable; CHILLOKIT, the
            # only win, was 7-9 min old at entry, so a 5-min floor keeps
            # that profile eligible. Only plausible tokens are deferred
            # (in-band MC + real volume); quiet ones are skipped silently
            # and re-evaluated if they reappear in a feed once older.
            if m["mc"] <= MC_MAX and m["vol_h1"] >= TRACK_VOL_H1_MIN:
                if len(track) >= TRACK_MAX:
                    oldest = min(track, key=lambda k: track[k])
                    track.pop(oldest, None)
                track.setdefault(ca, now_ms)
            continue
        if passes(m):
            if m.get("chg_m5") is not None and m["chg_m5"] < -10.0:
                # Already dumping at poll time (5m < -10%): defer, don't
                # wake and don't reject — stays tracked and re-checked in
                # 2 min, so a dip that recovers can still surface. The
                # 1h chg is a stub on very young tokens and hides the
                # dump. Evidence 2026-12-01: SI woke on 1h -2.24% with
                # m5 already -18.2% and crashed -60% in ~2 min; BAG #1
                # (m5 -23.44%) and Xmas (m5 -99.56%) the same. A missing
                # m5 (Gecko-only row) fails open to a wake.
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
                # RugCheck hard-rejects it (LP unlocked / mint-freeze):
                # remember as rejected so it never wakes the agent.
                result["prescreen_rejected"] = result.get("prescreen_rejected", 0) + 1
                seen[ca] = "rejected"
                track.pop(ca, None)
                continue
            result["candidates"].append({
                "symbol": symbol, "ca": ca, "source": src, **m,
            })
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
