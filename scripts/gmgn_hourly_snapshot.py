#!/usr/bin/env python3
"""10-minute script snapshot for the GMGN paper-trading system.

Runs every 10 minutes as a hook script (no agent tokens when silent). It
re-checks the whole market from the same 5 free, keyless feeds as the
2-minute watcher (DexScreener boosts top + latest, profiles latest,
GeckoTerminal trending + new pools) and writes a digest to disk:

  ~/hooks/state/gmgn-hourly/latest.json      full snapshot (this run)
  ~/hooks/state/gmgn-hourly/snapshots.jsonl  one line per run (history)
  ~/hooks/state/gmgn-hourly/last.json        per-token MC map (for movers since last run)

Its one job the 2-minute watcher CANNOT do: re-evaluate tokens the
watcher already REJECTED. The watcher never re-checks a rejected token,
so a token that was too quiet at 10:00 and pumps at 11:00 is invisible
to it. This snapshot re-runs the cheap filter on every feed token and
wakes the agent ONLY for "resurrected" candidates: previously rejected
tokens that now pass the cheap filter. Tokens the watcher already woke
on (seen=passed) and tokens the 2-minute hook will catch on its own are
never re-woken here.

Cheap filter (same as the watcher): MC $20K-$150K, liquidity >=$10K,
1h volume >=$5K, 1h buys >=20, -10% < 1h change <1000%, pair age 5 min-24h.

When HATCH_HOOK_DRY_RUN=1, state is read but never written.
Prints one JSON object to stdout.
"""
import json
import os
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

# Shared 1h suppression (suppression.py, same dir): a CA that failed
# the full check on dump gates / targeting is not re-woken for 1h —
# except here, the resurrection path, where a real recovery (MC +
# liquidity both rising vs the last snapshot) re-opens the wake.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from suppression import suppressed_entry

HOME = os.path.expanduser("~")
STATE_DIR = os.path.join(HOME, "hooks", "state", "gmgn-hourly")
WATCHER_SEEN = os.path.join(HOME, "hooks", "state", "gmgn-watch", "seen.json")
LAST_FILE = os.path.join(STATE_DIR, "last.json")
LATEST_FILE = os.path.join(STATE_DIR, "latest.json")
HISTORY_FILE = os.path.join(STATE_DIR, "snapshots.jsonl")
WOKEN_FILE = os.path.join(STATE_DIR, "woken.json")
SUPPRESS_H = 2  # don't re-wake the same CA within 2h of a snapshot wake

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
AGE_MIN_H = 5 / 60
TRACK_VOL_H1_MIN = 1000

DRY_RUN = os.environ.get("HATCH_HOOK_DRY_RUN") == "1"

SKIP_BASE = {
    "So11111111111111111111111111111111111111112",
    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
    "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",
}


def fetch_json(url):
    req = urllib.request.Request(url, headers={"User-Agent": "gmgn-hourly/1.0"})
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


def append_history(line):
    if DRY_RUN:
        return
    os.makedirs(STATE_DIR, exist_ok=True)
    with open(HISTORY_FILE, "a") as f:
        f.write(json.dumps(line) + "\n")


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
    return {"mc": mc, "liq": liq, "vol_h1": vol, "buys_h1": buys,
            "chg_h1": chg, "chg_m5": chg_m5, "age_h": round(age_h, 2)}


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
    return {"mc": mc, "liq": liq, "vol_h1": vol, "buys_h1": buys,
            "chg_h1": chg, "chg_m5": chg_m5, "age_h": round(age_h, 2)}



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
        and AGE_MIN_H <= m["age_h"] < AGE_MAX_H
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
    fails OPEN to a wake. Other danger risks are left for the full
    verification on wake. The concentration names are pool-aware (pDOGE
    fires none of them), so the 20-70% Top10 band still goes to the
    full check — only Xmas-type extremes are pre-screened.

    Also rejects on an ex-pool Top10 > 30% and ex-pool Top20 > 35% (Top20 pre-screen, 2026-12-12; 30-35% still wakes) (Top10-backstop mirror): (sum of the top-10 holder
    pcts) minus the largest holder (the AMM pool reserve in practice).
    If the largest listed holder is under 10%, the pool is absent from
    RC's list — use the raw top-10 sum instead (PQB 2026-12-02: pool
    19.53% excluded, largest listed 3.89%, raw sum 23.10% vs Helius
    ex-pool 21.67%). Incinerator rows are also subtracted: any
    top-10 row whose owner is exactly the canonical Solana incinerator
    1nc1nerator11111111111111111111111111111111 (provably burned —
    Quantcum 2026-12-03: 9.89% row, RC ex-pool Top20 39.20% -> 29.31%).
    Validated 2026-12-01 ~22:30 CET on 7 tokens (within ~2pp of the
    workers' ex-pool figures): SHEEP/LB01/win/TOY pass, BROKE/geeg/duh
    reject. A pre-screen Top10 reject implies the full check's ST Top10
    also fails, so it only kills wakes the full check would kill;
    borderline noise is a delay via the next hourly re-check, not a
    loss. The dev-as-#1 case (Xmas) is caught by the danger names.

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


def _rising(ca, m, last):
    """MC + liquidity both rising vs the previous 10-min snapshot.
    Script-side proxy for the targeting gate's holders+liq rising
    together (holders are not available to the poller — it reads only
    DexScreener MC/liq; the worker's full check still decides). A missing previous
    liq (snapshots written before this field existed) fails closed:
    not rising."""
    prev = last.get(ca) or {}
    prev_mc = prev.get("mc") or 0
    prev_liq = prev.get("liq")
    if not prev_mc or prev_liq is None:
        return False
    return m["mc"] > prev_mc and m["liq"] > prev_liq


def gates_passed(m):
    n = 0
    fails = []
    if MC_MIN <= m["mc"] <= MC_MAX:
        n += 1
    else:
        fails.append("mc")
    if m["liq"] >= LIQ_MIN:
        n += 1
    else:
        fails.append("liq")
    if m["vol_h1"] >= VOL_H1_MIN:
        n += 1
    else:
        fails.append("vol")
    if m["buys_h1"] >= BUYS_H1_MIN:
        n += 1
    else:
        fails.append("buys")
    if m["chg_h1"] is not None and -10.0 < m["chg_h1"] < CHG_H1_MAX:
        n += 1
    else:
        fails.append("chg1h")
    if AGE_MIN_H <= m["age_h"] < AGE_MAX_H:
        n += 1
    else:
        fails.append("age")
    return n, fails


def collect():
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
    # part of the timeout bottleneck (2026-12-01 ~23:50 CET: the hourly
    # dry run took 139s of a 180s budget). The adders run sequentially
    # afterwards, so shared-dict handling is unchanged and one feed
    # failing still never kills the run.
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
              "resurrected": 0, "error": None, "snapshot": {}}
    try:
        addresses, feeds = collect()
    except Exception as e:
        result["error"] = f"collect failed: {e}"
        print(json.dumps(result))
        return
    if not addresses and all(isinstance(v, str) for v in feeds.values()):
        result["error"] = "all feeds failed"
        print(json.dumps(result))
        return

    seen = load_state(WATCHER_SEEN)  # read-only: never written here
    last = load_state(LAST_FILE)
    woken = load_state(WOKEN_FILE)  # ca -> ts of last snapshot wake
    now = time.time()

    # Per-token detail fetches run in parallel (10 workers). The old
    # sequential loop was the timeout bottleneck (139s dry run 2026-12-01
    # ~23:50 CET, vs a 180s budget). Processing below is unchanged.
    def fetch_detail(ca):
        try:
            return ca, fetch_json(f"https://api.dexscreener.com/latest/dex/tokens/{ca}")
        except Exception:
            return ca, None

    details = {}
    with ThreadPoolExecutor(max_workers=10) as ex:
        for ca, detail in ex.map(fetch_detail, list(addresses.keys())):
            details[ca] = detail

    tokens = []
    new_last = {}
    for ca, info in addresses.items():
        m = None
        symbol = "?"
        pair = main_pair(details.get(ca))
        if pair is not None:
            m = metrics_from_pair(pair)
            symbol = (pair.get("baseToken") or {}).get("symbol") or "?"
        elif info["gecko"] is not None:
            m = metrics_from_gecko(info)
        else:
            continue
        if symbol == "?" and m.get("symbol"):
            symbol = m["symbol"]
        result["checked"] += 1
        prev = last.get(ca) or {}
        prev_mc = prev.get("mc") or 0
        mc_chg_1h = round((m["mc"] - prev_mc) / prev_mc * 100, 1) if prev_mc else None
        n_gates, fails = gates_passed(m)
        status = seen.get(ca, "unseen")
        tokens.append({
            "symbol": symbol, "ca": ca, "source": info["source"],
            "seen": status, "gates": n_gates, "fails": fails,
            "mc_chg_1h": mc_chg_1h, **m,
        })
        new_last[ca] = {"mc": m["mc"], "liq": m["liq"],
                        "symbol": symbol, "ts": int(now)}
        prescreen = None
        if status == "rejected" and passes(m) and (m.get("chg_m5") is None or m["chg_m5"] > -10.0):
            prescreen = rugcheck_prescreen(ca)
        if prescreen is None and status == "rejected" and passes(m) and (m.get("chg_m5") is None or m["chg_m5"] > -10.0) and seeded_shape(m):
            # LP PRE-SCREEN LEAK FIX (2026-12-14): inconclusive
            # RugCheck on a manually-seeded shape (liq >= 0.5*MC) —
            # do not wake this run and do not mark woken, so the
            # resurrection path stays open for a later conclusive
            # read. Organic shape still fails open to a wake.
            result["prescreen_deferred_seeded"] = result.get("prescreen_deferred_seeded", 0) + 1
        elif status == "rejected" and passes(m) and (m.get("chg_m5") is None or m["chg_m5"] > -10.0) and prescreen is not False:
            if suppressed_entry(ca) is not None and not _rising(ca, m, last):
                # Failed the full check on dump gates / targeting within
                # the last hour and not recovering (MC + liq not both
                # rising vs the last snapshot): stay suppressed. The
                # resurrection path opens only on a real recovery —
                # that is the 1h suppression's escape valve, not a
                # bypass (Mmmmm 3x in 56 min, 2026-12-02).
                result["suppressed_1h"] = result.get("suppressed_1h", 0) + 1
            elif now - woken.get(ca, 0) <= SUPPRESS_H * 3600:
                # Woken on this CA within the last 2h and it failed the
                # full check then — a repeat verification rarely changes
                # the verdict (geeg failed Top10 7x in a day, pinned at
                # 21.5-22.5%). Skip this run; it re-surfaces
                # after the window, and stays visible in the digest.
                result["suppressed"] = result.get("suppressed", 0) + 1
            else:
                result["candidates"].append({
                    "symbol": symbol, "ca": ca, "source": info["source"], **m,
                })
                woken[ca] = int(now)

    result["resurrected"] = len(result["candidates"])
    result["wake"] = len(result["candidates"]) > 0

    in_band = [t for t in tokens if MC_MIN <= t["mc"] <= MC_MAX]
    movers = sorted(
        [t for t in tokens if t["mc_chg_1h"] is not None],
        key=lambda t: t["mc_chg_1h"], reverse=True)
    by_vol = sorted(tokens, key=lambda t: t["vol_h1"], reverse=True)
    closest = max(tokens, key=lambda t: (t["gates"], -abs(t["mc"] - 60000))) if tokens else None

    snapshot = {
        "time": datetime.fromtimestamp(now, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "checked": result["checked"],
        "feeds": feeds,
        "resurrected": result["resurrected"],
        "top_mc": [{"symbol": t["symbol"], "mc": round(t["mc"]), "chg_h1": t["chg_h1"],
                    "age_h": t["age_h"]} for t in sorted(in_band, key=lambda t: t["mc"], reverse=True)[:10]],
        "top_movers_1h": [{"symbol": t["symbol"], "mc": round(t["mc"]),
                           "mc_chg_1h": t["mc_chg_1h"]} for t in movers[:5]],
        "top_volume": [{"symbol": t["symbol"], "mc": round(t["mc"]),
                        "vol_h1": round(t["vol_h1"])} for t in by_vol[:5]],
        "closest": ({"symbol": closest["symbol"], "mc": round(closest["mc"]),
                     "gates": closest["gates"], "fails": closest["fails"]}
                    if closest else None),
    }
    result["snapshot"] = snapshot

    if not DRY_RUN:
        save_state(LAST_FILE, new_last)
        save_state(LATEST_FILE, snapshot)
        woken = {ca: ts for ca, ts in woken.items() if now - ts < 24 * 3600}
        save_state(WOKEN_FILE, woken)
        append_history(snapshot)
    print(json.dumps(result))


if __name__ == "__main__":
    main()
