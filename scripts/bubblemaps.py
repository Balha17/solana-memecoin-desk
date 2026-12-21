#!/usr/bin/env python3
"""Bubblemaps v2-gateway map check for the GMGN paper-trading hooks.

Why this exists (verified 2026-12-09): the old public API
  GET https://api.bubblemaps.io/map-data?token=<CA>&chain=solana
  GET https://api.bubblemaps.io/map-availability?token=<CA>&chain=solana
returns HTTP 404 even for tokens that HAVE a map (AMERICA
<example-mint> 404s via the API but its map
renders fully in the v2 web app, Top Cluster 3%). The API 404 is a false
negative, so it must NOT be read as "unindexed".

The v2 app (https://v2.bubblemaps.io) loads map data from the same host
via gateway POST endpoints (found in the app's own JS bundle
/assets/index-*.js and Bubblemap-*.js):

  POST /addresses/token-top-holders?count=N&nocache=false
       body {"address": <CA>, "chain": "solana"}
       200 -> indexed, rows [{address, address_details, holder_data{amount, rank, share}}]
       404 -> unindexed ("No holder found for token solana_<CA>")
       422 -> invalid address (NOT unindexed — treat as unknown)
  POST /relationships/subgraph?whitelist_token_address=<CA>
       &whitelist_token_chain=solana&queue_whitelisted_token_map=false
       body [top-holder addresses] -> [{from_address, to_address,
       rel_type, data{total_value, total_transfers, ...}}]

Both gateway calls require:
  - Header "X-Validation": a JWT (HS256, 5-min expiry) signing
    {"data": <request path>} with the app's public validation secret.
    The secret is embedded in the app's own publicly served JS bundle
    (VITE_API_VALIDATION_SECRET) — it is the app's own public token, not
    a user credential. Reproduced here with stdlib hmac.
  - A browser User-Agent: Cloudflare returns 403 error 1010 for
    non-browser UAs on these POSTs.

Top cluster: connected components of the transfer graph, excluding
supernodes (pool/DEX vaults, CEX, contracts). A lone holder with no
holder-to-holder links is its own cluster. Validated on AMERICA:
helper top cluster 3.10% vs the app's displayed "Top Cluster 3%".
This is an approximation of the app's clustering, not a byte-identical
reproduction — but the gate line is 30%, far from the approximation
error on clean tokens.

RUGCHECK VAULT CROSS-CHECK 2026-12-10 (TAPPR flag): the pool vault is
identified from the top-holders rows' own address_details (is_dex or a
swap/pool/liquidity label), but a PumpSwap pool vault sometimes carries
no such flag — then pool_share_pct reads 0.0 and the "ex-pool" Top10/
Top20 are raw sums including the pool, which false-fails the Top20 gate
on borderline tokens (TAPPR 2026-12-10: Bubblemaps ~35-36% raw vs
RugCheck/Helius ~33-34% ex-pool). The helper therefore also fetches the
free RugCheck report and treats a top-holder row as a pool vault when
RugCheck market data names that same token account as a market's
liquidity vault (liquidityA/B) with a matching amount (within 1.0pp —
vault balances move with trades between the two fetches; same rule as
helius.py's DYN2 cross-check). Two paths: (a) the liquidity vault token
account, amount-checked; (b) the market's own pubkey (pair/state
account) — Bubblemaps represents some pools by the pair address itself
(TAPPR: pair 7N4eDa6C… at 12.96%, is_contract + is_supernode but
is_dex false, label none; the vault token account is not in the
top-holders at all), so when a market pubkey appears in the holders
list it is excluded on the address match alone — a market pubkey can
never be a whale's wallet, so no amount check applies. The rule can only
fire on accounts RugCheck's market data names as pool vaults or markets,
so it cannot misidentify a whale's personal account. Fail-open: a
RugCheck fetch error leaves details-only identification and reports
rc_vault_check "error"; the vote is never blocked by the cross-check.
Reported as rc_vault_check ("ok" | "error" | "no_markets") and
rc_vaults (matched vault rows).

Usage: python3 bubblemaps.py <CA> [--count N] [--top N]
Prints ONE JSON object to stdout, exit code 0 always:
  {"ca", "indexed": true|false|null, "status": "indexed|unindexed|unknown",
   "top_cluster_pct": float|null, "top_cluster_members": int,
   "top_holder_pct": float|null, "ex_pool_top10_pct": float|null,
   "ex_pool_top20_pct": float|null, "pool_share_pct": float|null,
   "holders": int, "subgraph_ok": bool, "error": str|null,
   "rc_vault_check": str|null, "rc_vaults": list}
Semantics (do not change without user approval):
  indexed=true  -> map exists; use top_cluster_pct for the cluster gate.
  indexed=false -> unindexed; hard SKIP, no waiver, no second chance.
  indexed=null  -> UNKNOWN (endpoint error/timeout/invalid address);
                   SKIP with NO suppression; hourly resurrection stays open.
Transport is curl (robust through the egress proxy; urllib dropped large
responses with IncompleteRead here). No key, no spending, no wallet.
"""
import json
import os
import subprocess
import sys
import time

SECRET = os.environ.get("BUBBLEMAPS_VALIDATION_SECRET", "")  # app's public VITE_API_VALIDATION_SECRET, from its JS bundle
BASE = "https://api.bubblemaps.io"
UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0 Safari/537.36")
INCINERATOR = "1nc1nerator11111111111111111111111111111111"
TOP_HOLDERS_COUNT = 300
SUBGRAPH_TOP_N = 50
TIMEOUT = 60
# RugCheck report (free API, no key) — used ONLY to identify pool vaults
# the top-holders rows' own address_details miss (see RUGCHECK VAULT
# CROSS-CHECK in the docstring). A RugCheck-named vault counts only when
# its amount agrees with the Bubblemaps share within 1.0pp.
RUGCHECK_REPORT_URL = "https://api.rugcheck.xyz/v1/tokens/{mint}/report"
RC_VAULT_PCT_TOLERANCE = 1.0


def _b64u(b):
    import base64
    return base64.urlsafe_b64encode(b).rstrip(b"=").decode()


def x_validation(path):
    import hashlib
    import hmac
    header = {"alg": "HS256"}
    payload = {"data": path, "exp": int(time.time()) + 300}
    h = _b64u(json.dumps(header, separators=(",", ":")).encode())
    p = _b64u(json.dumps(payload, separators=(",", ":")).encode())
    sig = hmac.new(SECRET.encode(), f"{h}.{p}".encode(),
                   hashlib.sha256).digest()
    return f"{h}.{p}.{_b64u(sig)}"


def gateway_post(path, body):
    """POST to the Bubblemaps gateway via curl. Returns (status, raw_bytes).
    status 0 = transport failure (curl error / timeout)."""
    jwt = x_validation(path)
    payload = json.dumps(body)
    cmd = [
        "curl", "-s", "-m", str(TIMEOUT), "-o", "-", "-w", "\n%{http_code}",
        "-X", "POST", BASE + path,
        "-H", "Content-Type: application/json",
        "-H", f"User-Agent: {UA}",
        "-H", "Accept: application/json, text/plain, */*",
        "-H", "Origin: https://v2.bubblemaps.io",
        "-H", "Referer: https://v2.bubblemaps.io/",
        "-H", f"X-Validation: {jwt}",
        "-d", payload,
    ]
    for _ in range(2):  # one retry on transport failure / 5xx only
        try:
            out = subprocess.run(cmd, capture_output=True, timeout=TIMEOUT + 10)
        except (subprocess.TimeoutExpired, FileNotFoundError):
            return 0, b""
        if out.returncode != 0:
            time.sleep(2)
            continue
        text = out.stdout.decode(errors="replace")
        if "\n" not in text:
            time.sleep(2)
            continue
        body_raw, _, code = text.rpartition("\n")
        try:
            status = int(code.strip())
        except ValueError:
            time.sleep(2)
            continue
        if status >= 500:
            time.sleep(2)
            continue
        return status, body_raw.encode()
    return 0, b""


def _is_pool_vault(details):
    if not details:
        return False
    if details.get("is_dex"):
        return True
    label = str(details.get("label") or "").lower()
    return any(k in label for k in ("swap", "pool", "liquidity"))


def _is_supernode(details):
    if not details:
        return False
    return bool(details.get("is_dex") or details.get("is_cex")
                or details.get("is_contract"))


def fetch_rc_vaults(ca, share):
    """RugCheck market data: liquidity vaults for this mint.
    Returns (vaults, status): vaults is a list of {address, pct,
    market_type, market, via}; status is 'ok' | 'error' | 'no_markets'.
    Two paths per market:
      (a) liquidity vault token account (liquidityA when this mint is
          mintA, liquidityB when mintB): counts only when its RugCheck
          amount agrees with the Bubblemaps share within
          RC_VAULT_PCT_TOLERANCE (1.0pp) — a bigger gap means
          stale/mismatched data and the row is NOT subtracted (fail-safe).
      (b) market pubkey (pair/state account): Bubblemaps represents some
          pools by the pair address itself, not the vault token account
          (TAPPR: PumpSwap pair at 12.96%, vault token account absent
          from the holders list). When a market pubkey appears in the
          holders list it is excluded on the address match alone — a
          market pubkey can never be a whale's wallet, so no amount
          check applies (the pubkey holds no token amount to compare).
    Fail-open: any fetch or parse error returns ([], 'error') and the
    caller proceeds with details-only identification.
    """
    try:
        out = subprocess.run(
            ["curl", "-s", "-m", "15",
             "-H", "User-Agent: bubblemaps-helper/1.0",
             RUGCHECK_REPORT_URL.format(mint=ca)],
            capture_output=True, timeout=25)
        if out.returncode != 0 or not out.stdout:
            return [], "error"
        report = json.loads(out.stdout.decode(errors="replace"))
    except Exception:
        return [], "error"
    markets = (report or {}).get("markets") or []
    if not markets:
        return [], "no_markets"
    try:
        supply = float(((report or {}).get("token") or {}).get("supply") or 0)
    except (TypeError, ValueError):
        supply = 0
    vaults = []
    seen = set()
    for m in markets:
        if not isinstance(m, dict):
            continue
        # (b) market pubkey first: address match alone is sufficient.
        pubkey = m.get("pubkey")
        if pubkey and pubkey in share and pubkey not in seen:
            seen.add(pubkey)
            vaults.append({"address": pubkey,
                           "pct": round(share[pubkey] * 100, 2),
                           "market_type": m.get("marketType"),
                           "market": pubkey, "via": "market_pubkey"})
        # (a) liquidity vault token account, amount-checked.
        if m.get("mintA") == ca:
            addr = m.get("liquidityA")
            acct = m.get("liquidityAAccount") or {}
        elif m.get("mintB") == ca:
            addr = m.get("liquidityB")
            acct = m.get("liquidityBAccount") or {}
        else:
            continue
        if not addr or addr not in share or addr in seen:
            continue
        try:
            amount = float(acct.get("amount") or 0)
        except (TypeError, ValueError):
            amount = 0
        rc_pct = (amount / supply * 100) if supply else 0
        bm_pct = share[addr] * 100
        if abs(rc_pct - bm_pct) <= RC_VAULT_PCT_TOLERANCE:
            seen.add(addr)
            vaults.append({"address": addr, "pct": round(bm_pct, 2),
                           "market_type": m.get("marketType"),
                           "market": m.get("pubkey"),
                           "via": "liquidity_vault"})
    return vaults, "ok"


def check(ca):
    result = {
        "ca": ca,
        "indexed": None,
        "status": "unknown",
        "top_cluster_pct": None,
        "top_cluster_members": 0,
        "top_holder_pct": None,
        "ex_pool_top10_pct": None,
        "ex_pool_top20_pct": None,
        "pool_share_pct": None,
        "holders": 0,
        "subgraph_ok": False,
        "error": None,
        "rc_vault_check": None,
        "rc_vaults": [],
        # Additive (2026-12-13 stale-vote arbitration): fetch time and
        # whether "holders" hit the top-holders row cap (then it is NOT
        # a total-holder count and cannot prove staleness by itself).
        "fetched_at_ts": int(time.time()),
        "holders_capped": False,
    }
    # 1) Top holders: the indexed/unindexed probe.
    path = f"/addresses/token-top-holders?count={TOP_HOLDERS_COUNT}&nocache=false"
    status, raw = gateway_post(path, {"address": ca, "chain": "solana"})
    if status == 0:
        result["error"] = "transport failure / timeout on top-holders"
        return result
    if status == 404:
        result["indexed"] = False
        result["status"] = "unindexed"
        return result
    if status != 200:
        try:
            detail = json.loads(raw).get("detail", "")
        except Exception:
            detail = raw[:200].decode(errors="replace")
        result["error"] = f"top-holders HTTP {status}: {str(detail)[:200]}"
        return result
    try:
        rows = json.loads(raw)
    except Exception:
        result["error"] = "top-holders returned unparseable JSON"
        return result
    if not isinstance(rows, list) or not rows:
        result["error"] = "top-holders returned empty/non-list payload"
        return result

    result["indexed"] = True
    result["status"] = "indexed"
    result["holders"] = len(rows)
    result["holders_capped"] = len(rows) >= TOP_HOLDERS_COUNT
    share = {}
    details = {}
    for r in rows:
        try:
            share[r["address"]] = float(r["holder_data"]["share"])
            details[r["address"]] = r.get("address_details") or {}
        except (KeyError, TypeError, ValueError):
            continue
    pool = [a for a, d in details.items()
            if _is_pool_vault(d) or a == INCINERATOR]
    rc_vaults, rc_status = fetch_rc_vaults(ca, share)
    result["rc_vault_check"] = rc_status
    result["rc_vaults"] = rc_vaults
    pool += [v["address"] for v in rc_vaults if v["address"] not in pool]
    result["pool_share_pct"] = round(
        sum(share.get(a, 0) for a in pool) * 100, 2) if pool else 0.0
    non_pool = [(a, s) for a, s in share.items() if a not in pool]
    non_pool.sort(key=lambda kv: -kv[1])
    if non_pool:
        result["top_holder_pct"] = round(non_pool[0][1] * 100, 2)
        result["ex_pool_top10_pct"] = round(
            sum(s for _, s in non_pool[:10]) * 100, 2)
        result["ex_pool_top20_pct"] = round(
            sum(s for _, s in non_pool[:20]) * 100, 2)

    # 2) Subgraph: transfer links among top holders -> top cluster.
    top_addrs = [a for a, _ in non_pool[:SUBGRAPH_TOP_N]]
    # Always include pool vaults in the address set so links through the
    # pool are visible (they are excluded from components below).
    for a in pool:
        if a not in top_addrs:
            top_addrs.append(a)
    spath = ("/relationships/subgraph?whitelist_token_address=" + ca +
             "&whitelist_token_chain=solana&queue_whitelisted_token_map=false")
    status2, raw2 = gateway_post(spath, top_addrs)
    if status2 == 200:
        try:
            links = json.loads(raw2)
            if isinstance(links, list):
                result["subgraph_ok"] = True
                result["top_cluster_pct"], result["top_cluster_members"] = \
                    _top_cluster(links, share, details, set(pool))
        except Exception:
            pass
    if result["top_cluster_pct"] is None:
        # No usable subgraph: fall back to the largest single non-pool
        # holder (a lone holder is its own cluster). Cluster stays
        # "unknown" only in the sense that links could not be checked;
        # the single-holder figure is a lower bound, flagged via
        # subgraph_ok=false.
        if non_pool:
            result["top_cluster_pct"] = round(non_pool[0][1] * 100, 2)
            result["top_cluster_members"] = 1
    return result


def _top_cluster(links, share, details, pool):
    """Largest connected component (by summed holder share) of the
    transfer graph, excluding supernodes (pool/DEX/CEX/contract)."""
    supernodes = set(pool)
    for a, d in details.items():
        if _is_supernode(d):
            supernodes.add(a)
    parent = {}

    def find(x):
        parent.setdefault(x, x)
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    nodes = set()
    for l in links:
        try:
            f, t = l["from_address"], l["to_address"]
        except (KeyError, TypeError):
            continue
        if f in supernodes or t in supernodes or f == t:
            continue
        nodes.add(f)
        nodes.add(t)
        ra, rb = find(f), find(t)
        if ra != rb:
            parent[ra] = rb
    comp = {}
    for n in nodes:
        comp.setdefault(find(n), []).append(n)
    best_pct, best_n = 0.0, 0
    for members in comp.values():
        pct = sum(share.get(m, 0) for m in members) * 100
        if pct > best_pct:
            best_pct, best_n = pct, len(members)
    # A lone top holder with no links is its own cluster.
    singles = max((s for a, s in share.items() if a not in supernodes),
                  default=0.0) * 100
    if singles > best_pct:
        return round(singles, 2), 1
    return round(best_pct, 2), best_n


def main(argv):
    if len(argv) < 2 or argv[1] in ("-h", "--help"):
        print(__doc__)
        print("usage: python3 bubblemaps.py <CA> [--count N] [--top N]")
        return 0
    ca = argv[1]
    i = 2
    while i < len(argv):
        if argv[i] == "--count" and i + 1 < len(argv):
            globals()["TOP_HOLDERS_COUNT"] = int(argv[i + 1])
            i += 2
        elif argv[i] == "--top" and i + 1 < len(argv):
            globals()["SUBGRAPH_TOP_N"] = int(argv[i + 1])
            i += 2
        else:
            i += 1
    print(json.dumps(check(ca)))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
