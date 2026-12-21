#!/usr/bin/env python3
"""On-chain fallback verification when RugCheck is unreachable/not-indexed.

Built 2026-12-17 (free resilience upgrade, no gate loosened). Verifies,
per leg, only what can be PROVEN free on-chain; anything else stays
explicitly unverified and the candidate must SKIP on that leg.

Legs:
  mint_freeze : mint account jsonParsed authorities (authoritative).
  holders     : Helius DAS getTokenAccounts pagination, distinct owners
                with amount>0. Exact count only if enumeration completes;
                if distinct owners exceed 300 before the page cap, the
                >300 gate is verified as a lower bound (exact=null).
                NOTE method differs from RugCheck count; use for the
                >300 line only, trend needs same-source reads.
  dev         : creator from Jupiter `dev` field ONLY (PumpSwap pool
                layout creator at offset 11 is the pool creator, proven
                != token creator on Lab 2026-12-17; reported as
                pool_creator flag, never decides dev); balance via
                getTokenAccountsByOwner / supply. No Jupiter dev ->
                unverified.
  lp          : PumpSwap main pool only: LP mint from pool layout
                (candidate accepted as base OR quote mint, 2026-12-18);
                LP supply 0 = burned 100% verified; supply>0 with all
                LP held by canonical incinerator = burned verified;
                otherwise unverified (locker contracts not provable
                free here). Non-PumpSwap main pool -> unverified.
  insiders    : NOT verifiable free on-chain (graph analysis) ->
                always unverified here; existing insiders option-B
                flag-only semantics apply, never a pass from this script.
  danger      : creator rugged-history NOT verifiable free ->
                unverified; no known-danger claim is made.

Usage: python3 onchain_fallback.py <CA>
Prints ONE JSON object, exit 0 always. No key printed, no wallet.
"""
import base64
import json
import re
import subprocess
import sys
import urllib.request


RPC_URL = "https://mainnet.helius-rpc.com/"
ALLOWED_HOSTS = ["mainnet.helius-rpc.com", "api.helius.xyz"]
HELIUS_API_KEY_ENV = "HELIUS_API_KEY"
INCINERATOR = "1nc1nerator11111111111111111111111111111111"
PUMPSWAP = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
_B58 = re.compile(r"^[1-9A-HJ-NP-Za-km-z]{32,44}$")
_AL = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
HOLDER_PAGE_LIMIT = 1000
HOLDER_MAX_PAGES = 10


def b58encode(b):
    n = int.from_bytes(b, "big")
    s = ""
    while n:
        n, r = divmod(n, 58)
        s = _AL[r] + s
    return "1" * (len(b) - len(b.lstrip(b"\0"))) + s


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        raise RuntimeError("redirect refused")


def rpc(method, params):
    url = RPC_URL + "?api-key=" + os.environ.get(HELIUS_API_KEY_ENV, "")
    payload = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method,
                          "params": params}).encode()
    req = urllib.request.Request(url, data=payload,
                                 headers={"Content-Type": "application/json"},
                                 method="POST")
    with urllib.request.build_opener(NoRedirect()).open(req, timeout=30) as resp:
        data = json.loads(resp.read().decode())
    if isinstance(data, dict) and data.get("error"):
        raise RuntimeError(f"RPC error {method}: {data['error']}")
    return data.get("result")


def leg(status, **kw):
    d = {"status": status}
    d.update(kw)
    return d


def decide_holders(distinct, complete):
    """Pure decision: returns (status, exact_count_or_None, lower_bound)."""
    if complete:
        return ("verified", distinct, distinct)
    if distinct > 300:
        return ("verified_lower_bound", None, distinct)
    return ("unverified", None, distinct)


def parse_pumpswap_pool(data, ca):
    """Pure PumpSwap Pool layout parse (Anchor struct, offsets fixed):
    discriminator 0:8, pool_bump 8, index 9:11, creator 11:43,
    base_mint 43:75, quote_mint 75:107, lp_mint 107:139,
    pool_base_token_account 139:171, pool_quote_token_account 171:203.

    The candidate may sit on EITHER side of the pool: pools created
    with SOL/USDC as base put the token at quote_mint (75:107), which
    the original base-only check rejected as a layout mismatch
    (POICHONK + HASH lost on this leg alone, 2026-12-18). lp_mint
    offset is identical in both orientations, so accepting either
    side proves the same LP leg; no gate is loosened.

    Returns dict(pool_creator, base_mint, quote_mint, lp_mint,
    orientation) or None when the account is too short or neither
    side is the candidate (then the LP leg stays unverified)."""
    if not data or len(data) < 203:
        return None
    base_mint = b58encode(data[43:75])
    quote_mint = b58encode(data[75:107])
    if ca == base_mint:
        orientation = "base"
    elif ca == quote_mint:
        orientation = "quote"
    else:
        return None
    return {"pool_creator": b58encode(data[11:43]),
            "base_mint": base_mint, "quote_mint": quote_mint,
            "lp_mint": b58encode(data[107:139]),
            "orientation": orientation}


def decide_lp(lp_supply, lp_owners_amounts):
    """Pure decision. lp_owners_amounts: list[(owner, amount)] or None."""
    if lp_supply is None:
        return ("unverified", None)
    if lp_supply == 0:
        return ("verified", 100.0)
    if lp_owners_amounts is None:
        return ("unverified", None)
    total = sum(a for _, a in lp_owners_amounts)
    if total <= 0:
        return ("unverified", None)
    burned = sum(a for o, a in lp_owners_amounts if o == INCINERATOR)
    if burned >= total:
        return ("verified", 100.0)
    return ("unverified", None)


def main_pool(ca):
    """Largest-liquidity DexScreener pair. Returns dict or None."""
    try:
        out = subprocess.run(
            ["curl", "-s", "-m", "15",
             f"https://api.dexscreener.com/latest/dex/tokens/{ca}"],
            capture_output=True, timeout=25)
        pairs = (json.loads(out.stdout.decode(errors="replace")) or {}).get("pairs") or []
        pairs = [p for p in pairs if (p.get("liquidity") or {}).get("usd")]
        if not pairs:
            return None
        p = max(pairs, key=lambda x: (x.get("liquidity") or {}).get("usd") or 0)
        return {"dex": p.get("dexId"), "pair": p.get("pairAddress"),
                "liq_usd": (p.get("liquidity") or {}).get("usd")}
    except Exception:
        return None


def jupiter_dev(ca):
    try:
        out = subprocess.run(
            ["curl", "-s", "-m", "15", "-H", "User-Agent: Mozilla/5.0",
             f"https://api.jup.ag/tokens/v2/search?query={ca}"],
            capture_output=True, timeout=25)
        for item in json.loads(out.stdout.decode(errors="replace")) or []:
            if isinstance(item, dict) and item.get("id") == ca:
                dev = item.get("dev")
                return dev if dev and _B58.match(dev) else None
    except Exception:
        pass
    return None


def check(ca):
    r = {"ca": ca, "mint_freeze": leg("unverified"), "holders": leg("unverified"),
         "dev": leg("unverified"), "lp": leg("unverified"),
         "insiders": leg("unverified", reason="graph analysis not free on-chain; option-B flag-only"),
         "danger": leg("unverified", reason="creator history not provable free on-chain"),
         "main_pool": None, "error": None}
    if not _B58.match(ca or ""):
        r["error"] = "invalid CA format"
        return r
    supply_raw = None
    try:
        info = rpc("getAccountInfo", [ca, {"encoding": "jsonParsed"}])
        parsed = (((info or {}).get("value") or {}).get("data") or {}).get("parsed") or {}
        mint_info = parsed.get("info") or {}
        if parsed.get("type") == "mint" and "supply" in mint_info:
            supply_raw = int(mint_info["supply"])
            r["mint_freeze"] = leg(
                "verified",
                mint_authority=mint_info.get("mintAuthority"),
                freeze_authority=mint_info.get("freezeAuthority"),
                mint_disabled=mint_info.get("mintAuthority") is None,
                freeze_disabled=mint_info.get("freezeAuthority") is None)
    except Exception as e:
        r["mint_freeze"] = leg("unverified", reason=str(e)[:160])
    # holders enumeration
    try:
        owners, cursor, complete = set(), None, False
        for _ in range(HOLDER_MAX_PAGES):
            params = {"mint": ca, "limit": HOLDER_PAGE_LIMIT}
            if cursor:
                params["cursor"] = cursor
            res = rpc("getTokenAccounts", params) or {}
            accts = res.get("token_accounts") or []
            for a in accts:
                if (a.get("amount") or 0) > 0 and a.get("owner"):
                    owners.add(a["owner"])
            cursor = res.get("cursor")
            if len(accts) < HOLDER_PAGE_LIMIT or not cursor:
                complete = True
                break
            if len(owners) > 300:
                break
        status, exact, lower = decide_holders(len(owners), complete)
        r["holders"] = leg(status, count=exact, lower_bound=lower,
                           method="helius_das_distinct_owners_amount_gt_0",
                           complete=complete)
    except Exception as e:
        r["holders"] = leg("unverified", reason=str(e)[:160])
    # main pool / pumpswap layout
    pool = main_pool(ca)
    r["main_pool"] = pool
    creator, creator_src = None, None
    if pool and pool.get("pair"):
        try:
            info = rpc("getAccountInfo", [pool["pair"], {"encoding": "base64"}])
            value = (info or {}).get("value") or {}
            if value.get("owner") == PUMPSWAP:
                data = base64.b64decode(value["data"][0])
                parsed_pool = parse_pumpswap_pool(data, ca)
                if parsed_pool:
                    # Pool-layout creator is the POOL creator, proven
                    # != token creator on Lab (pool BQmX... vs RC/Jupiter
                    # creator 75u5...), so it must NOT decide dev leg.
                    r["pool_creator"] = parsed_pool["pool_creator"]
                    lp_mint = parsed_pool["lp_mint"]
                    try:
                        sup = rpc("getTokenSupply", [lp_mint]) or {}
                        lp_supply = int(((sup.get("value") or {}).get("amount")) or 0) \
                            if sup.get("value") is not None else None
                    except Exception:
                        lp_supply = None
                    owners_amounts = None
                    if lp_supply:
                        try:
                            res = rpc("getTokenAccounts",
                                      {"mint": lp_mint, "limit": 1000}) or {}
                            owners_amounts = [(a.get("owner"), a.get("amount") or 0)
                                              for a in res.get("token_accounts") or []]
                            if res.get("cursor") and len(owners_amounts) >= 1000:
                                owners_amounts = None  # incomplete enumeration
                        except Exception:
                            owners_amounts = None
                    status, pct = decide_lp(lp_supply, owners_amounts)
                    r["lp"] = leg(status, lp_mint=lp_mint, lp_supply=lp_supply,
                                  locked_pct=pct, method="pumpswap_lp_mint_supply",
                                  orientation=parsed_pool["orientation"],
                                  base_mint=parsed_pool["base_mint"],
                                  quote_mint=parsed_pool["quote_mint"])
                else:
                    r["lp"] = leg("unverified",
                                  reason="pumpswap layout: candidate on neither pool side"
                                  if len(data) >= 203 else
                                  f"pumpswap layout: account too short ({len(data)} bytes)")
            else:
                r["lp"] = leg("unverified",
                              reason=f"main pool program {value.get('owner')} layout not verified")
        except Exception as e:
            r["lp"] = leg("unverified", reason=str(e)[:160])
    if not creator:
        creator = jupiter_dev(ca)
        creator_src = "jupiter_dev" if creator else None
    if creator and supply_raw:
        try:
            res = rpc("getTokenAccountsByOwner",
                      [creator, {"mint": ca}, {"encoding": "jsonParsed"}]) or {}
            held = 0
            for v in res.get("value") or []:
                amt = (((v.get("account") or {}).get("data") or {}).get("parsed") or {}) \
                    .get("info", {}).get("tokenAmount", {}).get("amount")
                held += int(amt or 0)
            r["dev"] = leg("verified", creator=creator, source=creator_src,
                           balance_raw=held,
                           pct=round(held / supply_raw * 100, 4) if supply_raw else None)
        except Exception as e:
            r["dev"] = leg("unverified", creator=creator, source=creator_src,
                           reason=str(e)[:160])
    elif creator:
        r["dev"] = leg("unverified", creator=creator, source=creator_src,
                       reason="supply unknown")
    else:
        r["dev"] = leg("unverified", reason="creator not identifiable")
    return r


def main(argv):
    if len(argv) < 2 or argv[1] in ("-h", "--help"):
        print(__doc__)
        return 0
    print(json.dumps(check(argv[1])))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
