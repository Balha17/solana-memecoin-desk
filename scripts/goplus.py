#!/usr/bin/env python3
"""GoPlus Solana token-security check for the GMGN paper-trading hooks.

Why this exists (verified live 2026-12-10): GoPlus's Solana
token-security open API answers one keyless GET with mint/freeze
authority flags, metadata and total supply, and — for established,
indexed tokens — a top-10 holder list (with percent + lock flags),
holder_count and lp_holders.

  GET https://api.gopluslabs.io/api/v1/solana/token_security
      ?contract_addresses=<CA>
       200 {"code": 1, "message": "ok", "result": {<CA>: {...}}}
       code != 1 / non-200 / transport failure -> unknown.

Verified live 2026-12-10:
  TYRION <example-mint>: 200 in ~0.9s,
    mintable status "0" (no mint authority), freezable status "0",
    total_supply 955,273,418.12 — but NO holders / holder_count /
    lp_holders / dex fields.
  $1 <example-mint>: same shape, no
    holder fields. JOSE <example-mint>:
    same, no holder fields.
  USDC EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v: FULL shape —
    holder_count, holders[10] (percent, is_locked, locked_detail),
    lp_holders, dex.
  Conclusion: GoPlus only carries holder/LP data for established
  indexed tokens. Fresh pump.fun graduates — exactly the tokens this
  desk checks — return mint/freeze + metadata + supply ONLY. So
  GoPlus is an independent mint/freeze corroboration vote (Jupiter
  already gives the same), NOT a holders or LP-lock source for our
  candidates. Do not treat missing holder fields as a fail.

Rate limit: docs conflict (30 calls/min vs 150 CU/min unauthenticated).
12 rapid calls from this VM all returned 200 with no 429, but the
helper throttles to 1 call / 2s anyway: verification use only
(1 call per candidate), never polling. Transport is curl, same pattern
as the sibling helpers jupiter.py / bubblemaps.py. No key, no spending,
no wallet.

Usage: python3 goplus.py <CA>
Prints ONE JSON object to stdout, exit code 0 always:
  {"ca", "known": true|false|null,
   "mint_authority_present": bool|null,
   "freeze_authority_present": bool|null,
   "mint_authority": str|null, "freeze_authority": str|null,
   "total_supply": float|null,
   "holder_count": int|null, "top_holder_pct": float|null,
   "top10_pct": float|null, "lp_holders": int|null,
   "dex_count": int, "trusted_token": bool|null, "error": str|null}
Semantics (do not change without user approval):
  known=true  -> GoPlus returned a record for the CA.
  known=false -> code != 1 or CA absent from result (token unknown to
                 GoPlus); NOT a fail.
  known=null  -> UNKNOWN (endpoint error/timeout/invalid CA); never a
                 pass, never a fail.
  mint/freeze_authority_present=true -> reject (same rule as RugCheck /
  Jupiter). false -> corroborates disabled.
  holder_count/top10_pct null -> GoPlus has no holder data for this
  token (normal for fresh graduates); NEVER a fail, never a pass.
"""
import json
import os
import re
import subprocess
import sys
import time

BASE = "https://api.gopluslabs.io/api/v1/solana/token_security"
UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0 Safari/537.36")
TIMEOUT = 30
MIN_INTERVAL_S = 2.0
THROTTLE_FILE = os.path.expanduser("~/hooks/state/goplus_last_call.txt")
_B58 = re.compile(r"^[1-9A-HJ-NP-Za-km-z]{32,44}$")


def _throttle():
    """1 call / 2s (<=30 calls/min). Fails open on any error."""
    try:
        last = float(open(THROTTLE_FILE).read().strip())
        wait = MIN_INTERVAL_S - (time.time() - last)
        if wait > 0:
            time.sleep(wait)
    except Exception:
        pass
    try:
        os.makedirs(os.path.dirname(THROTTLE_FILE), exist_ok=True)
        with open(THROTTLE_FILE, "w") as f:
            f.write(str(time.time()))
    except Exception:
        pass


def _get(url):
    """GET via curl. Returns (status, raw_bytes); status 0 = transport failure."""
    cmd = [
        "curl", "-s", "-m", str(TIMEOUT), "-o", "-", "-w", "\n%{http_code}",
        "-H", f"User-Agent: {UA}",
        "-H", "Accept: application/json",
        url,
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


def _auth_present(field):
    """GoPlus authority shape: {"authority": [...], "status": "0"|"1"}.
    status "1" (or a non-empty authority list) = an authority exists.
    Returns bool, or None if the field is absent/unparseable."""
    if not isinstance(field, dict):
        return None
    status = str(field.get("status", ""))
    auth = field.get("authority") or []
    if status == "1" or (isinstance(auth, list) and len(auth) > 0):
        return True
    if status == "0":
        return False
    return None


def check(ca):
    result = {
        "ca": ca,
        "known": None,
        "mint_authority_present": None,
        "freeze_authority_present": None,
        "mint_authority": None,
        "freeze_authority": None,
        "total_supply": None,
        "holder_count": None,
        "top_holder_pct": None,
        "top10_pct": None,
        "lp_holders": None,
        "dex_count": 0,
        "trusted_token": None,
        "error": None,
    }
    if not _B58.match(ca or ""):
        result["error"] = "invalid CA format"
        return result
    _throttle()
    url = BASE + "?contract_addresses=" + ca
    status, raw = _get(url)
    if status == 0:
        result["error"] = "transport failure / timeout"
        return result
    if status != 200:
        result["error"] = f"HTTP {status}"
        return result
    try:
        payload = json.loads(raw)
    except Exception:
        result["error"] = "unparseable JSON"
        return result
    if not isinstance(payload, dict) or payload.get("code") != 1:
        result["known"] = False
        result["error"] = "GoPlus code != 1: %s" % str(payload.get("message"))[:120] \
            if isinstance(payload, dict) else "unexpected payload shape"
        return result
    recs = payload.get("result") or {}
    rec = None
    for key, val in recs.items():
        if isinstance(val, dict) and key.lower() == ca.lower():
            rec = val
            break
    if rec is None:
        result["known"] = False
        return result
    result["known"] = True
    mintable = rec.get("mintable") or {}
    freezable = rec.get("freezable") or {}
    result["mint_authority_present"] = _auth_present(mintable)
    result["freeze_authority_present"] = _auth_present(freezable)
    m_auth = mintable.get("authority") or []
    f_auth = freezable.get("authority") or []

    def _addr(a):
        if isinstance(a, dict):
            return a.get("address")
        return a
    result["mint_authority"] = _addr(m_auth[0]) if m_auth else None
    result["freeze_authority"] = _addr(f_auth[0]) if f_auth else None
    try:
        ts = rec.get("total_supply")
        result["total_supply"] = None if ts is None else float(ts)
        hc = rec.get("holder_count")
        result["holder_count"] = None if hc is None else int(hc)
        holders = rec.get("holders") or []
        if isinstance(holders, list) and holders:
            pcts = []
            for h in holders:
                try:
                    pcts.append(float(h.get("percent")))
                except (TypeError, ValueError):
                    pass
            if pcts:
                result["top_holder_pct"] = round(max(pcts), 2)
                result["top10_pct"] = round(sum(sorted(pcts, reverse=True)[:10]), 2)
        lp = rec.get("lp_holders")
        if isinstance(lp, list):
            result["lp_holders"] = len(lp)
        elif isinstance(lp, (int, float)):
            result["lp_holders"] = int(lp)
        dex = rec.get("dex")
        if isinstance(dex, list):
            result["dex_count"] = len(dex)
        tt = rec.get("trusted_token")
        if tt is not None:
            result["trusted_token"] = bool(tt)
    except (TypeError, ValueError):
        result["error"] = "unparseable token fields"
        result["known"] = None
    return result


def main(argv):
    if len(argv) < 2 or argv[1] in ("-h", "--help"):
        print(__doc__)
        print("usage: python3 goplus.py <CA>")
        return 0
    print(json.dumps(check(argv[1])))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
