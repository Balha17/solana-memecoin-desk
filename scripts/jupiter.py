#!/usr/bin/env python3
"""Jupiter Token API check for the GMGN paper-trading hooks.

Why this exists (verified 2026-12-09): Jupiter's Solana Token API
(https://api.jup.ag/tokens/v2, docs https://developers.jup.ag/docs/tokens)
answers one keyless GET with metadata, audit flags, holder count,
Organic Score and trading stats for a token. It is a corroborating
verification layer for the full check — it does NOT replace any gate.

  GET /search?query=<CA>
       200 -> JSON list of token objects; exact mint match = known.
       200 with empty list / no exact match -> token not in Jupiter's
       index (known=false; NOT a fail — Jupiter may lag on fresh
       graduates, and it only indexes tokens with a pool).
       non-200 / transport failure / unparseable -> unknown (known=null).
  Do NOT use the old v1 host tokens.jup.ag — it is unreachable from
  this VM (HTTP 000, verified 2026-12-09). The v2 base above works.

One token object carries:
  audit: mintAuthorityDisabled, freezeAuthorityDisabled,
         topHoldersPercentage, devMigrations, devMints
  holderCount, mcap, fdv, liquidity, usdPrice
  organicScore (0-100) + organicScoreLabel, isVerified
  stats 5m/1h/6h/24h, dev address, launchpad, graduatedPool, firstPool

Verified live 2026-12-09 on AMERICA
(<example-mint>): mint+freeze disabled,
topHolders 15.52%, organicScore 58.25 (medium), devMigrations 4,
devMints 45.

Usage: python3 jupiter.py <CA>
Prints ONE JSON object to stdout, exit code 0 always:
  {"ca", "known": true|false|null,
   "mint_authority_disabled": bool|null,
   "freeze_authority_disabled": bool|null,
   "top_holders_pct": float|null, "holder_count": int|null,
   "organic_score": float|null, "organic_score_label": str|null,
   "dev_migrations": int|null, "dev_mints": int|null,
   "mcap": float|null, "liquidity": float|null, "usd_price": float|null,
   "verified": bool|null, "error": str|null}
Semantics (do not change without user approval):
  known=true  -> token found; fields above are usable corroboration.
  known=false -> token not in Jupiter's index; no corroboration,
                 NOT a fail — the check proceeds on the other layers.
  known=null  -> UNKNOWN (endpoint error/timeout/invalid CA);
                 never a pass, never a fail.
  holderCount is NOT the holders leg: Jupiter counts differently from
  RugCheck (AMERICA: Jupiter 365 vs RugCheck 3,411) — keep RugCheck
  holders for the 300 line and the holders-leg trend.
Rate limit: keyless 0.5 rps (min 2s between calls). This helper is for
verification use only (1 call per candidate), never polling. A small
timestamp file throttles repeat invocations; it fails open.
Transport is curl (robust through the egress proxy; same pattern as
the sibling helper bubblemaps.py). No key, no spending, no wallet.
"""
import json
import os
import re
import subprocess
import sys
import time

BASE = "https://api.jup.ag/tokens/v2"
UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0 Safari/537.36")
TIMEOUT = 30
MIN_INTERVAL_S = 2.0
THROTTLE_FILE = os.path.expanduser("~/hooks/state/jupiter_last_call.txt")
_B58 = re.compile(r"^[1-9A-HJ-NP-Za-km-z]{32,44}$")


def _throttle():
    """Respect keyless 0.5 rps: sleep if the last call was <2s ago.
    Fails open on any error (never blocks the check)."""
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


def check(ca):
    result = {
        "ca": ca,
        "known": None,
        "mint_authority_disabled": None,
        "freeze_authority_disabled": None,
        "top_holders_pct": None,
        "holder_count": None,
        "organic_score": None,
        "organic_score_label": None,
        "dev_migrations": None,
        "dev_mints": None,
        "mcap": None,
        "liquidity": None,
        "usd_price": None,
        "verified": None,
        "error": None,
    }
    if not _B58.match(ca or ""):
        result["error"] = "invalid CA format"
        return result
    _throttle()
    url = BASE + "/search?query=" + ca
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
    if isinstance(payload, dict):
        payload = [payload]
    if not isinstance(payload, list):
        result["error"] = "unexpected payload shape"
        return result
    token = None
    for item in payload:
        if isinstance(item, dict) and item.get("id") == ca:
            token = item
            break
    if token is None:
        # 200 but no exact mint match: token not in Jupiter's index.
        result["known"] = False
        return result
    result["known"] = True
    audit = token.get("audit") or {}
    try:
        result["mint_authority_disabled"] = (
            None if audit.get("mintAuthorityDisabled") is None
            else bool(audit.get("mintAuthorityDisabled")))
        result["freeze_authority_disabled"] = (
            None if audit.get("freezeAuthorityDisabled") is None
            else bool(audit.get("freezeAuthorityDisabled")))
        th = audit.get("topHoldersPercentage")
        result["top_holders_pct"] = None if th is None else round(float(th), 2)
        dm = audit.get("devMigrations")
        result["dev_migrations"] = None if dm is None else int(dm)
        dmi = audit.get("devMints")
        result["dev_mints"] = None if dmi is None else int(dmi)
        hc = token.get("holderCount")
        result["holder_count"] = None if hc is None else int(hc)
        oscore = token.get("organicScore")
        result["organic_score"] = (
            None if oscore is None else round(float(oscore), 2))
        result["organic_score_label"] = token.get("organicScoreLabel")
        mc = token.get("mcap")
        result["mcap"] = None if mc is None else float(mc)
        liq = token.get("liquidity")
        result["liquidity"] = None if liq is None else float(liq)
        px = token.get("usdPrice")
        result["usd_price"] = None if px is None else float(px)
        if token.get("isVerified") is not None:
            result["verified"] = bool(token.get("isVerified"))
    except (TypeError, ValueError):
        result["error"] = "unparseable token fields"
        result["known"] = None
    return result


def main(argv):
    if len(argv) < 2 or argv[1] in ("-h", "--help"):
        print(__doc__)
        print("usage: python3 jupiter.py <CA>")
        return 0
    print(json.dumps(check(argv[1])))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
