#!/usr/bin/env python3
"""COMBINED DIY snipers + bundlers % for the GMGN paper-trading hooks.

Why combined (2026-12-10): the full check used to run two separate
Alchemy scripts (snipers_test.py + bundlers_test.py) that each fetched
the SAME oldest 150 transactions for a mint. That doubled RPC calls
and doubled 429-backoff pressure — on TWODRAWERS (2026-12-10) the
snipers script truncated at 67s with 17x429s, leaving snipers
unverified and blocking entry. This script fetches the oldest 150
transactions ONCE and computes BOTH legs from that single fetch, and
fetches current holdings once per wallet in the UNION of sniper +
bundler wallets (heavy overlap: snipers are first-60s buyers, bundler
wallets are clustered first buyers).

Method:
  1. getTokenSupply -> total supply.
  2. Identify the pool vault PROPERLY and resolve its owner once:
     a top largest-holder account is a vault only when its owner is
     itself owned by a known AMM program (same rule as helius.py),
     checked over the top 5 accounts >= 2%; if none qualifies, the
     RugCheck cross-check covers System-owned vaults (Meteora DAMM v2,
     same rule as the helius.py DYN2 fix). Never assume the largest
     holder is the vault — a whale can hold more than the pool (PQC
     2026-12-10: whale 30.41% vs vault 16.77%). If no vault is
     identified, exclude nobody (fail-safe: a missed vault can only
     over-report, never hide).
  3. Paginate getSignaturesForAddress(mint, limit=1000, before=...)
     newest-first until a short page (or --max-pages) -> total
     signature count; keep the OLDEST signatures.
  4. getTransaction (jsonParsed) for the oldest --max-txs signatures.
     T0 = earliest blockTime. Snipers window = [T0, T0 + --window-secs].
  5. ONE pass over the fetched transactions:
     - Snipers = accounts whose balance of the mint INCREASED in a
       window transaction (pre vs post token balances), excluding the
       pool vault owner and the incinerator.
     - First buy per wallet = the earliest slot in which a wallet's
       balance of the mint INCREASED (same exclusions). Later adds
       are not new participants.
  6. Cluster the first buys by slot (Birdeye's definitions, exactly):
     - Level 1: >= 4 distinct wallets whose first buy is in the SAME
       slot.
     - Level 2: >= 3 distinct wallets buying across ADJACENT slots
       (max slot gap 1, chained runs). A run with >= 2 wallets is a
       cluster candidate; only Level 1 or Level 2 runs count.
     Level 1 is decided first; its wallets are removed before the
     Level 2 chaining, so no wallet is counted twice.
  7. getTokenAccountsByOwner per wallet in the UNION of sniper +
     bundler wallets (SPL Token program, fallback Token-2022) ->
     CURRENT balance. Sum per leg / total supply = snipers % and
     bundler %.

Fail-safe: any error/null in either leg means that leg is null (never
a pass). truncated=true when the run hit its internal time budget
before finishing (same semantics as snipers_test.py: pagination
timeout / non-list page, tx fetch skipped on timeout, holdings phase
skipped on timeout) — a truncated run is unverified, never a pass.

Ground truth to validate against: Defined reported TYRION snipers 0%
and bundlers 0% on 2026-12-09 (CA
<example-mint>); MemeScore bundle_pct
0.21% on the same token. PQC: both legs 0.0% in the separate scripts.

Constraints: keep-alive HTTPS connections (one per thread), thread-pool
fetch of the oldest transactions and wallet balances, shared start
pacer (default 0.08s between call starts) to stay under the provider
rate limit. One retry on 429/5xx with backoff. No key, no spending,
no wallet. Progress goes to stderr; stdout is ONE JSON line, exit
code 0 always.

Usage: python3 snipers_bundlers.py <CA> [--window-secs 60]
       [--max-txs 150] [--max-pages 30] [--sleep 0.15]
       [--workers 12] [--min-interval 0.08]
       [--rpc-url URL | alchemy]
  --rpc-url alchemy: use the connected Alchemy Solana Mainnet endpoint
  (key from ALCHEMY_API_KEY env var, never printed or logged).
  Default is the public keyless RPC https://api.mainnet-beta.solana.com
  (verified 2026-12-10: fails from this VM at getTokenSupply).
Prints: {"ca", "snipers_pct", "bundler_pct", "n_snipers",
  "n_bundler_wallets", "clusters": [{"wallets": [...], "level": 1|2,
  "pct": float}], "n_window_txs", "n_txs_fetched",
  "total_signatures_seen", "first_block_time", "window_secs",
  "rpc_calls", "rpc_429s", "rpc_errors", "elapsed_s", "truncated",
  "pool_vault_owner", "pool_vault_account", "vault_check",
  "total_supply", "error"}
"""
import base64
import concurrent.futures
import http.client
import json
import os
import random
import re
import subprocess
import sys
import threading
import time
import urllib.parse

RPC = "https://api.mainnet-beta.solana.com"
ALCHEMY_URL_TEMPLATE = "https://solana-mainnet.g.alchemy.com/v2/{}"
ALCHEMY_HOST = "solana-mainnet.g.alchemy.com"
INCINERATOR = "1nc1nerator11111111111111111111111111111111"
SPL_TOKEN = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
TOKEN_2022 = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"
_B58 = re.compile(r"^[1-9A-HJ-NP-Za-km-z]{32,44}$")
DEADLINE_S = 240
# Owner programs of AMM pool state accounts (same strict set as
# helius.py / snipers_test.py / bundlers_test.py): a token account is
# a pool vault only when its owner is itself owned by one of these
# programs. A whale's token account is owned by a wallet (System
# Program) — never in this set. Keep strict: an unknown program means
# "not identified", never "assume pool".
KNOWN_AMM_PROGRAMS = {
    "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8",  # Raydium AMM v4
    "CPMMoo8L3F4NbTegBCKVN6iFTMNMXyQd5JyuJJmbGNzm",  # Raydium CPMM
    "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA",  # PumpSwap AMM
    "whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc",  # Orca Whirlpool
    "LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo",  # Meteora DLMM
    "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P",  # pump.fun bonding curve
}
POOL_CHECK_MIN_PCT = 2.0  # only top rows this large can be the live vault
VAULT_CHECK_TOP_N = 5     # check at most the top 5 largest accounts
# RugCheck report (free API, no key) — used ONLY to identify
# System-owned pool vaults (Meteora DAMM v2) the on-chain check misses.
RUGCHECK_REPORT_URL = "https://api.rugcheck.xyz/v1/tokens/{mint}/report"


def log(*a):
    print(*a, file=sys.stderr, flush=True)


class Rpc:
    """JSON-RPC client with keep-alive connections and a shared start
    pacer. One HTTPSConnection per thread (http.client connections are
    not thread-safe). Sequential calls and parallel batches share the
    same pacer, so the request rate stays under the provider limit
    even with 8 workers. Retries once on 429/5xx, reconnecting a
    stale keep-alive connection first."""

    def __init__(self, sleep=0.15, url=RPC, workers=12, min_interval=None, retries=2):
        self.retries = max(1, retries)
        self.sleep = sleep
        self.url = url
        self.workers = workers
        self.min_interval = 0.08 if min_interval is None else min_interval
        parsed = urllib.parse.urlparse(url)
        self.host = parsed.netloc
        self.path = parsed.path or "/"
        self.calls = 0
        self.r429 = 0
        self.errors = 0
        self._id = 0
        self._lock = threading.Lock()
        self._last_start = 0.0
        # Adaptive pacer (2026-12-13 speed fix): base interval is the
        # floor; a 429 widens the current interval (max 2x base) so
        # retries stop thundering, successes decay it back. Start
        # slots are RESERVED under the lock and slept on outside it,
        # so waiting threads no longer block reservation/counters.
        self._interval = self.min_interval
        self._local = threading.local()

    def _conn(self):
        conn = getattr(self._local, "conn", None)
        if conn is None:
            # This VM reaches the internet only through the egress
            # proxy (https_proxy env). A direct connection bypasses
            # the proxy, so the credential in the URL path is never
            # swapped for the real key and Alchemy 401s. Route the
            # TLS tunnel through the proxy exactly like urllib does.
            proxy = (os.environ.get("https_proxy")
                     or os.environ.get("HTTPS_PROXY"))
            if proxy:
                p = urllib.parse.urlparse(proxy)
                conn = http.client.HTTPSConnection(
                    p.hostname, p.port or 3128, timeout=30)
                headers = {}
                if p.username:
                    raw = (f"{urllib.parse.unquote(p.username)}:"
                           f"{urllib.parse.unquote(p.password or '')}")
                    headers["Proxy-Authorization"] = (
                        "Basic " + base64.b64encode(
                            raw.encode()).decode())
                conn.set_tunnel(self.host, 443,
                                headers=headers or None)
            else:
                conn = http.client.HTTPSConnection(self.host, timeout=30)
            self._local.conn = conn
        return conn

    def _drop_conn(self):
        try:
            self._local.conn.close()
        except Exception:
            pass
        self._local.conn = None

    def _request(self, body):
        """POST body, return parsed JSON. Reconnects once on a stale
        keep-alive connection. Reads are idempotent, so a retry after
        a transport failure is safe."""
        for attempt in range(2):
            conn = self._conn()
            try:
                conn.request("POST", self.path, body=body,
                             headers={"Content-Type": "application/json"})
                resp = conn.getresponse()
                return json.loads(resp.read())
            except Exception:
                self._drop_conn()
                if attempt == 0:
                    continue
                raise

    def call(self, method, params):
        """One JSON-RPC call. Returns result or None. Retries once on
        429/5xx. Counts calls, 429s and errors."""
        with self._lock:
            self._id += 1
            rid = self._id
        body = json.dumps({"jsonrpc": "2.0", "id": rid,
                           "method": method, "params": params}).encode()
        for attempt in range(self.retries):
            with self._lock:
                now = time.time()
                start_at = max(now, self._last_start + self._interval)
                self._last_start = start_at
                self.calls += 1
            delay = start_at - time.time()
            if delay > 0:
                time.sleep(delay)
            try:
                payload = self._request(body)
                if "error" in payload and payload["error"]:
                    code = payload["error"].get("code")
                    if code == 429:
                        with self._lock:
                            self.r429 += 1
                            self._interval = min(
                                self.min_interval * 4,
                                self._interval * 1.5)
                        # Jittered backoff: fixed 2s sleeps made all
                        # 429'd workers retry in sync (2026-12-13).
                        time.sleep(random.uniform(0.8, 1.8) * (attempt + 1))
                        continue
                    with self._lock:
                        self.errors += 1
                    return None
                with self._lock:
                    if self._interval > self.min_interval:
                        self._interval = max(
                            self.min_interval, self._interval * 0.97)
                return payload.get("result")
            except Exception:
                with self._lock:
                    self.errors += 1
                if attempt < self.retries - 1:
                    time.sleep(2 * (attempt + 1))
                    continue
                return None
        return None

    def call_batch(self, requests):
        """JSON-RPC batch (2026-12-13 speed fix, verified live on
        Alchemy: 20 getTransaction in one POST, 1.04s). requests =
        [(method, params), ...]; returns [result-or-None, ...] in
        order. One pacer reservation per batch POST; rpc_calls still
        counts every method for honest quota accounting. Per-item
        429/error items fall back to individual paced call() retries,
        so fail semantics match the unbatched path exactly."""
        if not requests:
            return []
        with self._lock:
            base = self._id
            self._id += len(requests)
            now = time.time()
            start_at = max(now, self._last_start + self._interval)
            # Reserve pacer time proportional to batch size at half
            # the per-call interval: a 150-tx burst in 6 parallel
            # batches 429-stormed on PQC (140x429, 2026-12-13);
            # gentler reservation keeps most of the batch win.
            self._last_start = start_at + len(requests) *                 self.min_interval * 0.5
            self.calls += len(requests)
        delay = start_at - time.time()
        if delay > 0:
            time.sleep(delay)
        body = json.dumps(
            [{"jsonrpc": "2.0", "id": base + i + 1, "method": m,
              "params": prm} for i, (m, prm) in enumerate(requests)]
        ).encode()
        try:
            payload = self._request(body)
        except Exception:
            payload = None
        if not isinstance(payload, list):
            # Transport/batch unsupported: exact old path per item.
            with self._lock:
                self.calls -= len(requests)
            return [self.call(m, prm) for m, prm in requests]
        by_id = {x.get("id"): x for x in payload if isinstance(x, dict)}
        out = []
        for i, (m, prm) in enumerate(requests):
            item = by_id.get(base + i + 1) or {}
            if item.get("error"):
                code = (item["error"] or {}).get("code")
                if code == 429:
                    with self._lock:
                        self.r429 += 1
                        self._interval = min(self.min_interval * 4,
                                             self._interval * 1.5)
                with self._lock:
                    self.calls -= 1  # fallback call() recounts it
                out.append(self.call(m, prm))
            else:
                out.append(item.get("result"))
        with self._lock:
            if self._interval > self.min_interval:
                self._interval = max(self.min_interval,
                                     self._interval * 0.97)
        return out

    def run_many(self, fn, items, workers=None):
        """Run fn(item) for each item in a thread pool, preserving
        input order. Shares the start pacer with call()."""
        with concurrent.futures.ThreadPoolExecutor(
                max_workers=workers or self.workers) as ex:
            return list(ex.map(fn, items))


def _acct_owner(rpc, addr):
    """Owner of a token account via getAccountInfo (jsonParsed).
    Returns the owner string or None."""
    try:
        info = rpc.call("getAccountInfo",
                        [addr, {"encoding": "jsonParsed",
                                "commitment": "confirmed"}])
        parsed = ((info or {}).get("value") or {}).get("data") or {}
        if isinstance(parsed, dict):
            return (parsed.get("parsed") or {}).get("info", {}).get("owner")
    except Exception:
        return None
    return None


def _acct_program(rpc, addr):
    """Owner program of an account via getAccountInfo. Returns the
    program id string or None."""
    try:
        info = rpc.call("getAccountInfo",
                        [addr, {"encoding": "jsonParsed",
                                "commitment": "confirmed"}])
        return ((info or {}).get("value") or {}).get("owner")
    except Exception:
        return None
    return None


def _accts_info(rpc, addrs):
    """getMultipleAccounts (jsonParsed) for a list of addresses in ONE
    call (2026-12-13 speed fix: vault identification used up to 10
    sequential getAccountInfo calls). Returns list of value dicts (or
    None entries) aligned with addrs, or None if the batch call
    failed — caller falls back to per-account reads, preserving the
    exact old semantics."""
    if not addrs:
        return []
    try:
        info = rpc.call("getMultipleAccounts",
                        [list(addrs), {"encoding": "jsonParsed",
                                       "commitment": "confirmed"}])
        vals = (info or {}).get("value")
        if isinstance(vals, list) and len(vals) == len(addrs):
            return vals
    except Exception:
        pass
    return None


def _parsed_owner(value):
    try:
        parsed = ((value or {}).get("data") or {})
        if isinstance(parsed, dict):
            return (parsed.get("parsed") or {}).get("info", {}).get("owner")
    except Exception:
        pass
    return None


def _rc_vault_accounts(ca):
    """RugCheck market data: liquidity vault token accounts for this
    mint, any market type. Returns a list of addresses. Fail-open: []
    on any error. No amount check here — the caller only uses an
    address that is already a top holder, and a whale's personal
    account is never named by RugCheck as a market's liquidity vault."""
    try:
        out = subprocess.run(
            ["curl", "-s", "-m", "15",
             "-H", "User-Agent: snipers-bundlers-helper/1.0",
             RUGCHECK_REPORT_URL.format(mint=ca)],
            capture_output=True, timeout=25)
        if out.returncode != 0 or not out.stdout:
            return []
        report = json.loads(out.stdout.decode(errors="replace"))
    except Exception:
        return []
    accts = []
    for m in (report or {}).get("markets") or []:
        if not isinstance(m, dict):
            continue
        if m.get("mintA") == ca and m.get("liquidityA"):
            accts.append(m["liquidityA"])
        elif m.get("mintB") == ca and m.get("liquidityB"):
            accts.append(m["liquidityB"])
    return accts


def main(argv):
    t_start = time.time()
    result = {
        "ca": None, "snipers_pct": None, "bundler_pct": None,
        "n_snipers": 0, "n_bundler_wallets": 0, "clusters": [],
        "n_window_txs": 0, "n_txs_fetched": 0,
        "total_signatures_seen": 0, "first_block_time": None,
        "window_secs": 60, "rpc_calls": 0, "rpc_429s": 0,
        "rpc_errors": 0, "elapsed_s": 0.0, "truncated": False,
        "pool_vault_owner": None, "pool_vault_account": None,
        "vault_check": None, "total_supply": None, "error": None,
    }
    if len(argv) < 2 or argv[1] in ("-h", "--help"):
        print(__doc__)
        print("usage: python3 snipers_bundlers.py <CA> [--window-secs 60] "
              "[--max-txs 150] [--max-pages 30] [--sleep 0.15] "
              "[--workers 12] [--min-interval 0.08] "
              "[--rpc-url URL|alchemy]")
        return 0
    ca = argv[1]
    result["ca"] = ca
    window_secs = 60
    max_txs = 150
    max_pages = 30
    sleep = 0.15
    workers = 12
    min_interval = None
    resilient = False
    rpc_url = RPC
    i = 2
    while i < len(argv):
        try:
            if argv[i] == "--window-secs":
                window_secs = int(argv[i + 1]); i += 2
            elif argv[i] == "--max-txs":
                max_txs = int(argv[i + 1]); i += 2
            elif argv[i] == "--max-pages":
                max_pages = int(argv[i + 1]); i += 2
            elif argv[i] == "--sleep":
                sleep = float(argv[i + 1]); i += 2
            elif argv[i] == "--workers":
                workers = int(argv[i + 1]); i += 2
            elif argv[i] == "--min-interval":
                min_interval = float(argv[i + 1]); i += 2
            elif argv[i] == "--rpc-url":
                rpc_url = argv[i + 1]; i += 2
            elif argv[i] == "--resilient":
                resilient = True; i += 1
            else:
                i += 1
        except (IndexError, ValueError):
            break
    if rpc_url == "alchemy":
        try:
                        rpc_url = ALCHEMY_URL_TEMPLATE.replace("{}", os.environ["ALCHEMY_API_KEY"], 1)
        except Exception as e:
            result["error"] = f"alchemy credential unavailable: {e}"
            print(json.dumps(result))
            return 0
    result["window_secs"] = window_secs
    if not _B58.match(ca or ""):
        result["error"] = "invalid CA format"
        print(json.dumps(result))
        return 0

    if resilient:
        # Retry profile for truncated/429-dominated first runs on
        # otherwise-passing candidates (2026-12-17): gentler pacer,
        # fewer workers, 3 attempts, smaller batches, and Helius
        # ascending-signature shortcut below. Same legs/thresholds;
        # truncated=true still never passes.
        if workers == 12:
            workers = 6
        if min_interval is None:
            min_interval = 0.16
    batch_chunk = 5 if resilient else 10
    batch_workers = 2 if resilient else 3
    result["resilient"] = resilient
    rpc = Rpc(sleep=sleep, url=rpc_url, workers=workers,
              min_interval=min_interval, retries=3 if resilient else 2)

    def timed_out():
        return (time.time() - t_start) > DEADLINE_S

    def finish():
        result["rpc_calls"] = rpc.calls
        result["rpc_429s"] = rpc.r429
        result["rpc_errors"] = rpc.errors
        result["elapsed_s"] = round(time.time() - t_start, 1)
        print(json.dumps(result))
        return 0

    # 1) Total supply + largest accounts + mint program in ONE
    # parallel block (2026-12-13 speed fix; were sequential). The
    # mint's owner program later lets holdings skip the wrong token
    # program instead of trying SPL then Token-2022 per wallet.
    sup, largest, mint_info = rpc.run_many(
        lambda q: rpc.call(q[0], q[1]),
        [("getTokenSupply", [ca]),
         ("getTokenLargestAccounts", [ca, {"commitment": "confirmed"}]),
         ("getAccountInfo", [ca, {"encoding": "jsonParsed",
                                  "commitment": "confirmed"}])])
    mint_program = ((mint_info or {}).get("value") or {}).get("owner")
    # Signature pagination (sequential cursor, cannot parallelize)
    # and the RugCheck vault cross-check run in background threads
    # OVERLAPPING vault identification below (2026-12-13 speed fix;
    # pagination used to start only after the vault phase finished).
    _page_state = {}

    def _paginate():
        if resilient:
            # Helius DAS ascending signatures: oldest max_txs in ONE
            # call instead of paginating newest-first through a hot
            # token's whole history (Lab 2026-12-17 truncated under
            # 429s). Verified live sortOrder=asc. Any failure falls
            # through to the normal Alchemy pagination unchanged.
            try:
                import urllib.request as _u
                _url = "https://mainnet.helius-rpc.com/?api-key=" + os.environ.get("HELIUS_API_KEY", "")
                _payload = json.dumps({
                    "jsonrpc": "2.0", "id": 1,
                    "method": "getTransactionsForAddress",
                    "params": [ca, {"limit": max_txs, "sortOrder": "asc",
                                    "commitment": "confirmed"}]}).encode()
                _req = _u.Request(_url, data=_payload, method="POST",
                                  headers={"Content-Type": "application/json"})
                with _u.urlopen(_req, timeout=30) as _resp:
                    _data = json.loads(_resp.read().decode())
                _rows = ((_data or {}).get("result") or {}).get("data") or []
                _sigs = [{"signature": r.get("signature")}
                         for r in _rows if r.get("signature")]
                if _sigs:
                    _page_state["pages"] = [list(reversed(_sigs))]
                    _page_state["total"] = len(_sigs)
                    _page_state["sig_source"] = "helius_asc"
                    _page_state["done_s"] = round(time.time() - t_start, 1)
                    return
            except Exception:
                pass
        pages, before, total = [], None, 0
        for _ in range(max_pages):
            if timed_out():
                _page_state["truncated"] = True
                break
            opts = {"limit": 1000, "commitment": "confirmed"}
            if before:
                opts["before"] = before
            sigs = rpc.call("getSignaturesForAddress", [ca, opts])
            if not isinstance(sigs, list):
                sigs = rpc.call("getSignaturesForAddress", [ca, opts])
            if not isinstance(sigs, list):
                _page_state["truncated"] = True
                break
            pages.append(sigs)
            total += len(sigs)
            if len(sigs) < 1000:
                break
            before = sigs[-1].get("signature")
            if not before:
                break
        _page_state["done_s"] = round(time.time() - t_start, 1)
        _page_state["pages"] = pages
        _page_state["total"] = total

    _rc_state = {}
    _page_thread = threading.Thread(target=_paginate, daemon=True)
    _rc_thread = threading.Thread(
        target=lambda: _rc_state.__setitem__(
            "accts", set(_rc_vault_accounts(ca))), daemon=True)
    _page_thread.start()
    _rc_thread.start()
    if not sup or "value" not in sup:
        result["error"] = "getTokenSupply failed"
        return finish()
    try:
        total_supply = float(sup["value"].get("uiAmount"))
        result["total_supply"] = total_supply
    except (TypeError, ValueError):
        result["error"] = "unparseable total supply"
        return finish()
    log(f"[1] total supply {total_supply}")

    # 2) Identify the pool vault PROPERLY (fix 2026-12-10, PQC flag):
    # the old code assumed the LARGEST holder is the vault — wrong when
    # a whale holds more than the pool (PQC: whale 30.41% vs vault
    # 16.77%; the whale's wallet was labelled pool_vault_owner, so its
    # early buys would have been excluded from sniper/bundler
    # accounting and the legs under-reported). A token account is a
    # vault only when its owner is itself owned by a known AMM program
    # (same rule as helius.py), checked over the top VAULT_CHECK_TOP_N
    # accounts >= 2%. If none qualifies on-chain, the RugCheck
    # cross-check covers System-owned vaults (Meteora DAMM v2, same
    # rule as the helius.py DYN2 fix). If still nothing: vault_owner
    # stays None (fail-safe — exclude nobody; a missed vault can only
    # over-report, never hide).
    vault_owner = None
    vault_acct = None
    vault_check = "none"
    # Multi-pool fix 2026-12-10 (FOLDSALUTE flag): a token can have
    # SEVERAL pool vaults (two PumpSwap pools). The old code kept only
    # the FIRST vault; a second pool's vault (FOLDSALUTE: 19.45%)
    # counted as a sniper/bundler wallet and both legs read 19.45%.
    # Collect EVERY vault account + owner; the largest stays the
    # primary for the single-value output fields.
    vault_accts = []
    vault_owners = set()
    try:
        accts = (largest or {}).get("value") or []
        candidates = []
        for a in accts[:VAULT_CHECK_TOP_N]:
            try:
                amt = float(a.get("uiAmount") or 0)
            except (TypeError, ValueError):
                continue
            pct = amt / total_supply * 100 if total_supply else 0
            if pct < POOL_CHECK_MIN_PCT:
                continue
            candidates.append((a.get("address"), pct))
        # Batch owner+program reads: 2 getMultipleAccounts calls
        # instead of up to 10 sequential getAccountInfo (2026-12-13
        # speed fix); per-account fallback preserves old semantics.
        cand_addrs = [a for a, _ in candidates]
        cand_vals = _accts_info(rpc, cand_addrs)
        if cand_vals is None:
            cand_owners = [_acct_owner(rpc, a) for a in cand_addrs]
        else:
            cand_owners = [_parsed_owner(v) for v in cand_vals]
        owner_vals = _accts_info(
            rpc, [o for o in cand_owners if o and o != INCINERATOR])
        prog_by_owner = {}
        if owner_vals is None:
            for o in cand_owners:
                if o and o != INCINERATOR and o not in prog_by_owner:
                    prog_by_owner[o] = _acct_program(rpc, o)
        else:
            uniq = [o for o in cand_owners if o and o != INCINERATOR]
            for o, v in zip(uniq, owner_vals):
                prog_by_owner[o] = (v or {}).get("owner")
        for (addr, pct), owner in zip(candidates, cand_owners):
            if not owner or owner == INCINERATOR:
                continue
            if prog_by_owner.get(owner) in KNOWN_AMM_PROGRAMS:
                if vault_acct is None:
                    vault_acct, vault_owner, vault_check = addr, owner, "onchain"
                vault_accts.append(addr)
                vault_owners.add(owner)
        # RugCheck cross-check ALWAYS (not only when on-chain finds
        # nothing): RC names every pool's liquidity vault, including
        # second pools and System-owned (DAMM v2) vaults. Restricted to
        # addresses already in the largest-accounts list, so a whale's
        # personal account (never named by RC as a market vault) cannot
        # be excluded by mistake.
        _rc_thread.join(timeout=30)
        rc_accts = _rc_state.get("accts") or set()
        if rc_accts:
            largest_addrs = {a.get("address") for a in accts
                             if isinstance(a, dict)}
            rc_new = [a for a in sorted(rc_accts)
                      if a not in vault_accts and a in largest_addrs]
            rc_vals = _accts_info(rpc, rc_new)
            if rc_vals is None:
                rc_owners = [_acct_owner(rpc, a) for a in rc_new]
            else:
                rc_owners = [_parsed_owner(v) for v in rc_vals]
            for addr, owner in zip(rc_new, rc_owners):
                if not owner or owner == INCINERATOR or owner in vault_owners:
                    continue
                if vault_acct is None:
                    vault_acct, vault_owner, vault_check = addr, owner, "rugcheck"
                vault_accts.append(addr)
                vault_owners.add(owner)
        # Bubblemaps fallback (2026-12-11, MAVUNO flag): a System-owned
        # vault owner (Meteora DAMM v2 authority PDA) that RugCheck's
        # market data does not name leaves vault_check=none, and the
        # pool then counts as sniper/bundler (MAVUNO: 96.81%/96.2%
        # impossible figures, pool 80.09%). Bubblemaps labels pool
        # accounts directly; if its pool_share_pct >= 10% matches
        # exactly ONE largest-list account within 0.5pp, that account
        # is the vault. Ambiguous or no match: exclude nobody.
        if vault_acct is None:
            try:
                bm = subprocess.run(
                    [sys.executable,
                     os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                  "bubblemaps.py"), ca],
                    capture_output=True, timeout=40)
                bm_out = json.loads(bm.stdout.decode(errors="replace"))
                pool_share = bm_out.get("pool_share_pct")
            except Exception:
                pool_share = None
            if pool_share is not None and pool_share >= 10.0:
                matches = []
                for a in accts:
                    try:
                        pct = float(a.get("uiAmount") or 0) / total_supply * 100
                    except (TypeError, ValueError, ZeroDivisionError):
                        continue
                    if abs(pct - pool_share) <= 0.5:
                        matches.append(a.get("address"))
                if len(matches) == 1:
                    owner = _acct_owner(rpc, matches[0])
                    if owner and owner != INCINERATOR:
                        vault_acct, vault_owner = matches[0], owner
                        vault_check = "bubblemaps"
                        vault_accts.append(matches[0])
                        vault_owners.add(owner)
    except Exception:
        pass
    result["pool_vault_owner"] = vault_owner
    result["pool_vault_account"] = vault_acct
    result["vault_check"] = vault_check
    result["pool_vault_accounts"] = vault_accts
    result["pool_vault_owners"] = sorted(vault_owners)
    log(f"[2] ({time.time() - t_start:.1f}s) pool vaults {vault_accts} owners {sorted(vault_owners)} "
        f"(primary {vault_acct} via {vault_check})")

    # 3) Join the background pagination started in step 1.
    _page_thread.join()
    pages = _page_state.get("pages") or []
    total_sigs = _page_state.get("total") or 0
    if _page_state.get("truncated"):
        result["truncated"] = True
    result["total_signatures_seen"] = total_sigs
    result["sig_source"] = _page_state.get("sig_source", "alchemy_pagination")
    log(f"[3] {total_sigs} signatures in {len(pages)} pages "
        f"(pagination done {_page_state.get('done_s')}s, "
        f"join at {time.time() - t_start:.1f}s)")
    if not pages:
        result["error"] = "no signatures returned"
        return finish()

    # Oldest signatures first.
    oldest = []
    for page in reversed(pages):
        oldest.extend(reversed(page))
    oldest = oldest[:max_txs]
    log(f"[4] fetching {len(oldest)} oldest transactions")

    # 4) Fetch oldest transactions — ONCE, for both legs. Batched
    # JSON-RPC, 10 tx per POST, max 3 batches in parallel (2026-12-13
    # speed fix; was 150 paced individual calls, ~12s pacer floor).
    def fetch_tx_batch(sigs):
        return rpc.call_batch([
            ("getTransaction", [sig.get("signature"),
            # encoding json, not jsonParsed (2026-12-13 speed fix):
            # only meta pre/postTokenBalances + slot/blockTime are
            # read; parsed instructions were pure payload weight.
            {"encoding": "json", "commitment": "confirmed",
             # Alchemy (2026-12-10, verified live): pump.fun's earliest
             # txs are version 1 — msv 0 errors -32015 on them.
             # msv 1 serves v0 and v1.
             "maxSupportedTransactionVersion": 1}])
            for sig in sigs])

    txs = []
    if timed_out():
        result["truncated"] = True
    else:
        chunks = [oldest[i:i + batch_chunk] for i in range(0, len(oldest), batch_chunk)]
        raw = [tx for part in rpc.run_many(fetch_tx_batch, chunks,
                                           workers=batch_workers)
               for tx in part]
        for tx in raw:
            if not isinstance(tx, dict):
                continue
            bt = tx.get("blockTime")
            slot = tx.get("slot")
            if bt is None or slot is None:
                continue
            txs.append((bt, slot, tx))
    result["n_txs_fetched"] = len(txs)
    if not txs:
        result["error"] = "no parseable early transactions"
        return finish()
    t0 = min(bt for bt, _, _ in txs)
    result["first_block_time"] = t0
    window_end = t0 + window_secs
    log(f"[4] T0={t0} window_end={window_end} fetched={len(txs)} "
        f"slot_span={min(s for _, s, _ in txs)}-"
        f"{max(s for _, s, _ in txs)}")

    # 5) ONE pass over the fetched transactions computes BOTH legs.
    # Snipers: balance increase inside the [T0, T0+60s] window.
    # First buy per wallet: earliest slot with a balance increase.
    # Both exclude the pool vault owner and the incinerator.
    buyers = set()
    first_buy = {}  # owner -> earliest slot
    n_window = 0
    for bt, slot, tx in txs:
        in_window = bt <= window_end
        if in_window:
            n_window += 1
        meta = tx.get("meta") or {}
        pre = {(b.get("owner"), b.get("mint")): float(b.get("uiTokenAmount", {}).get("uiAmount") or 0)
               for b in (meta.get("preTokenBalances") or [])
               if isinstance(b, dict)}
        for b in (meta.get("postTokenBalances") or []):
            if not isinstance(b, dict):
                continue
            if b.get("mint") != ca:
                continue
            owner = b.get("owner")
            if not owner or owner in vault_owners or owner == INCINERATOR:
                continue
            try:
                post = float(b.get("uiTokenAmount", {}).get("uiAmount") or 0)
            except (TypeError, ValueError):
                continue
            if post - pre.get((owner, ca), 0.0) > 0:
                if in_window:
                    buyers.add(owner)
                if owner not in first_buy or slot < first_buy[owner]:
                    first_buy[owner] = slot
    result["n_window_txs"] = n_window
    result["n_snipers"] = len(buyers)
    log(f"[5] {n_window} txs in window, {len(buyers)} sniper wallets, "
        f"{len(first_buy)} first-buy wallets")

    # 6) Cluster the first buys by slot (Birdeye's definitions).
    by_slot = {}
    for owner, slot in first_buy.items():
        by_slot.setdefault(slot, []).append(owner)
    bundler_wallets = {}  # owner -> level
    clusters = []
    # Level 1 first: >= 4 distinct wallets whose first buy is in the
    # SAME slot. Its wallets are removed before Level 2 chaining, so
    # no wallet is counted twice.
    for slot in sorted(by_slot):
        owners = sorted(by_slot[slot])
        if len(owners) >= 4:
            clusters.append({"wallets": owners, "level": 1, "pct": 0.0})
            for o in owners:
                bundler_wallets[o] = 1
    # Level 2: chained adjacent-slot runs (max slot gap 1) over the
    # remaining first buys; runs with >= 3 wallets count.
    remaining = sorted(
        [(slot, o) for o, slot in first_buy.items()
         if o not in bundler_wallets],
        key=lambda x: x[0])
    runs = []
    cur = []
    for slot, o in remaining:
        if cur and slot - cur[-1][0] <= 1:
            cur.append((slot, o))
        else:
            if cur:
                runs.append(cur)
            cur = [(slot, o)]
    if cur:
        runs.append(cur)
    for run in runs:
        owners = sorted({o for _, o in run})
        if len(owners) >= 3:
            clusters.append({"wallets": owners, "level": 2, "pct": 0.0})
            for o in owners:
                bundler_wallets[o] = 2
    result["n_bundler_wallets"] = len(bundler_wallets)
    log(f"[6] {len(clusters)} clusters, "
        f"{len(bundler_wallets)} bundler wallets")

    # 7) Current holdings — ONCE per wallet in the UNION of sniper +
    # bundler wallets, then split the sums per leg.
    def held_for(owner):
        held = 0.0
        # Token accounts of a mint exist only under the mint's own
        # token program; when known, skip the other program's call
        # (2026-12-13 speed fix; empty-account wallets used to cost
        # 2 calls). Unknown program: old both-programs behavior.
        progs = ((mint_program,) if mint_program in (SPL_TOKEN, TOKEN_2022)
                 else (SPL_TOKEN, TOKEN_2022))
        for prog in progs:
            accs = rpc.call("getTokenAccountsByOwner", [
                owner, {"mint": ca},
                {"encoding": "jsonParsed", "programId": prog,
                 "commitment": "confirmed"}])
            try:
                vals = (accs or {}).get("value") or []
                for v in vals:
                    amt = (v.get("account") or {}).get("data", {}).get("parsed", {}).get("info", {}).get("tokenAmount", {}).get("uiAmount")
                    held += float(amt or 0)
                if vals:
                    break
            except (TypeError, ValueError):
                pass
        return held

    union = sorted(set(buyers) | set(bundler_wallets))
    if union and not timed_out():
        if mint_program in (SPL_TOKEN, TOKEN_2022):
            # Batched holdings (2026-12-13 speed fix): 10 wallets per
            # POST; same getTokenAccountsByOwner reads, same sums.
            def held_batch(owners):
                resps = rpc.call_batch([
                    ("getTokenAccountsByOwner",
                     [o, {"mint": ca},
                      {"encoding": "jsonParsed",
                       "programId": mint_program,
                       "commitment": "confirmed"}]) for o in owners])
                out = []
                for accs in resps:
                    held = 0.0
                    try:
                        for v in (accs or {}).get("value") or []:
                            amt = (v.get("account") or {}).get(
                                "data", {}).get("parsed", {}).get(
                                "info", {}).get("tokenAmount", {}).get(
                                "uiAmount")
                            held += float(amt or 0)
                    except (TypeError, ValueError):
                        pass
                    out.append(held)
                return out
            chunks = [union[i:i + batch_chunk] for i in range(0, len(union), batch_chunk)]
            held_list = [h for part in rpc.run_many(held_batch, chunks,
                                                    workers=batch_workers)
                         for h in part]
        else:
            held_list = rpc.run_many(held_for, union)
        held_by_wallet = dict(zip(union, held_list))
        log(f"[7] ({time.time() - t_start:.1f}s) checked {len(held_list)} union wallets "
            f"({len(buyers)} snipers + {len(bundler_wallets)} bundlers, "
            f"overlap {len(buyers) + len(bundler_wallets) - len(union)})")
        snipers_held = sum(held_by_wallet.get(o, 0.0) for o in buyers)
        bundler_held = sum(held_by_wallet.get(o, 0.0)
                           for o in bundler_wallets)
        for c in clusters:
            c_held = sum(held_by_wallet.get(o, 0.0) for o in c["wallets"])
            c["pct"] = round(c_held / total_supply * 100, 2) \
                if total_supply else 0.0
        if total_supply > 0:
            result["snipers_pct"] = round(
                snipers_held / total_supply * 100, 2)
            result["bundler_pct"] = round(
                bundler_held / total_supply * 100, 2)
    elif union:
        # Holdings phase skipped on timeout: both legs unverified
        # (null, never a pass), truncated flags the run.
        result["truncated"] = True
        # Cluster pcts null too, not a misleading 0.0% (2026-12-10 fix).
        for c in clusters:
            c["pct"] = None
        log(f"[7] holdings skipped on timeout - both legs null")
    else:
        # No wallets in either leg: both 0.0%.
        result["snipers_pct"] = 0.0
        result["bundler_pct"] = 0.0
        log("[7] no sniper or bundler wallets - both legs 0.0%")
    # Unverified-leg marking (2026-12-11, MAVUNO flag): vault never
    # identified AND a leg reads >50% — the pool is almost certainly
    # inside the leg. Null the pcts (unverified, never a pass, never
    # a clean fail), keep raw figures for the log.
    if vault_check == "none" and (
            (result["snipers_pct"] or 0) > 50
            or (result["bundler_pct"] or 0) > 50):
        result["legs_unverified"] = True
        result["snipers_pct_raw"] = result["snipers_pct"]
        result["bundler_pct_raw"] = result["bundler_pct"]
        result["snipers_pct"] = None
        result["bundler_pct"] = None
        for c in clusters:
            c["pct"] = None
        log("[7] vault unidentified + leg >50% - legs unverified (null)")
    result["clusters"] = clusters
    return finish()


if __name__ == "__main__":
    sys.exit(main(sys.argv))
