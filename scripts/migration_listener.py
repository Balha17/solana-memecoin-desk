#!/usr/bin/env python3
"""Pump.fun graduation/migration listener for the paper-trading desk
(built 2026-12-20, user-approved "aaml eli trah sala7": ONE new skill
at a time, migration listener first, measured alone; our own code,
no third-party bot code copied, free stack only).

Why: candidate discovery is polling-based (gmgn-watch 60s,
anaxer-watch 20min, defined-watch 30min). Tokens roll over during
the ~1min full verification; a wake seconds after graduation gives
the full check a fresher tape and catches graduations the
DexScreener/Gecko/Jupiter feeds may surface late or never.

What it does: logsSubscribe (public Solana WSS, same endpoint and
proxy route as rug_watch_daemon.py, no key, no secrets) with
mentions=[pump.fun program]. That stream is heavy (~300 msgs/s
measured 2026-12-20), so the hot path is a substring scan of the
raw frame; only frames containing a migrate/complete instruction
marker are JSON-parsed. On a hit it extracts the mint (Anchor event
decode, getTransaction fallback), dedupes, checks suppression +
open positions, and queues the CA in pending.json for the 5s
migration-watch hook script, which applies the SAME cheap filter +
RugCheck pre-screen as the other pollers and wakes the agent into
the SAME full gate prompt (devMints<=20 hard gate included).
This daemon NEVER enters, NEVER books, NEVER changes a gate.

Fail-open: WSS drop -> reconnect with backoff (1s doubling to 30s,
same as rug-watch daemon). All polling hooks keep running
unchanged; if this daemon dies, discovery is exactly as before.
Supervision: own systemd unit (migration-watch.service, canonical
copy ~/hooks/systemd/) rather than folding into rug_watch_daemon:
that daemon is exit-safety infrastructure that idles with no
positions and must not share fate/CPU with a 300msg/s stream.
The 5s hook script does stale-heartbeat recovery (install unit
copy + systemctl start), mirroring position_watch.py.

State (~/hooks/state/migration-watch/):
  pending.json       {ca: {signature, kind, detected_ts, slot}}
                     queued graduations awaiting the hook script;
                     hook script removes resolved entries.
  measurements.jsonl one JSON line per event (detected / queued /
                     suppressed_skip / position_skip / duplicate)
                     with ts + ca + signature; the hook script
                     appends cheap-filter outcomes + wakes. Nightly
                     audit: count detected vs queued vs woken vs
                     entered (join ca to trade-ledger.jsonl), and
                     secs_since_graduation at wake.
  status.json        heartbeat {ts, pid, connected, msgs, hits,
                     queued} every ~10s.
"""
import base64
import hashlib
import json
import os
import re
import sys
import time
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from rug_watch_daemon import WSClient, WS_HOST, PROXY_HOST, PROXY_PORT  # noqa: E402
import suppression  # noqa: E402

HOME = os.environ.get("MIGRATION_WATCH_HOME", os.path.expanduser("~"))
STATE_DIR = os.path.join(HOME, "hooks", "state", "migration-watch")
PENDING_FILE = os.path.join(STATE_DIR, "pending.json")
MEASURE_FILE = os.path.join(STATE_DIR, "measurements.jsonl")
STATUS_FILE = os.path.join(STATE_DIR, "status.json")
POSITIONS_FILE = os.path.join(
    HOME, "hooks", "state", "position-watch", "positions.json")
PUMP_PROGRAM = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
WSOL = "So11111111111111111111111111111111111111112"
HEARTBEAT_SECS = 10.0
DEDUPE_SECS = 3600
PENDING_MAX_AGE = 900  # hook script resolves; prune stale queue rows

# Markers that mean graduation. MigrateBondingCurveCreator is a
# creator-fee bookkeeping ix on ordinary creates/swaps and must NOT
# match. Complete = bonding curve filled (migration crank usually
# follows within seconds); queueing on Complete is the earliest wake.
# Complete is an Anchor event emitted inside the filling Buy, not an
# instruction, so also match the base64 prefix of the event
# discriminators (sha256("event:<Name>")[:8]; first 10 b64 chars are
# byte-stable — scheme verified live 2026-12-20: TradeEvent payloads
# in the stream start vdt/007mYe4).
MARKERS = ("Instruction: Migrate", "X3JhnNQumA", "2K/nXy1ibB")
IX_RE = re.compile(r"Instruction: (Migrate\w*)")
EXCLUDE_IX = {"MigrateBondingCurveCreator"}

_B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def b58encode(raw):
    n = int.from_bytes(raw, "big")
    out = ""
    while n:
        n, r = divmod(n, 58)
        out = _B58[r] + out
    pad = len(raw) - len(raw.lstrip(b"\0"))
    return "1" * pad + out


def event_discriminator(name):
    return hashlib.sha256(f"event:{name}".encode()).digest()[:8]


# Anchor event layouts (pump.fun program): discriminator(8) then
# pubkeys in declaration order. CompleteEvent and MigrateEvent both
# lead with (user, mint, bondingCurve, timestamp) in the layouts we
# verify against live txs; mint is bytes [40:72]. If a layout ever
# shifts, the getTransaction fallback below arbitrates.
EVENT_NAMES = ("CompleteEvent", "MigrateEvent")
EVENT_DISCS = {event_discriminator(n): n for n in EVENT_NAMES}


def mint_from_event_data(b64):
    try:
        raw = base64.b64decode(b64)
    except Exception:
        return None, None
    if len(raw) < 72:
        return None, None
    name = EVENT_DISCS.get(raw[:8])
    if not name:
        return None, None
    return name, b58encode(raw[40:72])


def parse_logs(logs):
    """Return (kind, mint_or_None) for a graduation log set, else
    (None, None). kind is 'migrate' or 'complete'."""
    kind = None
    for line in logs or []:
        m = IX_RE.search(line)
        if m and m.group(1) not in EXCLUDE_IX:
            kind = "migrate"
            break
    mint = None
    for line in logs or []:
        if line.startswith("Program data: "):
            name, cand = mint_from_event_data(line[14:].strip())
            if cand:
                mint = cand
                kind = "complete" if name == "CompleteEvent" \
                    else "migrate"
                break
    if kind is None:
        return None, None
    return kind, mint


def rpc(method, params, timeout=15):
    proxy = f"http://{PROXY_HOST}:{PROXY_PORT}"
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({"https": proxy, "http": proxy}))
    req = urllib.request.Request(
        "https://api.mainnet-beta.solana.com",
        data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": method,
                         "params": params}).encode(),
        headers={"Content-Type": "application/json"})
    with opener.open(req, timeout=timeout) as r:
        return json.load(r).get("result")


def mint_from_tx(signature):
    """Fallback mint extraction: the non-WSOL mint in post token
    balances with the largest balance (the migrated pool reserve),
    else a unique account key ending in 'pump'."""
    tx = rpc("getTransaction", [signature, {
        "maxSupportedTransactionVersion": 0, "encoding": "jsonParsed"}])
    if not tx:
        return None
    meta = tx.get("meta") or {}
    best = None
    for b in meta.get("postTokenBalances") or []:
        mint = b.get("mint")
        if not mint or mint == WSOL:
            continue
        amt = float((b.get("uiTokenAmount") or {}).get("uiAmount") or 0)
        if best is None or amt > best[0]:
            best = (amt, mint)
    if best:
        return best[1]
    keys = [k.get("pubkey") for k in
            (tx.get("transaction") or {}).get("message", {})
            .get("accountKeys") or []]
    pumps = [k for k in keys if k and k.endswith("pump")]
    return pumps[0] if len(pumps) == 1 else None


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def atomic_write(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(data, f)
    os.replace(tmp, path)


def load_json(path, default):
    try:
        with open(path) as f:
            d = json.load(f)
            return d if isinstance(d, type(default)) else default
    except Exception:
        return default


def measure(event, ca, **kw):
    rec = {"ts": time.time(), "event": event, "ca": ca, **kw}
    try:
        os.makedirs(STATE_DIR, exist_ok=True)
        with open(MEASURE_FILE, "a") as f:
            f.write(json.dumps(rec) + "\n")
    except Exception as e:
        log("measure write failed:", e)
    return rec


def open_position_cas():
    return {p.get("ca") for p in load_json(POSITIONS_FILE, [])
            if isinstance(p, dict) and p.get("ca")}


class Listener:
    def __init__(self):
        self.ws = None
        self.backoff = 1.0
        self.reconnect_at = 0.0
        self.last_heartbeat = 0.0
        self.last_ping = 0.0
        self.msgs = 0
        self.hits = 0
        self.queued = 0
        self.seen = {}  # ca -> ts (dedupe)

    def write_status(self):
        atomic_write(STATUS_FILE, {
            "ts": time.time(), "pid": os.getpid(),
            "connected": self.ws is not None,
            "msgs": self.msgs, "hits": self.hits,
            "queued": self.queued})
        self.last_heartbeat = time.time()

    def queue(self, ca, kind, signature, slot):
        now = time.time()
        if now - self.seen.get(ca, 0) < DEDUPE_SECS:
            measure("duplicate", ca, kind=kind, signature=signature)
            return
        self.seen[ca] = now
        if ca in open_position_cas():
            measure("position_skip", ca, kind=kind,
                    signature=signature)
            return
        if suppression.is_suppressed(ca):
            measure("suppressed_skip", ca, kind=kind,
                    signature=signature)
            return
        pending = load_json(PENDING_FILE, {})
        pending = {c: v for c, v in pending.items()
                   if now - (v.get("detected_ts") or 0)
                   < PENDING_MAX_AGE}
        pending[ca] = {"signature": signature, "kind": kind,
                       "detected_ts": now, "slot": slot}
        atomic_write(PENDING_FILE, pending)
        self.queued += 1
        measure("queued", ca, kind=kind, signature=signature,
                slot=slot)
        log("QUEUED", kind, ca)

    def handle_raw(self, raw):
        self.msgs += 1
        if not any(mk in raw for mk in MARKERS):
            return
        try:
            msg = json.loads(raw)
        except Exception:
            return
        if msg.get("method") != "logsNotification":
            return
        result = (msg.get("params") or {}).get("result") or {}
        value = result.get("value") or {}
        if value.get("err"):
            return
        kind, mint = parse_logs(value.get("logs"))
        if kind is None:
            return
        self.hits += 1
        signature = value.get("signature")
        slot = (result.get("context") or {}).get("slot")
        measure("detected", mint, kind=kind, signature=signature,
                slot=slot)
        if mint is None and signature:
            try:
                mint = mint_from_tx(signature)
            except Exception as e:
                log("mint fallback failed", signature, e)
        if mint:
            self.queue(mint, kind, signature, slot)
        else:
            measure("mint_unresolved", None, kind=kind,
                    signature=signature)

    def ensure_ws(self):
        if self.ws is not None:
            return True
        if time.time() < self.reconnect_at:
            return False
        try:
            self.ws = WSClient(WS_HOST, PROXY_HOST, PROXY_PORT)
            self.ws.send_text(json.dumps({
                "jsonrpc": "2.0", "id": 1, "method": "logsSubscribe",
                "params": [{"mentions": [PUMP_PROGRAM]},
                           {"commitment": "confirmed"}]}))
            self.backoff = 1.0
            self.last_ping = time.time()
            log("websocket connected, logsSubscribe pump.fun")
            return True
        except Exception as e:
            log("websocket connect failed:", e)
            self.ws = None
            self.reconnect_at = time.time() + self.backoff
            self.backoff = min(self.backoff * 2, 30.0)
            return False

    def drop_ws(self, why):
        log("websocket dropped:", why)
        if self.ws:
            self.ws.close()
        self.ws = None
        self.reconnect_at = time.time() + self.backoff
        self.backoff = min(self.backoff * 2, 30.0)

    def run(self, max_secs=None):
        log("migration listener starting, pid", os.getpid())
        t0 = time.time()
        while True:
            if max_secs and time.time() - t0 >= max_secs:
                log(f"dry-run done msgs={self.msgs} hits={self.hits} "
                    f"queued={self.queued}")
                return
            if time.time() - self.last_heartbeat >= HEARTBEAT_SECS:
                try:
                    self.write_status()
                except Exception as e:
                    log("status write failed:", e)
            if not self.ensure_ws():
                time.sleep(0.5)
                continue
            if time.time() - self.last_ping >= 30:
                try:
                    self.ws._send_frame(0x89, b"")
                    self.last_ping = time.time()
                except Exception as e:
                    self.drop_ws(str(e))
                    continue
            try:
                raw = self.ws.recv_msg()
            except Exception as e:
                self.drop_ws(str(e))
                continue
            if raw:
                try:
                    self.handle_raw(raw)
                except Exception as e:
                    log("handle error:", e)


if __name__ == "__main__":
    if "--dry-run" in sys.argv:
        secs = 180.0
        for a in sys.argv:
            if a.startswith("--secs="):
                secs = float(a.split("=", 1)[1])
        Listener().run(max_secs=secs)
    elif "--self-test" in sys.argv:
        # Synthetic CompleteEvent payload: discriminator + user +
        # mint + bondingCurve + timestamp.
        user = bytes(range(32))
        mint_raw = bytes(range(32, 64))
        curve = bytes(range(64, 96))
        payload = base64.b64encode(
            event_discriminator("CompleteEvent") + user + mint_raw
            + curve + (1797800000).to_bytes(8, "little")).decode()
        logs = ["Program log: Instruction: Buy",
                "Program data: " + payload]
        kind, mint = parse_logs(logs)
        assert kind == "complete", kind
        assert mint == b58encode(mint_raw), mint
        kind2, _ = parse_logs(
            ["Program log: Instruction: MigrateBondingCurveCreator"])
        assert kind2 is None, kind2
        kind3, _ = parse_logs(["Program log: Instruction: Migrate"])
        assert kind3 == "migrate", kind3
        print("self-test OK", mint)
    else:
        Listener().run()
