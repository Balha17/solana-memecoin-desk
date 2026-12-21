#!/usr/bin/env python3
"""WebSocket rug-watch daemon v2 for the paper-trading desk
(built 2026-12-12, user-approved "ebni"). Free, stdlib only, no secrets.

Why: the 5s position-watch hook polls DexScreener (hook floor 5s +
DexScreener lag). A liquidity pull is visible on-chain in <1s. This
daemon subscribes (Solana accountSubscribe) to the SOL-side pool vault
of each open paper position and records a trigger the moment the SOL
reserve collapses. It NEVER books exits and NEVER edits positions.json
— it writes trigger records to ws-triggers.json, which the 5s
position_watch.py surfaces as a wake; the wake worker live-verifies
and books per the unchanged exit rules.

Endpoint: public wss://api.mainnet-beta.solana.com (free, no key).
Alchemy websocket would need the credential credential, which must not
live in a systemd unit / daemon env; with max 2 positions and 1 vault
account each, the public endpoint's limits are ample, and the 5s
DexScreener poll remains the fail-open backstop if the socket dies.
Egress goes through the VM proxy (hatch-egress-proxy:3128, CONNECT
without auth — verified 2026-12-12; direct TLS is intercepted).
accountSubscribe (not logsSubscribe): we need the reserve FIGURE
before/after, which account notifications carry (jsonParsed
tokenAmount); logs would need a follow-up RPC read per event.

Vault identification: RugCheck report markets[] — pick the market
with the largest SOL-side (WSOL mint) liquidity account amount; that
account is the SOL vault. Cached per CA; retried every 30s on failure
(fail open: no subscription, polling still covers).

Triggers (mirror rug-watch v1 quote rules, on-chain figures):
  ws_quote_removed  SOL reserve <= 50% of first-seen reserve
  ws_quote_dump     single-update SOL reserve drop > 25%
Dedupe (2026-12-16 POICHONK repair): ws_quote_removed fires ONCE per
crossing and re-arms only if the reserve recovers above 60% of entry;
ws_quote_dump has a 60s per-CA cooldown. Before this, every vault
update below 50% re-fired (8 triggers in ~25s on POICHONK).
Incident note: on POICHONK the daemon vault was CORRECT (main
pumpswap SOL vault, RugCheck-verified) and fired ~1 min before
DexScreener caught up; the "whipsaw" clear was based on a stale
DexScreener read. Do NOT add a plausibility guard that suppresses a
collapsed reserve because a price feed still looks healthy — that
shape IS a genuine rug with a lagging feed. The wake worker must
verify ws_* triggers on-chain before clearing them (position-watch
prompt, same repair).
A normal trade cannot move the reserve 25% in one update unless it is
a huge sell / liquidity pull — exactly the wake-worthy event; the
worker live-verifies before booking, so a whipsaw costs one wake.

State files (~/hooks/state/position-watch/):
  positions.json    read-only here (entry worker owns it)
  ws-triggers.json  {"triggers":[{ca,symbol,trigger,detected_ts_ms,
                     reserve_before,reserve_after,entry_reserve,vault}]}
                    appended atomically, pruned to last 50 / 1h
  ws-status.json    heartbeat {ts, positions, subscriptions, connected}
                    rewritten every ~10s; stale status = dead daemon,
                    position_watch then fails open + tries recovery.

Cost: no positions => no websocket, no RPC, just a 2s file poll.
With positions: 1 WSS connection, <=2 subscriptions, notifications
only on vault changes. No CU/bandwidth billing on the public endpoint.
"""
import base64
import json
import os
import socket
import ssl
import struct
import sys
import time
import urllib.parse
import urllib.request

# systemd services do not inherit HOME (verified 2026-12-12: daemon
# wrote to /root/hooks). Pin home explicitly; env override for tests.
HOME = os.environ.get("RUG_WATCH_HOME", os.path.expanduser("~"))
STATE_DIR = os.path.join(HOME, "hooks", "state", "position-watch")
POSITIONS_FILE = os.path.join(STATE_DIR, "positions.json")
TRIGGERS_FILE = os.path.join(STATE_DIR, "ws-triggers.json")
STATUS_FILE = os.path.join(STATE_DIR, "ws-status.json")
WS_HOST = "api.mainnet-beta.solana.com"
PROXY_HOST = os.environ.get("RUG_WATCH_PROXY_HOST", "hatch-egress-proxy")
PROXY_PORT = int(os.environ.get("RUG_WATCH_PROXY_PORT", "3128"))
WSOL = "So11111111111111111111111111111111111111112"
POLL_SECS = 2.0
HEARTBEAT_SECS = 10.0
VAULT_RETRY_SECS = 30.0
MAX_POSITIONS = 2


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def atomic_write(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(data, f)
    os.replace(tmp, path)


def load_positions():
    try:
        with open(POSITIONS_FILE) as f:
            data = json.load(f)
        return data if isinstance(data, list) else []
    except Exception:
        return []


def fetch_json(url, timeout=10):
    proxy = f"http://{PROXY_HOST}:{PROXY_PORT}"
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({"https": proxy, "http": proxy}))
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with opener.open(req, timeout=timeout) as r:
        return json.load(r)


def identify_sol_vault(ca):
    """Largest SOL-side vault account from RugCheck markets, or None."""
    rep = fetch_json(f"https://api.rugcheck.xyz/v1/tokens/{ca}/report")
    best = None  # (amount, vault_account, market_pubkey)
    for m in rep.get("markets") or []:
        for side in ("A", "B"):
            if m.get(f"mint{side}") != WSOL:
                continue
            acct = m.get(f"liquidity{side}")
            amt = ((m.get(f"liquidity{side}Account") or {})
                   .get("amount") or 0)
            if acct and (best is None or amt > best[0]):
                best = (amt, acct, m.get("pubkey"))
    if best is None:
        return None
    return {"vault": best[1], "market": best[2],
            "reserve_raw": best[0]}


# --- minimal RFC6455 client (stdlib only) ---
class WSClient:
    def __init__(self, host, proxy_host, proxy_port):
        self.host = host
        s = socket.create_connection((proxy_host, proxy_port), timeout=10)
        s.sendall(f"CONNECT {host}:443 HTTP/1.1\r\n"
                  f"Host: {host}:443\r\n\r\n".encode())
        resp = b""
        while b"\r\n\r\n" not in resp:
            chunk = s.recv(4096)
            if not chunk:
                raise ConnectionError("proxy CONNECT closed")
            resp += chunk
        if b" 200" not in resp.split(b"\r\n")[0]:
            raise ConnectionError(
                f"proxy CONNECT failed: {resp.splitlines()[0]!r}")
        ctx = ssl.create_default_context()
        self.sock = ctx.wrap_socket(s, server_hostname=host)
        key = base64.b64encode(os.urandom(16)).decode()
        self.sock.sendall(
            f"GET / HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\n"
            f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\n"
            f"Sec-WebSocket-Version: 13\r\n\r\n".encode())
        resp = b""
        while b"\r\n\r\n" not in resp:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError("ws handshake closed")
            resp += chunk
        if b" 101" not in resp.split(b"\r\n")[0]:
            raise ConnectionError(
                f"ws handshake failed: {resp.splitlines()[0]!r}")
        self._buf = resp.split(b"\r\n\r\n", 1)[1]
        self.sock.settimeout(1.0)

    def send_text(self, txt):
        data = txt.encode()
        mask = os.urandom(4)
        ln = len(data)
        hdr = bytearray([0x81])
        if ln < 126:
            hdr.append(0x80 | ln)
        elif ln < 65536:
            hdr.append(0x80 | 126)
            hdr += struct.pack(">H", ln)
        else:
            hdr.append(0x80 | 127)
            hdr += struct.pack(">Q", ln)
        hdr += mask
        self.sock.sendall(bytes(hdr) + bytes(
            b ^ mask[i % 4] for i, b in enumerate(data)))

    def _recvn(self, n):
        while len(self._buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("ws closed")
            self._buf += chunk
        out, self._buf = self._buf[:n], self._buf[n:]
        return out

    def recv_msg(self):
        """One complete text message, or None on timeout.
        Handles fragmentation and ping/pong."""
        payload = b""
        while True:
            try:
                h = self._recvn(2)
            except (socket.timeout, TimeoutError):
                if payload:
                    continue
                return None
            fin, op = h[0] & 0x80, h[0] & 0x0F
            ln = h[1] & 0x7F
            if ln == 126:
                ln = struct.unpack(">H", self._recvn(2))[0]
            elif ln == 127:
                ln = struct.unpack(">Q", self._recvn(8))[0]
            if h[1] & 0x80:
                self._recvn(4)
            data = self._recvn(ln) if ln else b""
            if op == 0x9:  # ping -> pong
                self._send_frame(0x8A, data)
                continue
            if op == 0x8:
                raise ConnectionError("ws close frame")
            payload += data
            if fin:
                return payload.decode("utf-8", "replace")

    def _send_frame(self, first_byte, data):
        mask = os.urandom(4)
        ln = len(data)
        hdr = bytearray([first_byte])
        if ln < 126:
            hdr.append(0x80 | ln)
        elif ln < 65536:
            hdr.append(0x80 | 126)
            hdr += struct.pack(">H", ln)
        else:
            hdr.append(0x80 | 127)
            hdr += struct.pack(">Q", ln)
        hdr += mask
        self.sock.sendall(bytes(hdr) + bytes(
            b ^ mask[i % 4] for i, b in enumerate(data)))

    def close(self):
        try:
            self.sock.close()
        except Exception:
            pass


def reserve_from_notification(msg):
    """SOL uiAmount from an accountNotification, or None."""
    try:
        val = msg["params"]["result"]["value"]
        info = val["data"]["parsed"]["info"]
        return float(info["tokenAmount"]["uiAmount"])
    except Exception:
        return None


class Daemon:
    def __init__(self):
        self.ws = None
        self.next_id = 1
        self.subs = {}        # ca -> {vault, sub_id, symbol}
        self.pending = {}     # rpc id -> ca
        self.entry_reserve = {}   # ca -> first-seen SOL reserve
        self.last_reserve = {}    # ca -> previous SOL reserve
        self.removed_fired = set()  # ca: ws_quote_removed already fired
        self.dump_last_fire = {}    # ca -> ts of last ws_quote_dump
        self.vault_cache = {}     # ca -> vault info
        self.vault_retry = {}     # ca -> next retry ts
        self.backoff = 1.0
        self.reconnect_at = 0.0
        self.last_heartbeat = 0.0
        self.last_ping = 0.0

    def write_status(self, positions):
        atomic_write(STATUS_FILE, {
            "ts": time.time(),
            "pid": os.getpid(),
            "connected": self.ws is not None,
            "positions": [p.get("ca") for p in positions],
            "subscriptions": {ca: s["vault"]
                              for ca, s in self.subs.items()},
        })
        self.last_heartbeat = time.time()

    def record_trigger(self, ca, symbol, trigger, before, after):
        rec = {
            "ca": ca, "symbol": symbol, "trigger": trigger,
            "detected_ts_ms": int(time.time() * 1000),
            "reserve_before": before, "reserve_after": after,
            "entry_reserve": self.entry_reserve.get(ca),
            "reserve_pct_of_entry": (
                round(after / self.entry_reserve[ca] * 100, 2)
                if self.entry_reserve.get(ca) and after is not None
                else None),
            "vault": (self.subs.get(ca) or {}).get("vault"),
        }
        try:
            with open(TRIGGERS_FILE) as f:
                data = json.load(f)
            trigs = data.get("triggers") or []
        except Exception:
            trigs = []
        cutoff = time.time() * 1000 - 3600_000
        trigs = [t for t in trigs
                 if (t.get("detected_ts_ms") or 0) > cutoff][-49:]
        trigs.append(rec)
        atomic_write(TRIGGERS_FILE, {"triggers": trigs})
        log("TRIGGER", trigger, symbol, ca[:6],
            f"reserve {before} -> {after}")

    def on_reserve(self, ca, symbol, reserve):
        if reserve is None:
            return
        if ca not in self.entry_reserve:
            self.entry_reserve[ca] = reserve
        before = self.last_reserve.get(ca)
        entry = self.entry_reserve[ca]
        if entry and reserve > entry * 0.6:
            self.removed_fired.discard(ca)  # recovered: re-arm
        if entry and reserve <= entry * 0.5:
            if ca not in self.removed_fired:
                self.removed_fired.add(ca)
                self.record_trigger(ca, symbol, "ws_quote_removed",
                                    before, reserve)
        elif before and reserve < before * 0.75:
            now = time.time()
            if now - self.dump_last_fire.get(ca, 0) >= 60:
                self.dump_last_fire[ca] = now
                self.record_trigger(ca, symbol, "ws_quote_dump",
                                    before, reserve)
        self.last_reserve[ca] = reserve

    def ensure_ws(self):
        if self.ws is not None:
            return True
        if time.time() < self.reconnect_at:
            return False
        try:
            self.ws = WSClient(WS_HOST, PROXY_HOST, PROXY_PORT)
            self.backoff = 1.0
            self.last_ping = time.time()
            log("websocket connected")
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
        self.subs = {}
        self.pending = {}
        self.reconnect_at = time.time() + self.backoff
        self.backoff = min(self.backoff * 2, 30.0)

    def subscribe(self, ca, symbol, vault):
        rid = self.next_id
        self.next_id += 1
        self.pending[rid] = ca
        self.subs[ca] = {"vault": vault, "sub_id": None,
                         "symbol": symbol}
        self.ws.send_text(json.dumps({
            "jsonrpc": "2.0", "id": rid, "method": "accountSubscribe",
            "params": [vault, {"encoding": "jsonParsed",
                               "commitment": "confirmed"}]}))
        log("subscribed", symbol, ca[:6], "vault", vault[:6])

    def handle_msg(self, raw):
        try:
            msg = json.loads(raw)
        except Exception:
            return
        if "id" in msg and msg["id"] in self.pending:
            ca = self.pending.pop(msg["id"])
            if ca in self.subs:
                self.subs[ca]["sub_id"] = msg.get("result")
            return
        if msg.get("method") == "accountNotification":
            sub_id = (msg.get("params") or {}).get("subscription")
            for ca, s in self.subs.items():
                if s.get("sub_id") == sub_id:
                    self.on_reserve(ca, s["symbol"],
                                    reserve_from_notification(msg))
                    return

    def sync_positions(self, positions):
        wanted = {}
        for p in positions[:MAX_POSITIONS]:
            if p.get("ca"):
                wanted[p["ca"]] = p.get("symbol") or "?"
        # Forget closed positions.
        for ca in list(self.entry_reserve):
            if ca not in wanted:
                self.entry_reserve.pop(ca, None)
                self.last_reserve.pop(ca, None)
                self.vault_cache.pop(ca, None)
                self.removed_fired.discard(ca)
                self.dump_last_fire.pop(ca, None)
        if not wanted:
            if self.ws is not None:
                log("no positions, closing websocket")
                self.ws.close()
                self.ws = None
                self.subs = {}
                self.pending = {}
            return
        if not self.ensure_ws():
            return
        # Unsubscribe removed (socket stays for remaining).
        for ca in list(self.subs):
            if ca not in wanted:
                s = self.subs.pop(ca)
                if s.get("sub_id") is not None:
                    try:
                        self.ws.send_text(json.dumps({
                            "jsonrpc": "2.0", "id": self.next_id,
                            "method": "accountUnsubscribe",
                            "params": [s["sub_id"]]}))
                        self.next_id += 1
                    except Exception as e:
                        self.drop_ws(str(e))
                        return
        for ca, symbol in wanted.items():
            if ca in self.subs:
                continue
            if ca not in self.vault_cache:
                if time.time() < self.vault_retry.get(ca, 0):
                    continue
                try:
                    info = identify_sol_vault(ca)
                except Exception as e:
                    log("vault identify failed", ca[:6], e)
                    info = None
                if not info:
                    self.vault_retry[ca] = time.time() + VAULT_RETRY_SECS
                    continue
                self.vault_cache[ca] = info
            try:
                self.subscribe(ca, symbol,
                               self.vault_cache[ca]["vault"])
            except Exception as e:
                self.drop_ws(str(e))
                return

    def run(self):
        log("rug-watch daemon starting, pid", os.getpid())
        last_poll = 0.0
        positions = []
        while True:
            now = time.time()
            if now - last_poll >= POLL_SECS:
                last_poll = now
                positions = load_positions()
                try:
                    self.sync_positions(positions)
                except Exception as e:
                    log("sync error:", e)
            if now - self.last_heartbeat >= HEARTBEAT_SECS:
                try:
                    self.write_status(positions)
                except Exception as e:
                    log("status write failed:", e)
            if self.ws is not None:
                if now - self.last_ping >= 30:
                    try:
                        self.ws._send_frame(0x89, b"")
                        self.last_ping = now
                    except Exception as e:
                        self.drop_ws(str(e))
                        continue
                try:
                    raw = self.ws.recv_msg()
                except Exception as e:
                    self.drop_ws(str(e))
                    continue
                if raw:
                    self.handle_msg(raw)
            else:
                time.sleep(0.5)


if __name__ == "__main__":
    if "--once-status" in sys.argv:
        print(json.dumps({"positions": load_positions()}))
        sys.exit(0)
    Daemon().run()
