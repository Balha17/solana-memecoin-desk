#!/usr/bin/env python3
"""Locked atomic store for paper-trading positions.json (built 2026-12-16,
technical fix only — no gate/entry/exit rule change).

Why: on 2026-12-15 SWAG entry appends were twice silently overwritten by
stale position-watch writers that wrote back a whole list read before the
entry existed; ghost entries also reappeared after removal. Every writer
(entry worker, exit worker, 5s script watch) now goes through this helper:

  - exclusive fcntl.flock on <state>.lock for the whole read-modify-write
  - fresh read INSIDE the lock (never write back a stale whole list)
  - atomic publish via temp file in the same dir + os.replace
  - add is idempotent by CA (duplicate returns the existing object)
  - remove is idempotent and returns the removed object (incl. peak_mc)
  - update-fields merges only named fields into an EXISTING CA: it never
    resurrects a removed CA and never drops other CAs added since a read.
    Identity/entry fields are protected from update; peak_mc never
    decreases; entry_quote is first-seen only; woken merges per trigger.

Position object schema is unchanged:
  {ca, symbol, slot, entry_mc, entry_liq, entry_ts, target_mc, stop_mc,
   last_mc, last_ts, peak_mc, woken: {trigger: ts}, ...script fields}

CLI (all output is one JSON object):
  positions_store.py list
  positions_store.py add '<json object>'        (or: add --file PATH / add -)
  positions_store.py remove <CA>
  positions_store.py update <CA> '<json fields>'
  positions_store.py get <CA>
Optional global flag before the subcommand: --state PATH (tests).
Default state: $POSITIONS_FILE or ~/hooks/state/position-watch/positions.json
"""
import copy
import fcntl
import json
import os
import sys
import tempfile

DEFAULT_STATE = os.path.join(
    os.path.expanduser("~"), "hooks", "state", "position-watch",
    "positions.json")

# Fields an update may never overwrite (identity + entry economics).
PROTECTED = {"ca", "symbol", "slot", "entry_mc", "entry_liq", "entry_ts",
             "target_mc", "stop_mc"}


def _state_path(path=None):
    return path or os.environ.get("POSITIONS_FILE") or DEFAULT_STATE


def _read_fresh(state):
    """Read current list. Missing file -> []. Corrupt -> raise, so a
    writer never silently overwrites state it could not parse."""
    try:
        with open(state) as f:
            data = json.load(f)
    except FileNotFoundError:
        return []
    if not isinstance(data, list):
        raise ValueError(f"{state} is not a JSON list")
    return data


def _write_atomic(state, positions):
    directory = os.path.dirname(state) or "."
    os.makedirs(directory, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=directory, prefix=".positions-",
                               suffix=".tmp")
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(positions, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, state)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def _transact(fn, path=None):
    """Run fn(positions) -> (result, changed) under the exclusive lock,
    against a fresh read; publish atomically only if changed."""
    state = _state_path(path)
    os.makedirs(os.path.dirname(state) or ".", exist_ok=True)
    with open(state + ".lock", "a+") as lock_f:
        fcntl.flock(lock_f, fcntl.LOCK_EX)
        try:
            positions = _read_fresh(state)
            result, changed = fn(positions)
            if changed:
                _write_atomic(state, positions)
            return result
        finally:
            fcntl.flock(lock_f, fcntl.LOCK_UN)


def list_positions(path=None):
    state = _state_path(path)
    os.makedirs(os.path.dirname(state) or ".", exist_ok=True)
    with open(state + ".lock", "a+") as lock_f:
        fcntl.flock(lock_f, fcntl.LOCK_SH)
        try:
            return _read_fresh(state)
        finally:
            fcntl.flock(lock_f, fcntl.LOCK_UN)


def add_position(position, path=None):
    if not isinstance(position, dict) or not position.get("ca"):
        raise ValueError("position must be a JSON object with a ca")

    def fn(positions):
        for existing in positions:
            if existing.get("ca") == position["ca"]:
                return ({"added": False,
                         "position": copy.deepcopy(existing),
                         "positions": copy.deepcopy(positions)}, False)
        positions.append(copy.deepcopy(position))
        return ({"added": True, "position": copy.deepcopy(position),
                 "positions": copy.deepcopy(positions)}, True)

    return _transact(fn, path)


def remove_position(ca, path=None):
    def fn(positions):
        for i, existing in enumerate(positions):
            if existing.get("ca") == ca:
                removed = positions.pop(i)
                return ({"removed": copy.deepcopy(removed),
                         "positions": copy.deepcopy(positions)}, True)
        return ({"removed": None,
                 "positions": copy.deepcopy(positions)}, False)

    return _transact(fn, path)


def update_fields(ca, fields, path=None):
    if not isinstance(fields, dict):
        raise ValueError("fields must be a JSON object")

    def fn(positions):
        for existing in positions:
            if existing.get("ca") != ca:
                continue
            for key, value in fields.items():
                if key in PROTECTED:
                    continue
                if key == "peak_mc":
                    current = existing.get("peak_mc") or 0
                    existing["peak_mc"] = max(current, value or 0)
                elif key == "entry_quote":
                    if not existing.get("entry_quote"):
                        existing["entry_quote"] = value
                elif key == "woken" and isinstance(value, dict):
                    woken = existing.setdefault("woken", {})
                    woken.update(value)
                else:
                    existing[key] = value
            return ({"updated": True,
                     "position": copy.deepcopy(existing),
                     "positions": copy.deepcopy(positions)}, True)
        # CA absent (already exited): never resurrect.
        return ({"updated": False, "position": None,
                 "positions": copy.deepcopy(positions)}, False)

    return _transact(fn, path)


def main(argv):
    args = list(argv)
    state = None
    if args[:1] == ["--state"]:
        if len(args) < 3:
            print(json.dumps({"error": "--state needs a path + subcommand"}))
            return 2
        state, args = args[1], args[2:]
    if not args:
        print(json.dumps({"error": "subcommand required: "
                                   "list|add|remove|update|get"}))
        return 2
    cmd, rest = args[0], args[1:]
    try:
        if cmd == "list":
            print(json.dumps({"positions": list_positions(state)}))
        elif cmd == "get":
            found = [p for p in list_positions(state)
                     if p.get("ca") == rest[0]]
            print(json.dumps({"position": found[0] if found else None}))
        elif cmd == "add":
            if rest[:1] == ["--file"]:
                raw = open(rest[1]).read()
            elif rest[:1] == ["-"]:
                raw = sys.stdin.read()
            else:
                raw = rest[0]
            print(json.dumps(add_position(json.loads(raw), state)))
        elif cmd == "remove":
            print(json.dumps(remove_position(rest[0], state)))
        elif cmd == "update":
            print(json.dumps(update_fields(rest[0], json.loads(rest[1]),
                                           state)))
        else:
            print(json.dumps({"error": f"unknown subcommand {cmd}"}))
            return 2
    except Exception as e:
        print(json.dumps({"error": f"{type(e).__name__}: {e}"}))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
