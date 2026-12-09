#!/usr/bin/env python3
"""Controllable JSON-RPC test tool used by the proxy end-to-end tests.

Speaks line-delimited JSON-RPC on stdin/stdout. Behavior is selected by the
TOOL_MODE environment variable so one script covers many scenarios without
any test-specific code in the proxy itself.
"""
import json
import os
import sys
import time

MODE = os.environ.get("TOOL_MODE", "echo")


def send(obj):
    sys.stdout.write(json.dumps(obj, separators=(",", ":")) + "\n")
    sys.stdout.flush()


def main():
    # Optional welcome banner on startup (non-JSON lines the proxy must skip).
    if os.environ.get("TOOL_WELCOME"):
        print("welcome to " + MODE, flush=True)
        print("(c) test tool", flush=True)

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except json.JSONDecodeError:
            continue

        if isinstance(msg, list):
            for m in msg:
                handle(m)
            continue
        handle(msg)


def handle(msg):
    if not isinstance(msg, dict) or "method" not in msg:
        return
    method = msg["method"]
    mid = msg.get("id")
    params = msg.get("params", {})

    # Notifications (no id) get no response.
    if "id" not in msg:
        if method == "event/emit":
            send({"jsonrpc": "2.0", "method": "tool/event",
                  "params": {"n": params.get("n", 0)}})
        return

    if MODE == "echo":
        send({"jsonrpc": "2.0", "result": {"echo": params, "method": method}, "id": mid})
    elif MODE == "slow":
        time.sleep(float(params.get("delay", 1.0)))
        send({"jsonrpc": "2.0", "result": "done", "id": mid})
    elif MODE == "ignore":
        # Never respond: exercises proxy-side timeout.
        return
    elif MODE == "duplicate":
        send({"jsonrpc": "2.0", "result": "first", "id": mid})
        send({"jsonrpc": "2.0", "result": "second", "id": mid})
    elif MODE == "die":
        if method == "crash":
            sys.stderr.write("crashing now\n")
            sys.stderr.flush()
            os._exit(17)
        send({"jsonrpc": "2.0", "result": "ok", "id": mid})
    elif MODE == "cl":
        # Re-emit using Content-Length framing regardless of input framing.
        body = json.dumps({"jsonrpc": "2.0", "result": "cl-ok", "id": mid},
                          separators=(",", ":"))
        sys.stdout.write("Content-Length: %d\r\n\r\n%s" % (len(body.encode()), body))
        sys.stdout.flush()
    else:
        send({"jsonrpc": "2.0", "result": "ok", "id": mid})


if __name__ == "__main__":
    main()
