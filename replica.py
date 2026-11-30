"""Inventory replica server (Primary or Secondary).

Each replica is a small HTTP server holding a single value: `stock`, plus a
monotonically increasing `version` so replicas can tell old updates from new.

Primary
  GET  /stock            -> read the current value
  POST /stock            -> write a new value {"stock": N}; queued for replication
  POST /admin/pause      -> stop sending updates to the Secondary (simulated delay/partition)
  POST /admin/resume     -> start sending queued updates again
  GET  /admin/status     -> replication state (paused?, pending updates)

Secondary
  GET  /stock            -> read the current value (may be stale)
  POST /replicate        -> apply an update pushed by the Primary {"stock", "version"}

Replication is asynchronous: the Primary acknowledges the client's write as soon
as it is applied locally, and a background thread pushes it to the Secondary
after a short simulated network lag.

Usage:
  python3 replica.py --role secondary --port 8002
  python3 replica.py --role primary   --port 8001 --secondary http://localhost:8002
"""

import argparse
import json
import logging
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

INITIAL_STOCK = 0  # empty; the demo stocks it to 10 in Test 1


class ReplicaState:
    def __init__(self, name):
        self.name = name
        self.stock = INITIAL_STOCK
        self.version = 0
        self.lock = threading.Lock()

    def snapshot(self):
        with self.lock:
            return {"replica": self.name, "stock": self.stock, "version": self.version}


class Replicator(threading.Thread):
    """Background thread on the Primary that pushes updates to the Secondary."""

    def __init__(self, secondary_url, lag_seconds, log):
        super().__init__(daemon=True)
        self.secondary_url = secondary_url.rstrip("/")
        self.lag = lag_seconds
        self.log = log
        self.queue = deque()
        self.cond = threading.Condition()
        self.paused = False

    def enqueue(self, update):
        with self.cond:
            self.queue.append(update)
            self.cond.notify()
        self.log.info("queued replication of version=%d stock=%d (pending=%d, paused=%s)",
                      update["version"], update["stock"], len(self.queue), self.paused)

    def pause(self):
        with self.cond:
            self.paused = True
        self.log.warning("replication to Secondary PAUSED")

    def resume(self):
        with self.cond:
            self.paused = False
            self.cond.notify()
        self.log.warning("replication to Secondary RESUMED (pending=%d)", len(self.queue))

    def status(self):
        with self.cond:
            return {"paused": self.paused, "pending": len(self.queue)}

    def run(self):
        while True:
            with self.cond:
                while self.paused or not self.queue:
                    self.cond.wait()
                update = self.queue[0]

            time.sleep(self.lag)  # simulated network lag

            with self.cond:
                if self.paused:
                    continue  # paused during the lag; keep the update queued
            if self._send(update):
                with self.cond:
                    self.queue.popleft()
            else:
                time.sleep(0.5)  # Secondary unreachable; retry

    def _send(self, update):
        body = json.dumps(update).encode()
        req = urllib.request.Request(self.secondary_url + "/replicate", data=body,
                                     headers={"Content-Type": "application/json"}, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=2) as resp:
                self.log.info("replicated version=%d stock=%d -> Secondary (%s)",
                              update["version"], update["stock"], resp.status)
                return True
        except (urllib.error.URLError, OSError) as exc:
            self.log.error("replication of version=%d failed: %s (will retry)", update["version"], exc)
            return False


def make_handler(role, state, replicator, log):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):  # silence default access log
            pass

        def _json(self, code, payload):
            body = json.dumps(payload).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _body(self):
            length = int(self.headers.get("Content-Length", 0))
            return json.loads(self.rfile.read(length) or b"{}")

        def do_GET(self):
            if self.path == "/stock":
                snap = state.snapshot()
                log.info("READ  -> stock=%d (version=%d)", snap["stock"], snap["version"])
                return self._json(200, snap)
            if self.path == "/health":
                return self._json(200, {"ok": True, "replica": state.name})
            if self.path == "/admin/status" and role == "primary":
                return self._json(200, replicator.status())
            self._json(404, {"error": "not found"})

        def do_POST(self):
            if role == "primary" and self.path == "/stock":
                new_stock = int(self._body()["stock"])
                with state.lock:
                    old = state.stock
                    state.version += 1
                    state.stock = new_stock
                    update = {"stock": state.stock, "version": state.version}
                log.info("WRITE stock %d -> %d (version=%d)", old, new_stock, update["version"])
                replicator.enqueue(update)
                return self._json(200, state.snapshot())

            if role == "primary" and self.path == "/admin/pause":
                replicator.pause()
                return self._json(200, replicator.status())

            if role == "primary" and self.path == "/admin/resume":
                replicator.resume()
                return self._json(200, replicator.status())

            if role == "secondary" and self.path == "/replicate":
                update = self._body()
                with state.lock:
                    if update["version"] > state.version:
                        old = state.stock
                        state.stock = update["stock"]
                        state.version = update["version"]
                        applied = True
                    else:
                        applied = False
                if applied:
                    log.info("APPLY replicated update: stock %d -> %d (version=%d)",
                             old, update["stock"], update["version"])
                else:
                    log.info("IGNORE outdated update version=%d", update["version"])
                return self._json(200, state.snapshot())

            self._json(404, {"error": "not found"})

    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--role", choices=["primary", "secondary"], required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--secondary", help="Secondary base URL (primary only)")
    parser.add_argument("--lag", type=float, default=1.0,
                        help="simulated replication network lag in seconds (default 1.0)")
    args = parser.parse_args()

    name = args.role.capitalize()
    logging.basicConfig(level=logging.INFO,
                        format=f"%(asctime)s.%(msecs)03d [{name:<9}] %(message)s", datefmt="%H:%M:%S")
    log = logging.getLogger(name)

    state = ReplicaState(name)
    replicator = None
    if args.role == "primary":
        if not args.secondary:
            parser.error("--secondary is required for the primary")
        replicator = Replicator(args.secondary, args.lag, log)
        replicator.start()

    server = ThreadingHTTPServer(("127.0.0.1", args.port), make_handler(args.role, state, replicator, log))
    log.info("listening on http://127.0.0.1:%d (stock=%d)", args.port, state.stock)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
