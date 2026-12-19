"""A Nimbus node: HTTP server + coordinator + replica in one process.

Any node can coordinate any request (no single leader). For a key, the ring
gives an ordered preference list of nodes. The first N are the key's replicas.

  PUT : send to the N replicas, succeed after W acks.
  GET : ask N replicas, succeed after R replies, reconcile with vector clocks,
        then repair stale replicas in the background (read repair).
  R + W > N  => every read quorum overlaps every write quorum.

Failure handling:
  * failure detector pings peers; unreachable peers are marked down
  * sloppy quorum: if a replica is down, the write goes to the next healthy
    node on the ring together with a HINT naming the intended owner
  * hinted handoff: a background thread delivers hints when the owner is back
"""
import argparse
import json
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, wait
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from . import vclock
from .ring import Ring
from .storage import Storage
from .util import http_json
import os


class QuorumError(Exception):
    pass


class Node:
    def __init__(self, node_id, port, peers, data_dir, N=3, R=2, W=2,
                 host="127.0.0.1", fsync=False, vnodes=64):
        self.id, self.host, self.port = node_id, host, port
        self.peers = dict(peers)
        self.peers[node_id] = (host, port)
        self.N, self.R, self.W = N, R, W
        self.ring = Ring(vnodes)
        for p in self.peers:
            self.ring.add(p)
        os.makedirs(data_dir, exist_ok=True)
        self.store = Storage(os.path.join(data_dir, "data.log"), fsync=fsync)
        self.hints = Storage(os.path.join(data_dir, "hints.log"), fsync=fsync)
        self.down = set()
        self.metrics = dict(puts=0, gets=0, read_repairs=0, hints_stored=0,
                            hints_delivered=0, quorum_failures=0)
        self.pool = ThreadPoolExecutor(max_workers=16)
        self._stop = threading.Event()
        self._server = None
        self._threads = []

    # ------------------------------------------------------------ lifecycle
    def start(self):
        self._server = ThreadingHTTPServer((self.host, self.port), _make_handler(self))
        self._server.daemon_threads = True
        for fn in (self._server.serve_forever, self._detector_loop, self._hint_loop):
            t = threading.Thread(target=fn, daemon=True)
            t.start()
            self._threads.append(t)
        return self

    def stop(self):
        self._stop.set()
        if self._server:
            self._server.shutdown()
            self._server.server_close()
        for t in self._threads:
            t.join(timeout=2)
        self.pool.shutdown(wait=False)
        self.store.close()
        self.hints.close()

    # ------------------------------------------------------- peer plumbing
    def is_alive(self, node):
        return node == self.id or node not in self.down

    def _call(self, peer, method, path, body=None, timeout=0.6):
        host, port = self.peers[peer]
        try:
            status, obj = http_json(host, port, method, path, body, timeout)
            if status >= 500:
                raise ConnectionError(f"{peer} returned {status}")
            self.down.discard(peer)
            return obj
        except (OSError, ConnectionError):
            self.down.add(peer)
            raise

    def _parallel(self, fn, items, timeout=2.0):
        futures = {self.pool.submit(fn, it): it for it in items}
        done, _ = wait(futures, timeout=timeout)
        out = []
        for f in done:
            try:
                out.append((futures[f], f.result()))
            except Exception:
                pass
        return out

    # ------------------------------------------------------------ background
    def _detector_loop(self):
        while not self._stop.wait(0.3):
            for p in list(self.peers):
                if p != self.id:
                    try:
                        self._call(p, "GET", "/health", timeout=0.3)
                    except Exception:
                        pass

    def _hint_loop(self):
        while not self._stop.wait(0.3):
            for hk in self.hints.keys():
                target, _, key = hk.partition("\x00")
                if not self.is_alive(target):
                    continue
                try:
                    self._call(target, "POST", "/internal/replicate",
                               {"key": key, "versions": self.hints.get(hk)})
                    self.hints.drop(hk)
                    self.metrics["hints_delivered"] += 1
                except Exception:
                    pass

    # --------------------------------------------------------- coordination
    def _write_targets(self, key):
        order = self.ring.preference_list(key, len(self.peers))
        primaries, rest = order[:self.N], order[self.N:]
        extras = [n for n in rest if self.is_alive(n)]
        targets = []
        for p in primaries:
            if self.is_alive(p):
                targets.append((p, None))
            elif extras:
                targets.append((extras.pop(0), p))   # stand-in + hint for p
        return targets

    def _replicate_to(self, target, key, versions):
        node, hint_for = target
        if node == self.id:
            self._accept(key, versions, hint_for)
            return True
        self._call(node, "POST", "/internal/replicate",
                   {"key": key, "versions": versions, "hint_for": hint_for})
        return True

    def _accept(self, key, versions, hint_for=None):
        if hint_for:
            self.hints.merge(f"{hint_for}\x00{key}", versions)
            self.metrics["hints_stored"] += 1
        else:
            self.store.merge(key, versions)

    def coordinate_put(self, key, value, context=None):
        self.metrics["puts"] += 1
        vc = vclock.increment(context or {}, self.id)
        ver = {"value": value, "vc": vc, "ts": time.time()}
        acks = len(self._parallel(lambda t: self._replicate_to(t, key, [ver]),
                                  self._write_targets(key)))
        if acks < self.W:
            self.metrics["quorum_failures"] += 1
            raise QuorumError(f"write got {acks} acks, needed W={self.W}")
        return {"ok": True, "acks": acks, "context": vc}

    def _fetch(self, node, key):
        if node == self.id:
            return self.store.get(key)
        return self._call(node, "GET", "/internal/get/" + urllib.parse.quote(key, safe=""))["versions"]

    def coordinate_get(self, key):
        self.metrics["gets"] += 1
        order = self.ring.preference_list(key, len(self.peers))
        primaries = order[:self.N]
        targets = [n for n in order if self.is_alive(n)][:self.N]
        replies = self._parallel(lambda n: self._fetch(n, key), targets)
        if len(replies) < self.R:
            self.metrics["quorum_failures"] += 1
            raise QuorumError(f"read got {len(replies)} replies, needed R={self.R}")
        merged = vclock.reconcile([v for _, vers in replies for v in vers])
        want = vclock.signature(merged)
        for node, vers in replies:                      # read repair
            if node in primaries and merged and vclock.signature(vers) != want:
                self.metrics["read_repairs"] += 1
                self.pool.submit(self._safe_replicate, node, key, merged)
        live = [v for v in merged if v["value"] is not None]
        return {"found": bool(live), "versions": live,
                "context": vclock.merge(*[v["vc"] for v in merged])}

    def _safe_replicate(self, node, key, versions):
        try:
            self._replicate_to((node, None), key, versions)
        except Exception:
            pass


def _make_handler(node):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _send(self, code, obj):
            body = json.dumps(obj).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _body(self):
            n = int(self.headers.get("Content-Length") or 0)
            return json.loads(self.rfile.read(n)) if n else {}

        def _route(self, method):
            path = urllib.parse.urlsplit(self.path).path
            try:
                if path == "/health":
                    return self._send(200, {"id": node.id, "ok": True})
                if path == "/metrics":
                    return self._send(200, dict(node.metrics, keys=len(node.store.keys()),
                                                pending_hints=len(node.hints.keys()),
                                                down=sorted(node.down)))
                if path.startswith("/kv/"):
                    key = urllib.parse.unquote(path[4:])
                    if method == "GET":
                        return self._send(200, node.coordinate_get(key))
                    body = self._body()
                    value = None if method == "DELETE" else body.get("value")
                    if method == "PUT" and value is None:
                        return self._send(400, {"error": "value must not be null"})
                    return self._send(200, node.coordinate_put(key, value, body.get("context")))
                if path.startswith("/internal/get/") and method == "GET":
                    key = urllib.parse.unquote(path[len("/internal/get/"):])
                    return self._send(200, {"versions": node.store.get(key)})
                if path == "/internal/replicate" and method == "POST":
                    b = self._body()
                    node._accept(b["key"], b["versions"], b.get("hint_for"))
                    return self._send(200, {"ok": True})
                self._send(404, {"error": "not found"})
            except QuorumError as e:
                self._send(503, {"error": str(e)})
            except Exception as e:  # pragma: no cover
                self._send(500, {"error": repr(e)})

        def do_GET(self): self._route("GET")
        def do_PUT(self): self._route("PUT")
        def do_POST(self): self._route("POST")
        def do_DELETE(self): self._route("DELETE")

    return Handler


def parse_peers(s):
    out = {}
    for item in s.split(","):
        nid, addr = item.split("=")
        host, port = addr.split(":")
        out[nid] = (host, int(port))
    return out


def main():
    ap = argparse.ArgumentParser(description="Run one Nimbus node")
    ap.add_argument("--id", required=True)
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--peers", required=True, help="n1=127.0.0.1:7001,n2=...")
    ap.add_argument("--data", required=True)
    ap.add_argument("--N", type=int, default=3)
    ap.add_argument("--R", type=int, default=2)
    ap.add_argument("--W", type=int, default=2)
    ap.add_argument("--fsync", action="store_true")
    a = ap.parse_args()
    n = Node(a.id, a.port, parse_peers(a.peers), a.data, a.N, a.R, a.W, fsync=a.fsync).start()
    print(f"node {a.id} listening on :{a.port}", flush=True)
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        n.stop()


if __name__ == "__main__":
    main()
