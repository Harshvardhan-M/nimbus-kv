"""Start/stop a local multi-process cluster (used by the demo and benchmark)."""
import os
import subprocess
import sys
import time

from .util import http_json


class Cluster:
    def __init__(self, n=5, base_port=7100, data_root="/tmp/nimbus-cluster", N=3, R=2, W=2):
        self.ids = [f"n{i+1}" for i in range(n)]
        self.ports = {nid: base_port + i for i, nid in enumerate(self.ids)}
        self.root, self.N, self.R, self.W = data_root, N, R, W
        self.procs = {}

    @property
    def seeds(self):
        return [("127.0.0.1", p) for p in self.ports.values()]

    def start_node(self, nid):
        peers = ",".join(f"{i}=127.0.0.1:{p}" for i, p in self.ports.items())
        self.procs[nid] = subprocess.Popen(
            [sys.executable, "-m", "nimbus.node", "--id", nid, "--port", str(self.ports[nid]),
             "--peers", peers, "--data", os.path.join(self.root, nid),
             "--N", str(self.N), "--R", str(self.R), "--W", str(self.W)],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(50):
            try:
                http_json("127.0.0.1", self.ports[nid], "GET", "/health", timeout=0.2)
                return
            except OSError:
                time.sleep(0.1)
        raise RuntimeError(f"{nid} failed to start")

    def start(self):
        for nid in self.ids:
            self.start_node(nid)
        return self

    def kill(self, nid):
        """SIGKILL: simulates a crash (no graceful shutdown)."""
        self.procs[nid].kill()
        self.procs[nid].wait()

    def metrics(self, nid):
        return http_json("127.0.0.1", self.ports[nid], "GET", "/metrics")[1]

    def stop(self):
        for p in self.procs.values():
            if p.poll() is None:
                p.kill()
                p.wait()
