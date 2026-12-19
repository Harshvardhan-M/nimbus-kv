"""Throughput/latency benchmark against a real 5-process cluster.

    python scripts/bench.py [--ops 2000] [--threads 16]
"""
import argparse, os, shutil, statistics, sys, threading, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from nimbus.client import Client
from nimbus.launcher import Cluster

ap = argparse.ArgumentParser()
ap.add_argument("--ops", type=int, default=2000)
ap.add_argument("--threads", type=int, default=16)
a = ap.parse_args()
root = "/tmp/nimbus-bench"
shutil.rmtree(root, ignore_errors=True)
c = Cluster(n=5, base_port=7300, data_root=root).start()

def run(label, fn):
    lat, lock = [], threading.Lock()
    per = a.ops // a.threads
    def worker(t):
        cl = Client(c.seeds)
        mine = []
        for i in range(per):
            s = time.perf_counter(); fn(cl, f"k{t}-{i}"); mine.append((time.perf_counter() - s) * 1000)
        with lock: lat.extend(mine)
    t0 = time.perf_counter()
    ts = [threading.Thread(target=worker, args=(t,)) for t in range(a.threads)]
    [t.start() for t in ts]; [t.join() for t in ts]
    el = time.perf_counter() - t0
    lat.sort()
    print(f"{label:6} {len(lat)/el:8.0f} ops/s   p50={statistics.median(lat):6.1f}ms   p99={lat[int(len(lat)*.99)]:6.1f}ms")

try:
    print(f"5 nodes, N=3 R=2 W=2, {a.threads} client threads, {a.ops} ops each phase")
    run("PUT", lambda cl, k: cl.put(k, "x" * 100, context={}, read_first=False))
    run("GET", lambda cl, k: cl.get(k))
finally:
    c.stop()
