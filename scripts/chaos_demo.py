"""Kill -9 a node in a live 5-process cluster and watch the system keep working.

    python scripts/chaos_demo.py
"""
import os, shutil, sys, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from nimbus.client import Client
from nimbus.launcher import Cluster

def say(msg): print(f"\n=== {msg}", flush=True)

root = "/tmp/nimbus-demo"
shutil.rmtree(root, ignore_errors=True)
c = Cluster(n=5, base_port=7200, data_root=root).start()
cl = Client(c.seeds)
try:
    say("1. Write 200 keys to a healthy 5-node cluster (N=3, R=2, W=2)")
    for i in range(200):
        cl.put(f"user:{i}", {"id": i})
    print("keys per node:", {n: c.metrics(n)["keys"] for n in c.ids}, "(sum = 600 = 200 keys x 3 replicas)")

    say("2. kill -9 node n3 (simulated crash)")
    c.kill("n3")

    say("3. Reads and writes continue to work with n3 down")
    assert all(cl.get(f"user:{i}") == {"id": i} for i in range(200))
    print("read all 200 keys: OK")
    for i in range(200, 300):
        cl.put(f"user:{i}", {"id": i})
    print("wrote 100 NEW keys while n3 was down: OK")
    time.sleep(0.5)
    hints = sum(c.metrics(n)["pending_hints"] for n in c.ids if n != "n3")
    print(f"hints queued on surviving nodes for n3: {hints}")

    say("4. Restart n3 (recovers its data from its write-ahead log)")
    c.start_node("n3")
    before = c.metrics("n3")["keys"]
    print(f"n3 recovered {before} keys from disk; waiting for hinted handoff...")
    for _ in range(40):
        time.sleep(0.25)
        if sum(c.metrics(n)["pending_hints"] for n in c.ids) == 0:
            break
    after = c.metrics("n3")["keys"]
    print(f"n3 now holds {after} keys (+{after-before} delivered via hinted handoff)")
    print("pending hints:", sum(c.metrics(n)["pending_hints"] for n in c.ids))

    say("5. Final check: every key readable")
    assert all(cl.get(f"user:{i}") == {"id": i} for i in range(300))
    print("all 300 keys intact. No data lost, no downtime.")
finally:
    c.stop()
