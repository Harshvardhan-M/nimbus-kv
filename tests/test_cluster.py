import shutil, socket, tempfile, time, unittest
from nimbus.client import Client, NimbusError
from nimbus.node import Node


def free_ports(n):
    socks = [socket.socket() for _ in range(n)]
    for s in socks:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


def wait_for(cond, timeout=5.0):
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return True
        time.sleep(0.05)
    return False


class ClusterTest(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp()
        ports = free_ports(5)
        self.ids = [f"n{i}" for i in range(5)]
        self.addr = {i: ("127.0.0.1", p) for i, p in zip(self.ids, ports)}
        self.nodes = {i: self._make(i) for i in self.ids}
        self.client = Client(list(self.addr.values()))

    def _make(self, nid):
        return Node(nid, self.addr[nid][1], self.addr, f"{self.root}/{nid}").start()

    def crash(self, nid):
        self.nodes.pop(nid).stop()

    def restart(self, nid):
        self.nodes[nid] = self._make(nid)

    def tearDown(self):
        for n in self.nodes.values():
            n.stop()
        shutil.rmtree(self.root, ignore_errors=True)

    def replicas_of(self, key):
        return self.nodes[self.ids[0]].ring.preference_list(key, 3)


class TestBasics(ClusterTest):
    def test_put_get_delete(self):
        self.client.put("user:1", {"name": "Harsh"})
        self.assertEqual(self.client.get("user:1"), {"name": "Harsh"})
        self.client.put("user:1", "v2")
        self.assertEqual(self.client.get("user:1"), "v2")
        self.client.delete("user:1")
        self.assertIsNone(self.client.get("user:1"))

    def test_data_is_replicated_to_N_nodes(self):
        self.client.put("k", "v")
        holders = [i for i, n in self.nodes.items() if n.store.get("k")]
        self.assertEqual(sorted(holders), sorted(self.replicas_of("k")))

    def test_any_node_can_coordinate(self):
        self.client.put("k", "v")
        for nid, (h, p) in self.addr.items():
            self.assertEqual(Client([(h, p)]).get("k"), "v")


class TestFaultTolerance(ClusterTest):
    def test_survives_one_crash_for_reads_and_writes(self):
        for i in range(30):
            self.client.put(f"k{i}", i)
        self.crash("n2")
        for i in range(30):
            self.assertEqual(self.client.get(f"k{i}"), i)
        for i in range(30, 60):
            self.client.put(f"k{i}", i)
            self.assertEqual(self.client.get(f"k{i}"), i)

    def test_hinted_handoff_delivers_after_recovery(self):
        self.crash("n3")
        keys = [f"k{i}" for i in range(60) if "n3" in self.replicas_of(f"k{i}")]
        self.assertTrue(keys)
        for k in keys:
            self.client.put(k, "during-outage")
        self.assertGreater(sum(len(n.hints.keys()) for n in self.nodes.values()), 0)
        self.restart("n3")
        ok = wait_for(lambda: all(self.nodes["n3"].store.get(k) for k in keys), 8)
        self.assertTrue(ok, "n3 never received its hinted writes")
        self.assertTrue(wait_for(lambda: sum(len(n.hints.keys()) for n in self.nodes.values()) == 0))

    def test_durability_across_full_restart(self):
        for i in range(20):
            self.client.put(f"k{i}", i)
        for nid in list(self.nodes):
            self.crash(nid)
        for nid in self.ids:
            self.restart(nid)
        for i in range(20):
            self.assertEqual(self.client.get(f"k{i}"), i)

    def test_read_repair_heals_lost_replica(self):
        self.client.put("k", "v")
        victim = self.replicas_of("k")[1]
        self.nodes[victim].store.drop("k")
        self.assertEqual(self.client.get("k"), "v")
        self.assertTrue(wait_for(lambda: bool(self.nodes[victim].store.get("k"))))

    def test_write_fails_without_quorum(self):
        for nid in ["n1", "n2", "n3", "n4"]:
            self.crash(nid)
        c = Client([self.addr["n0"]])
        with self.assertRaises(NimbusError):
            c.put("k", "v", read_first=False)


class TestConcurrency(ClusterTest):
    def test_concurrent_writes_become_siblings_then_resolve(self):
        a = Client([self.addr["n0"]])
        b = Client([self.addr["n1"]])
        a.put("cart", ["apple"], context={}, read_first=False)
        b.put("cart", ["banana"], context={}, read_first=False)   # didn't see a's write
        values, ctx = self.client.get_all("cart")
        self.assertEqual(sorted(map(tuple, values)), [("apple",), ("banana",)])
        merged = sorted({x for v in values for x in v})
        self.client.put("cart", merged, context=ctx)               # app-level merge
        values, _ = self.client.get_all("cart")
        self.assertEqual(values, [["apple", "banana"]])


if __name__ == "__main__":
    unittest.main()
