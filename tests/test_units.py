import os, statistics, tempfile, unittest
from nimbus import vclock
from nimbus.ring import Ring
from nimbus.storage import Storage


class VClockTests(unittest.TestCase):
    def test_compare(self):
        self.assertEqual(vclock.compare({"a": 1}, {"a": 2}), "before")
        self.assertEqual(vclock.compare({"a": 2}, {"a": 1}), "after")
        self.assertEqual(vclock.compare({"a": 1}, {"a": 1}), "equal")
        self.assertEqual(vclock.compare({"a": 1}, {"b": 1}), "concurrent")

    def test_reconcile_keeps_concurrent_drops_dominated(self):
        old = {"value": 1, "vc": {"a": 1}, "ts": 1}
        new = {"value": 2, "vc": {"a": 2}, "ts": 2}
        side = {"value": 3, "vc": {"b": 1}, "ts": 3}
        out = vclock.reconcile([old, new, side])
        self.assertEqual({v["value"] for v in out}, {2, 3})

    def test_reconcile_dedupes_equal(self):
        v = {"value": 1, "vc": {"a": 1}, "ts": 1}
        self.assertEqual(len(vclock.reconcile([v, dict(v)])), 1)


class RingTests(unittest.TestCase):
    def test_preference_list_distinct_and_deterministic(self):
        r = Ring()
        for n in "abcde":
            r.add(n)
        pl = r.preference_list("k", 3)
        self.assertEqual(len(set(pl)), 3)
        self.assertEqual(pl, r.preference_list("k", 3))

    def test_balance(self):
        r = Ring(vnodes=128)
        for n in "abcde":
            r.add(n)
        counts = {n: 0 for n in "abcde"}
        for i in range(20000):
            counts[r.preference_list(f"key{i}", 1)[0]] += 1
        self.assertLess(statistics.pstdev(counts.values()) / 4000, 0.15)

    def test_minimal_movement_on_add(self):
        r = Ring(vnodes=128)
        for n in "abcd":
            r.add(n)
        before = {i: r.preference_list(f"k{i}", 1)[0] for i in range(10000)}
        r.add("e")
        moved = sum(before[i] != r.preference_list(f"k{i}", 1)[0] for i in range(10000))
        self.assertLess(moved / 10000, 0.30)   # ideal is 1/5 = 20%
        # and keys only ever move TO the new node
        for i in range(10000):
            now = r.preference_list(f"k{i}", 1)[0]
            self.assertTrue(now == before[i] or now == "e")


class StorageTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.path = os.path.join(self.dir, "x.log")

    def ver(self, v, vc):
        return {"value": v, "vc": vc, "ts": 1.0}

    def test_recovery(self):
        s = Storage(self.path)
        s.merge("k", [self.ver("a", {"n": 1})])
        s.merge("k", [self.ver("b", {"n": 2})])
        s.close()
        s2 = Storage(self.path)
        self.assertEqual(s2.get("k")[0]["value"], "b")

    def test_torn_write_is_truncated(self):
        s = Storage(self.path)
        s.merge("k", [self.ver("a", {"n": 1})])
        s.close()
        with open(self.path, "ab") as f:
            f.write(b"deadbeef {\"k\":\"zzz\",\"vers\":[{")   # crash mid-write
        s2 = Storage(self.path)
        self.assertEqual(s2.keys(), ["k"])
        s2.merge("j", [self.ver("c", {"n": 1})])               # log still usable
        s2.close()
        self.assertEqual(sorted(Storage(self.path).keys()), ["j", "k"])

    def test_corrupt_crc_stops_replay(self):
        s = Storage(self.path)
        s.merge("k", [self.ver("a", {"n": 1})])
        s.close()
        raw = open(self.path, "rb").read().replace(b'"a"', b'"X"')
        open(self.path, "wb").write(raw)
        self.assertEqual(Storage(self.path).keys(), [])

    def test_compaction_preserves_state(self):
        s = Storage(self.path)
        for i in range(50):
            s.merge("k", [self.ver(i, {"n": i + 1})])
        s.compact()
        self.assertEqual(len(open(self.path, "rb").readlines()), 1)
        s.close()
        self.assertEqual(Storage(self.path).get("k")[0]["value"], 49)


if __name__ == "__main__":
    unittest.main()
