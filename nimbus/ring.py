"""Consistent hashing ring with virtual nodes.

Keys and nodes are hashed onto a 64-bit circle. A key belongs to the first
node clockwise from its hash. Virtual nodes (many points per physical node)
smooth out the load, and adding/removing a node only moves ~1/N of the keys.
"""
import bisect
import hashlib


def _hash(s):
    return int.from_bytes(hashlib.md5(s.encode()).digest()[:8], "big")


class Ring:
    def __init__(self, vnodes=64):
        self.vnodes = vnodes
        self._points = []   # sorted hashes
        self._owner = {}    # hash -> node id
        self.nodes = set()

    def add(self, node):
        if node in self.nodes:
            return
        self.nodes.add(node)
        for i in range(self.vnodes):
            h = _hash(f"{node}#{i}")
            self._owner[h] = node
            bisect.insort(self._points, h)

    def remove(self, node):
        if node not in self.nodes:
            return
        self.nodes.discard(node)
        for i in range(self.vnodes):
            h = _hash(f"{node}#{i}")
            self._owner.pop(h, None)
            idx = bisect.bisect_left(self._points, h)
            if idx < len(self._points) and self._points[idx] == h:
                self._points.pop(idx)

    def preference_list(self, key, n):
        """First n DISTINCT physical nodes clockwise from the key's position."""
        if not self._points:
            return []
        n = min(n, len(self.nodes))
        i = bisect.bisect(self._points, _hash(key))
        out = []
        while len(out) < n:
            node = self._owner[self._points[i % len(self._points)]]
            if node not in out:
                out.append(node)
            i += 1
        return out
