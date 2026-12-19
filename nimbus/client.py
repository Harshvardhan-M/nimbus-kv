"""Client with automatic failover across nodes."""
import urllib.parse
from .util import http_json


class NimbusError(Exception):
    pass


class Client:
    def __init__(self, seeds, timeout=3.0):
        self.seeds = list(seeds)          # [(host, port), ...]
        self.timeout = timeout
        self._rr = 0

    def _request(self, method, key, body=None):
        path = "/kv/" + urllib.parse.quote(key, safe="")
        last = None
        for i in range(len(self.seeds)):
            host, port = self.seeds[(self._rr + i) % len(self.seeds)]
            try:
                status, obj = http_json(host, port, method, path, body, self.timeout)
            except OSError as e:
                last = e
                continue
            if status == 200:
                self._rr = (self._rr + i + 1) % len(self.seeds)
                return obj
            last = NimbusError(f"{status}: {obj}")
            if status == 400:
                raise last
        raise NimbusError(f"all nodes failed; last error: {last}")

    def get_all(self, key):
        """Return (list_of_sibling_values, context)."""
        r = self._request("GET", key)
        return [v["value"] for v in r["versions"]], r["context"]

    def get(self, key, default=None):
        """Single value; if siblings exist, last-write-wins by timestamp."""
        r = self._request("GET", key)
        if not r["found"]:
            return default
        return max(r["versions"], key=lambda v: v["ts"])["value"]

    def put(self, key, value, context=None, read_first=True):
        if context is None and read_first:
            context = self._request("GET", key)["context"]
        return self._request("PUT", key, {"value": value, "context": context or {}})

    def delete(self, key):
        ctx = self._request("GET", key)["context"]
        return self._request("DELETE", key, {"context": ctx})
