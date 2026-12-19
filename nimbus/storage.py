"""Durable local storage: in-memory map + append-only write-ahead log (WAL).

Every update is appended to the log as `<crc32> <json>\\n` BEFORE it is
visible. On restart the log is replayed; a torn/corrupt tail (crash mid-write)
is detected via the CRC and truncated. Compaction rewrites the log with only
the current state (write temp file -> fsync -> atomic rename).
"""
import json
import os
import threading
import zlib

from . import vclock


class Storage:
    def __init__(self, path, fsync=False, compact_after=20000):
        self.path = path
        self.fsync = fsync
        self.compact_after = compact_after
        self.data = {}          # key -> list of sibling versions
        self.lock = threading.RLock()
        self._log_entries = 0
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self._recover()
        self._f = open(path, "ab")

    # ---- recovery -------------------------------------------------------
    def _recover(self):
        if not os.path.exists(self.path):
            return
        good_bytes = 0
        with open(self.path, "rb") as f:
            for line in f:
                if not line.endswith(b"\n"):
                    break  # torn write
                crc, _, payload = line[:-1].partition(b" ")
                try:
                    if int(crc, 16) != zlib.crc32(payload):
                        break
                    rec = json.loads(payload)
                except ValueError:
                    break
                self._apply_record(rec)
                good_bytes += len(line)
                self._log_entries += 1
        if good_bytes != os.path.getsize(self.path):
            with open(self.path, "r+b") as f:
                f.truncate(good_bytes)

    def _apply_record(self, rec):
        if rec["vers"]:
            self.data[rec["k"]] = rec["vers"]
        else:
            self.data.pop(rec["k"], None)

    def _append(self, key, versions):
        payload = json.dumps({"k": key, "vers": versions}, separators=(",", ":")).encode()
        self._f.write(b"%08x %s\n" % (zlib.crc32(payload), payload))
        self._f.flush()
        if self.fsync:
            os.fsync(self._f.fileno())
        self._log_entries += 1

    # ---- API ------------------------------------------------------------
    def get(self, key):
        with self.lock:
            return list(self.data.get(key, []))

    def merge(self, key, incoming):
        """Merge incoming versions with what we have; persist if changed."""
        with self.lock:
            current = self.data.get(key, [])
            merged = vclock.reconcile(current + list(incoming))
            if vclock.signature(merged) == vclock.signature(current):
                return merged
            self._append(key, merged)
            self.data[key] = merged
            if self._log_entries > self.compact_after and self._log_entries > 4 * len(self.data):
                self.compact()
            return merged

    def drop(self, key):
        with self.lock:
            if key in self.data:
                self._append(key, [])
                del self.data[key]

    def keys(self):
        with self.lock:
            return list(self.data.keys())

    def compact(self):
        with self.lock:
            tmp = self.path + ".tmp"
            with open(tmp, "wb") as f:
                for k, vers in self.data.items():
                    payload = json.dumps({"k": k, "vers": vers}, separators=(",", ":")).encode()
                    f.write(b"%08x %s\n" % (zlib.crc32(payload), payload))
                f.flush()
                os.fsync(f.fileno())
            self._f.close()
            os.replace(tmp, self.path)
            self._f = open(self.path, "ab")
            self._log_entries = len(self.data)

    def close(self):
        with self.lock:
            self._f.close()
