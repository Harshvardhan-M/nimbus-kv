"""Vector clocks: track causality so we can tell 'newer' from 'concurrent'.

A clock is a dict {node_id: counter}. Version A happened-before B if every
counter in A is <= the matching counter in B. If neither dominates, the writes
were concurrent and BOTH are kept as siblings (nothing is silently lost).
"""


def increment(vc, node):
    out = dict(vc or {})
    out[node] = out.get(node, 0) + 1
    return out


def merge(*vcs):
    out = {}
    for vc in vcs:
        for k, v in (vc or {}).items():
            out[k] = max(out.get(k, 0), v)
    return out


def compare(a, b):
    """Return 'equal', 'before' (a<b), 'after' (a>b) or 'concurrent'."""
    a_le_b = all(v <= b.get(k, 0) for k, v in a.items())
    b_le_a = all(v <= a.get(k, 0) for k, v in b.items())
    if a_le_b and b_le_a:
        return "equal"
    if a_le_b:
        return "before"
    if b_le_a:
        return "after"
    return "concurrent"


def reconcile(versions):
    """Drop versions that are dominated by another one; dedupe equal clocks.

    Each version is {"value": ..., "vc": {...}, "ts": float}. A value of None
    is a tombstone (deleted).
    """
    out = []
    for v in versions:
        if any(o is not v and compare(v["vc"], o["vc"]) == "before" for o in versions):
            continue
        if any(compare(v["vc"], o["vc"]) == "equal" for o in out):
            continue
        out.append(v)
    return sorted(out, key=lambda x: (x["ts"], json_key(x["vc"])))


def json_key(vc):
    return sorted(vc.items())


def signature(versions):
    """Order-independent fingerprint of a version list (used by read repair)."""
    return tuple(sorted(str(json_key(v["vc"])) for v in versions))
