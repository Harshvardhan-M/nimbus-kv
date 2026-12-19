# Nimbus-KV

A small **Dynamo-style distributed key-value store** in pure Python (standard library only, ~700 lines).
Data is partitioned with consistent hashing, replicated across N nodes, and stays available when
nodes crash. Built to learn and demonstrate the core ideas behind systems like Amazon DynamoDB.

```
                    client (auto-failover across nodes)
                                  |
              any node can coordinate any request (no leader)
                                  v
   +-------------------------------------------------------------+
   |  Coordinator: hash key -> ring -> preference list (N nodes) |
   |     PUT: send to N replicas, succeed after W acks           |
   |     GET: ask N replicas, succeed after R replies,           |
   |          reconcile w/ vector clocks, read-repair stale ones |
   +-------------------------------------------------------------+
        |  n1  |  n2  |  n3  |  n4  |  n5      (consistent-hash ring, 64 vnodes each)
        each node: in-memory map + CRC-checked write-ahead log + hint queue
```

## Features
| Concept | Where | What it does |
|---|---|---|
| Consistent hashing + virtual nodes | `ring.py` | Even load; adding a node moves only ~1/N of keys |
| Tunable quorums (N, R, W) | `node.py` | R+W>N gives read-your-writes; lower W/R trades consistency for latency |
| Vector clocks | `vclock.py` | Detect concurrent writes; keep both as siblings instead of silently losing one |
| Sloppy quorum + hinted handoff | `node.py` | Writes succeed during a node outage; data is delivered when the node returns |
| Read repair | `node.py` | Stale/missing replicas are fixed on read |
| Failure detector | `node.py` | Heartbeat pings mark peers up/down |
| Write-ahead log + crash recovery | `storage.py` | CRC32 per record, torn-write detection, atomic compaction |
| Tombstone deletes | `node.py` | Deletes replicate like writes |

## Run it
```bash
python -m unittest discover -s tests -v   # 19 tests: unit + multi-node fault-injection
python scripts/chaos_demo.py              # 5 real processes, kill -9 one, watch it heal
python scripts/bench.py                   # throughput / latency
```
Manual cluster:
```bash
P="n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003"
for i in 1 2 3; do python -m nimbus.node --id n$i --port 700$i --peers $P --data /tmp/n$i & done
curl -X PUT localhost:7001/kv/hello -d '{"value":"world","context":{}}'
curl localhost:7002/kv/hello
curl localhost:7003/metrics
```

## What the tests prove
- A node can be killed and every read AND write still succeeds
- Writes made during an outage reach the recovered node via hinted handoff
- Full-cluster restart loses nothing (WAL replay); a torn/corrupt log tail is detected and truncated
- Concurrent writes from different coordinators surface as siblings and can be merged
- A deleted replica is repaired by a read
- With no quorum, writes fail loudly (503) instead of silently losing data
- Ring: balanced load, minimal key movement, keys only move *to* a newly added node

## Measured (5 local processes, one laptop-class sandbox, N=3 R=2 W=2, 16 client threads)
PUT ~580 ops/s (p50 14 ms, p99 32 ms) | GET ~640 ops/s (p50 12 ms, p99 23 ms).
Re-run `scripts/bench.py` on your machine and use YOUR numbers. They are bounded by Python + HTTP
overhead, not by the algorithms.

## Known limitations (deliberate scope cuts, and what I would do next)
- **Static membership**: node list is fixed at startup. Next: gossip protocol for join/leave and key rebalancing.
- **No anti-entropy**: replicas only converge via reads and hints. Next: Merkle-tree comparison between replicas.
- **Tombstones never garbage-collected.**
- **Failure detector is a simple ping**, not phi-accrual; it can flap under load.
- **HTTP/JSON transport** for clarity; a binary protocol over persistent connections would be much faster.
- Vector clocks grow with the number of coordinators (Dynamo truncates them).
- No authentication/TLS.
