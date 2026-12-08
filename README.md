# distributed-kv-cluster

A Raft-replicated key-value store on top of an LSM-tree storage engine,
written in pure Python (3.11+, zero dependencies) with a fully
deterministic simulation harness: no sockets, no threads, no
wall-clock sleeps. Time advances in explicit ticks, every source of
randomness is seeded, and partitions / packet loss / delays / crashes
are injected programmatically — so a failing scenario replays exactly,
every time.

It is a systems-integration project: consensus, storage, client
semantics and fault injection are all implemented for real (real WAL
files with CRC + fsync, real SSTables on disk, real Raft safety
rules), but the transport is a simulator. That makes it a good
vehicle for studying, testing and teaching distributed-systems
behavior, and a poor substitute for a production database (see the
honest comparison with etcd below).

## Quick start

```bash
git clone <this-repo>
cd distributed-kv-cluster
python3 examples/demo.py
```

Output (deterministic — identical on every run):

```
leader elected: n3 (term 1)
put greeting=hello, cas counter 1->2: True
get greeting -> 'hello'
get counter  -> '2'
killed leader n3; new leader: n2 (term 2)
get greeting after failover -> 'hello'
after 12 more puts: leader snapshot_index=16, snapshots_taken=2, log_length=1
members after add: ['n1', 'n2', 'n3', 'n4']
members after remove: ['n1', 'n2', 'n3']
get bulk-11 -> 'value-11'
health: leader=n2 term=2 healthy=True tick=88
  n1: role=follower term=2 commit=21 applied=21 kv_size=14
  n2: role=leader term=2 commit=21 applied=21 kv_size=14
  n3: role=follower term=2 commit=21 applied=21 kv_size=14
  n4: role=follower term=2 commit=19 applied=19 kv_size=14
```

Using it as a library:

```python
from dkv_cluster import Cluster

cluster = Cluster(["n1", "n2", "n3"], data_dir="./data", seed=42)
cluster.wait_for_leader()

client = cluster.client("my-client")
client.put("color", "blue")
assert client.get("color") == "blue"          # linearizable read
assert client.cas("color", "blue", "green")   # compare-and-swap
client.delete("color")

cluster.kill(cluster.leader().node_id)        # crash the leader
cluster.wait_for_leader()                     # a new one is elected
print(cluster.health_report()["healthy"])     # observability
```

Run the test suite:

```bash
python3 -m unittest discover -s tests -v
```

## Architecture

```
                          ClusterClient
                     put / get / delete / cas
                  (client_id, seq) dedup, retries,
                  leader redirect, read-index reads
                                |
                                v
        +---------------------------------------------------+
        |                    Cluster                        |
        |  SimClock (ticks)   SimulatedNetwork (seeded)     |
        |  kill / restart / partition / heal / drop / delay |
        +---------------------------------------------------+
             |                |                |
             v                v                v
        +----------+     +----------+     +----------+
        | RaftNode |<--->| RaftNode |<--->| RaftNode |   ... n nodes
        | n1       | RPC | n2       | RPC | n3       |
        +----------+     +----------+     +----------+
        |  Raft: terms, Pre-Vote elections, log         |
        |  replication, commit, snapshots, joint-       |
        |  consensus membership                         |
        +-----------------------------------------------+
        |  KVStateMachine: apply in log order,          |
        |  exactly-once client session table            |
        +-----------------------------------------------+
        |  LSMStore: WAL (CRC+fsync) -> MemTable ->     |
        |  SSTables -> compaction (tombstone purge)     |
        +-----------------------------------------------+
             |                |                |
             v                v                v
        data/n1/         data/n2/         data/n3/
        meta.json        meta.json        meta.json
        raft_log.log     raft_log.log     raft_log.log
        snapshot.json    snapshot.json    snapshot.json
        wal.log          wal.log          wal.log
        sst-*.json       sst-*.json       sst-*.json
```

Data flow for a write: the client sends the command to the leader;
the leader appends it to its durable Raft log and replicates it with
AppendEntries; once a majority (of both configurations, during a
membership change) holds the entry and it is from the leader's term,
the leader advances the commit index; every node applies committed
entries in order to its state machine, which writes through the LSM
(WAL first, then MemTable, flushing to SSTables over time). The
client is answered only after the entry is applied on the leader, and
retries reuse the same `(client_id, seq)` so a write is applied
exactly once even across failovers.

Reads use the read-index protocol: the leader records its commit
index, confirms leadership with a heartbeat round acknowledged by a
majority, waits until its state machine has applied up to that index,
then answers from local state. A leader cut off in a minority
partition can never collect those acknowledgements, so it cannot
serve linearizable reads — the client times out instead of seeing
stale data.

## Feature matrix

| Area | Feature | Status |
|---|---|---|
| Consensus | Leader election with terms, single vote per term, log up-to-date restriction | ✅ |
| Consensus | Pre-Vote (partitioned nodes cannot inflate terms or disrupt leaders) | ✅ |
| Consensus | Log replication: consistency check, conflict hints, truncation | ✅ |
| Consensus | Commit advancement (majority + current-term rule, leader no-op) | ✅ |
| Consensus | Snapshots: state-machine snapshot, log compaction, InstallSnapshot to lagging followers | ✅ |
| Consensus | Membership change: single-server add/remove via joint consensus, learner catch-up | ✅ |
| Storage | WAL with per-record CRC and fsync; torn-tail tolerant replay | ✅ |
| Storage | MemTable with threshold flush to immutable SSTables | ✅ |
| Storage | Compaction merging all SSTables, tombstones physically purged | ✅ |
| Storage | Crash recovery: manifest + SSTables + WAL replay; durable term/vote/log/snapshot | ✅ |
| Client | `put` / `get` / `delete` / `cas` | ✅ |
| Client | Linearizable reads via read-index | ✅ |
| Client | Exactly-once writes via `(client_id, seq)` dedup table (persisted + snapshotted) | ✅ |
| Client | Leader discovery, redirect and retry across failovers | ✅ |
| Simulation | Seeded clock + network: delay, packet loss, partitions | ✅ |
| Simulation | Crash/restart faults, full-cluster restart from disk | ✅ |
| Observability | Per-node status (term, role, commit/apply, log length, snapshot index) | ✅ |
| Observability | Cluster health report (leader, lag per node, network counters, healthy flag) | ✅ |
| — | MVCC / historical reads, watches, leases, auth, TLS, real networking | ❌ (see roadmap) |

## Design notes

**Raft safety rules that are actually enforced** (and tested):
a candidate whose log is behind a voter's cannot get that vote
(election restriction); a leader only advances commit for entries of
its own term, committing older entries indirectly through its no-op;
followers reject AppendEntries whose `prev_log_index/term` do not
match and report a conflict hint so the leader backs up quickly;
conflicting suffixes are truncated; Pre-Vote keeps a partitioned
node's term frozen so healing a partition does not dethrone a healthy
leader.

**Membership changes** follow the paper's joint-consensus scheme,
restricted to single-server changes with at most one change in
flight. Adding a server first replicates the log to it as a
non-voting learner; only once it is caught up does the leader append
the `C_old,new` entry. During the joint phase every election and
commit needs a majority of the old set *and* of the new set. When
`C_old,new` commits, the leader appends `C_new`; when that commits,
the change is complete (and a removed leader steps down). Removal
then decommissions the old process.

**Snapshots** capture the full state-machine contents (including the
client dedup table, so exactly-once survives snapshotting), record
the last included index/term and the configuration, and discard the
covered log prefix. A follower whose next index has fallen behind
the leader's snapshot point is repaired with InstallSnapshot instead
of log entries.

**LSM details**: WAL records are `crc32 + JSON` lines; replay stops
at the first record whose CRC fails. MemTable flushes write sorted
SSTables (JSON) and truncate the WAL. Compaction is a full merge —
simple and correct for a teaching-scale engine; it physically drops
tombstones because the merge covers the entire key space. Raft's own
durable state (term, vote, log, snapshot point, commit/apply
watermarks) is persisted separately with the same CRC framing for the
log.

**Determinism**: node election timeouts come from per-node seeded
RNGs, network delay/loss from a seeded RNG, and message delivery
order is a deterministic priority queue. The same seed and the same
sequence of API calls always produce the same ticks, the same
leaders and the same results — which is why the demo output above
can be quoted verbatim and the random-fault test is stable in CI.

## Honest comparison with etcd

etcd is a production-grade, battle-tested distributed key-value store
written in Go; this project is a deterministic simulation of the same
core ideas in Python. They are not competitors.

| Aspect | etcd | distributed-kv-cluster |
|---|---|---|
| Purpose | Production coordination store (Kubernetes' backing store) | Studying / testing Raft + LSM behavior deterministically |
| Language / runtime | Go, compiled, real sockets, goroutine concurrency | Python 3.11+, single-threaded tick simulation |
| Consensus | Raft (production-hardened, pipelined, batched) | Raft with Pre-Vote, joint consensus, snapshots — same safety rules, no pipelining optimizations |
| Storage | bbolt (B+ tree) with MVCC, revisions, compaction by revision | LSM: WAL + MemTable + SSTables, latest-value only, full-merge compaction |
| Data model | MVCC: historical reads, watch streams, leases with TTL, transactions | Single-version KV: put/get/delete/CAS, no watches or leases |
| Client API | gRPC, auth (RBAC), TLS, multiple endpoints | In-process Python client, linearizable reads, exactly-once retries |
| Scale / performance | Designed for thousands of writes/sec per cluster in production | Simulation throughput only (see benchmarks); bounded by fsync-per-write and Python |
| Fault testing | Jepsen-tested, chaos tooling, years of production incidents | Seeded fault injection in the test suite; no production track record |
| Operations | Metrics, tracing, defrag, disaster recovery tooling, docs | Health report dict; no metrics exporters or ops tooling |

What this project *does* offer that etcd does not: every run is
bit-for-bit reproducible, faults are injected from a seed in-process,
and the whole system is under 1,800 lines of readable Python you can
step through with a debugger. Use etcd to run infrastructure; use this to
understand and experiment with the algorithms inside it.

## Performance benchmarks

Measured with `python3 examples/benchmark.py` on Python 3.12.3,
Linux x86_64 (this project's CI-style sandbox). Simulation-tick
numbers are deterministic for the fixed seeds; wall-clock throughput
varies by machine and is dominated by fsync-per-write durability.

```
throughput nodes=3 puts=300 puts/sec=84.0 ticks/put=2.00 gets=150 gets/sec=5484.1
throughput nodes=5 puts=300 puts/sec=44.3 ticks/put=2.00 gets=150 gets/sec=2892.2
election-recovery old=n3 new=n2 steps_to_new_leader=18 steps_to_readable=18
snapshot-recovery lagging=n1 snapshots_installed=1 steps_to_converge=3
```

Reading the numbers:

- **2.00 ticks/put** at both 3 and 5 nodes: one tick for the
  AppendEntries round trip to reach a majority, one for the commit
  broadcast to make the result visible. This is the deterministic
  latency floor of the simulation with 1-tick base delay.
- **Election recovery in 18 ticks**: after the leader is killed, the
  fastest follower's election timer (10–20 ticks) fires, a Pre-Vote
  round and a vote round complete, and the new leader's no-op commits
  — at which point linearizable reads work again (also 18 ticks in
  this run).
- **Snapshot recovery in 3 ticks** after healing: the leader's next
  heartbeat discovers the follower is behind its snapshot point,
  InstallSnapshot lands, and the follower converges.
- Wall-clock puts/sec is intentionally not optimized: every applied
  write fsyncs the WAL and persists Raft metadata, and the LSM keeps
  SSTable contents cached in memory. Treat it as a correctness-first
  baseline, not a performance claim.

The test suite also contains a throughput smoke test
(`tests/test_random_faults.py::TestThroughputSmoke`) that prints its
measured ops on every run.

## Testing

```bash
python3 -m unittest discover -s tests -v
```

33 tests across 7 files, all standard-library `unittest`:

| File | Covers |
|---|---|
| `tests/test_lsm.py` | Put/get/delete, SSTable flush, compaction tombstone purge, WAL replay after crash, torn WAL tail, snapshot install |
| `tests/test_client_ops.py` | CRUD + CAS semantics, replication to all nodes, multi-client, exactly-once CAS across failover, dedup table |
| `tests/test_raft_election.py` | Single leader, committed writes survive leader crash (repeatedly), stale candidate cannot win, vote denial, joint-majority math |
| `tests/test_partitions.py` | Minority cannot write or linear-read, majority keeps working, heal truncates minority writes, packet loss + delay progress |
| `tests/test_snapshot_membership.py` | Snapshot log compaction, lagging follower repaired by InstallSnapshot, add member (catches up, votes), remove member (cluster stays up), single-server-step guard |
| `tests/test_persistence.py` | Node restart recovers log + data, full-cluster restart, durable term |
| `tests/test_random_faults.py` | Seeded chaos (partitions/kills/restarts/loss/delay) with final consistency + no lost acked writes; throughput smoke |

## Roadmap

- [ ] Lease-based reads as an alternative to read-index (with clock-skew caveats documented)
- [ ] Batched client writes and AppendEntries pipelining to cut ticks/op
- [ ] Leveled/tiered compaction instead of full-merge, plus bloom filters per SSTable
- [ ] Multi-key transactions (compare-and-swap across keys via a single log entry)
- [ ] Watch-style change notifications from the apply loop
- [ ] A real socket transport behind the same node interface, keeping the simulator for tests
- [ ] Linearizability checker (history recording + Wing-style verification) in the chaos test
- [ ] Metrics export (Prometheus text format) from the health report

## Limitations

- Single-threaded simulation: no real concurrency bugs can be
  reproduced, only protocol-level interleavings.
- Keys and values are strings; there is no range scan API (the LSM
  keeps data sorted internally, so one could be added).
- SSTables are JSON files cached in memory — fine for study, not for
  large datasets.
- Membership changes are single-server steps only, one at a time.
- No authentication, encryption or multi-tenancy; the client API is
  in-process.

## License

MIT — see [LICENSE](LICENSE).
