# distributed-kv-cluster

**A deterministic, tick-based Raft + LSM key-value simulator for teaching and testing distributed-systems behavior — every run replays exactly, faults are injected from a seed, and safety invariants are machine-checked.**

It implements Raft consensus (Pre-Vote elections, log replication, snapshots, joint-consensus membership), an LSM storage engine (CRC-framed WAL, MemTable, SSTables, compaction), and a linearizable client in pure Python (3.11+, zero dependencies), with no sockets, no threads and no wall-clock sleeps anywhere in the protocol. Version 2.0.0 adds TTL leases, atomic batches, prefix scans, a watch/change feed, per-node metrics, an invariant checker with an independent replay model, a declarative chaos runner, and JSON backup/restore.

This is deliberately **not a production database**: the transport is a simulator by design, so that failing scenarios replay bit-for-bit. Use etcd or Redis to run infrastructure; use this to understand, teach and experiment with the algorithms inside them (see the honest comparison below).

## Quick start (3 steps)

```bash
git clone <this-repo> && cd distributed-kv-cluster
python3 examples/demo.py                      # 1. watch it work
PYTHONPATH=. python3 -m unittest discover -s tests   # 2. run the 179-test suite
PYTHONPATH=. python3 benchmarks/bench.py      # 3. reproduce the benchmark numbers
```

Demo output (deterministic — identical on every run):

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
-- v2 features --
ttl: get session -> 'token-123'
ttl: get session after 25 ticks -> None
batch_get -> {'user:1': 'amy', 'user:2': 'bob', 'user:9': None}
scan user: limit=2 -> [('user:1', 'amy'), ('user:2', 'bob')]
watch user: -> r21 put user:4=dee, r22 delete user:2=None
metrics totals: puts=51 gets=7 batches=2 expirations=3 scans=1 watch_polls=2
invariants ok=True (applied_state_equals_replay=True, commit_bounds=True, commit_monotonic=True, log_matching=True, single_leader_per_term=True)
chaos: actions=4 ops_ok=2 ops_failed=0 invariants_ok=True converged=True
get chaos-key -> 'survived'
backup/restore: revision=23 keys=18 restored_match=True
restored get greeting -> 'hello'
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
client.put("session", "token", ttl_ticks=100) # TTL lease (ticks)
client.batch_put({"a": "1", "b": "2"})        # atomic batch, one log entry
print(client.scan("a"))                        # linearizable prefix scan

watcher = client.watcher(prefix="user:")      # change feed cursor
client.put("user:1", "amy")
print(watcher.poll())                          # [{'revision': ..., ...}]

cluster.kill(cluster.leader().node_id)        # crash the leader
cluster.wait_for_leader()                     # a new one is elected
print(cluster.check_invariants()["ok"])       # Raft safety, machine-checked
print(cluster.metrics_report()["totals"])     # per-node counters, summed
```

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
| Client | TTL leases: `put(..., ttl_ticks=N)` / `cas(..., ttl_ticks=N)`, replicated expiry | ✅ v2 |
| Client | Atomic `batch_put` (all-or-nothing, one log entry) + linearizable `batch_get` | ✅ v2 |
| Client | Linearizable prefix `scan(prefix, limit)` | ✅ v2 |
| Client | Watch/change feed: `poll_events`, `Watcher` with revision cursor | ✅ v2 |
| Client | Linearizable reads via read-index (get, batch_get, scan, watch) | ✅ |
| Client | Exactly-once writes via `(client_id, seq)` dedup table (persisted + snapshotted) | ✅ |
| Client | Leader discovery, redirect and retry across failovers | ✅ |
| Simulation | Seeded clock + network: delay, packet loss, partitions | ✅ |
| Simulation | Crash/restart faults, full-cluster restart from disk | ✅ |
| Simulation | Declarative chaos runner: scheduled fault plans + workloads + settle | ✅ v2 |
| Safety | Invariant checker: leader-per-term, log matching, commit monotonicity, applied-state-equals-replay | ✅ v2 |
| Observability | Per-node status (term, role, commit/apply, log length, snapshot index, revision) | ✅ |
| Observability | Per-node metrics counters + cluster totals report | ✅ v2 |
| Observability | Cluster health report (leader, lag per node, network counters, healthy flag) | ✅ |
| Operations | JSON backup export + replicated restore into live or fresh clusters | ✅ v2 |
| — | MVCC historical reads, auth/TLS, real networking, multi-key transactions | ❌ (see roadmap) |

## Performance benchmarks

Measured with `PYTHONPATH=. python3 benchmarks/bench.py` on Python 3.12.3, Linux x86_64. Tick numbers are deterministic for the fixed seeds; wall-clock throughput varies by machine and is dominated by fsync-per-write durability. 本机实测 2026-12-10:

```
puts nodes=3 puts=500 ticks=1000 puts/1000ticks=500.0 wall=1.486s puts/sec=336.4
gets nodes=3 gets=500 ticks=1000 ticks/get=2.00 wall=0.048s gets/sec=10435.3
batches batches=50x10 keys=500 ticks=100 ticks/batch=2.00 wall=0.202s keys/sec=2476.8
scan keys=1000 ticks=2 wall=0.007s
watch polls=100 events/poll=100 ticks=200 ticks/poll=2.00 wall=0.012s polls/sec=8602.8
chaos runs=30 ticks=5383 wall=0.490s invariant-check=0.11ms/run
```

Reading the numbers:

- **2.00 ticks per write and per read** on a 3-node cluster: one tick for the AppendEntries round trip to reach a majority, one for the commit broadcast (or the read-index heartbeat confirmation). This is the deterministic latency floor of the simulation with 1-tick base delay.
- **Batches amortize the floor**: 50 batches × 10 keys take the same 2 ticks per batch as a single put (100 ticks total for 500 keys), because a batch is one log entry.
- **Scan and watch polls are read-index reads**: a 1,000-key scan and a 100-event watch poll each complete in 2 ticks; the wall-clock cost is just the local sort/copy.
- **30 seeded chaos runs** (5,383 ticks total, each with invariant checking and a heal-and-converge settle) finish in under half a second of wall time; a full invariant check costs about 0.11 ms per run at this scale.
- Wall-clock puts/sec is intentionally not optimized: every applied write fsyncs the WAL and persists Raft metadata. Treat it as a correctness-first baseline, not a performance claim.

The v1 benchmark (`examples/benchmark.py`, throughput / election recovery / snapshot recovery) still ships; election recovery takes 18 ticks and snapshot recovery 3 ticks with its fixed seeds.

## Architecture

```
                          ClusterClient
              put / get / delete / cas / batch / scan / watch
              (client_id, seq) dedup, retries, leader redirect,
              read-index reads, TTL stamping
                                |
                                v
        +---------------------------------------------------+
        |                    Cluster                        |
        |  SimClock (ticks)   SimulatedNetwork (seeded)     |
        |  kill / restart / partition / heal / drop / delay |
        |  tick observers (chaos plans, invariant checks)   |
        +---------------------------------------------------+
             |                |                |
             v                v                v
        +----------+     +----------+     +----------+
        | RaftNode |<--->| RaftNode |<--->| RaftNode |   ... n nodes
        | n1       | RPC | n2       | RPC | n3       |
        +----------+     +----------+     +----------+
        |  Raft: terms, Pre-Vote elections, log         |
        |  replication, commit, snapshots, joint-       |
        |  consensus membership, expire-entry           |
        |  generation, read-index serving, metrics      |
        +-----------------------------------------------+
        |  KVStateMachine: apply in log order,          |
        |  exactly-once dedup, TTL leases, atomic       |
        |  batches, revision + change-feed events       |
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

        Side modules (read-only over cluster state):
        invariants.py  safety checker + independent replay model
        chaos.py       declarative fault plans + workloads
        backup.py      JSON export / replicated restore
        metrics.py     per-node counters
```

Data flow for a write: the client stamps the submit tick (and, for TTL writes, the absolute `expire_at` deadline) into the command and sends it to the leader; the leader appends it to its durable Raft log and replicates it with AppendEntries; once a majority (of both configurations, during a membership change) holds the entry and it is from the leader's term, the leader advances the commit index; every node applies committed entries in order to its state machine, which writes through the LSM (WAL first, then MemTable, flushing to SSTables over time). The client is answered only after the entry is applied on the leader, and retries reuse the same `(client_id, seq)` so a write is applied exactly once even across failovers.

Reads use the read-index protocol: the leader records its commit index, confirms leadership with a heartbeat round acknowledged by a majority, waits until its state machine has applied up to that index, then answers from local state. Single gets, multi-key gets, prefix scans and watch polls all share this protocol. A leader cut off in a minority partition can never collect those acknowledgements, so it cannot serve linearizable reads — the client times out instead of seeing stale data.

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

**TTL leases** are absolute tick deadlines stamped into the command
by the client (`expire_at = clock.now + ttl_ticks`), so every replica
applies the identical lease. A key whose deadline has passed is
invisible to reads immediately; the leader additionally appends a
replicated `expire` entry per due lease (tracked so it never
double-appends), and the state machine ignores an expire entry whose
deadline no longer matches the stored lease, so a stale expire can
never delete a fresher write. Apply-time visibility decisions (CAS
comparison, delete's `existed` flag) use the command's stamped tick,
never a node's local clock, so replicas cannot diverge. Leases live
in the LSM under `__ttl__:` keys and therefore survive snapshots,
restarts and backups.

**Batches** are validated twice: the client raises `ValueError`
before sending (empty batch, empty or reserved keys, non-string
values, duplicate keys, bad TTLs), and the state machine re-validates
the log entry and applies nothing on failure — so even a raw
`submit_client` submission cannot half-apply a batch. A valid batch
is a single log entry and bumps the change-feed revision once per
key, events in item order.

**The change feed** assigns a monotonic revision to every affected
key: puts, deletes of visible keys, successful CAS, batch items and
effective expirations each emit one event `{revision, type, key,
value, tick}`. Failed CAS, deletes of missing keys, no-op expirations
and dedup replays emit nothing. The revision counter is persisted in
the LSM (`__meta__:revision`) and travels with snapshots and backups;
the event list is in memory, rebuilt by applying entries, and cleared
when a snapshot or backup is installed. `poll_events` is served
linearizably through read-index, and `Watcher` wraps it with a
cursor.

**The invariant checker** verifies four properties from outside the
protocol: at most one leader per term (including history recorded by
per-tick observation), log matching across overlapping retained
ranges, commit monotonicity and bounds, and applied-state-equals-
replay — each node's visible state and revision must equal an
independent model (in `invariants.py`, re-implemented from the
semantics, including dedup, TTL visibility and restore) replaying
the node's snapshot base plus its applied entries. The test suite
verifies the checker *detects* deliberately corrupted state (tampered
LSM, forged log entry, decreased commit index, forged revision).

**The chaos runner** takes a declarative plan — `(tick, action,
...)` tuples or dicts for kill/restart/partition/isolate/heal/
drop_rate/delay — plus an optional workload of client ops. Actions
are applied from a tick observer, so they land on schedule even
mid-write; ops that cannot complete are recorded as failed, not
fatal. After the plan ends the runner heals the network, restarts
dead nodes, settles until converged, and reports invariant status,
op outcomes, final visible state and metric totals.
`random_fault_plan(seed, ...)` generates deterministic plans; the
test suite runs 30 seeded chaos scenarios and asserts invariants
hold and the cluster converges after healing in every one.

**Backup/restore**: `export_backup` writes the leader's full
state-machine snapshot (user keys plus dedup table, TTL leases and
revision) as JSON (`dkv-backup/1`). Restore is a replicated log
entry, so every node installs the same state in log order; applying
it twice is idempotent. `restore_backup(path, data_dir)` builds a
fresh cluster from a backup; `restore_into` restores into a live
one. Leases are absolute tick deadlines interpreted on the restoring
cluster's clock, and because the dedup table is part of the backup,
a client writing after a restore should continue its sequence or use
a fresh `client_id`.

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
client dedup table, TTL leases and revision, so exactly-once and
leases survive snapshotting), record the last included index/term
and the configuration, and discard the covered log prefix. A
follower whose next index has fallen behind the leader's snapshot
point is repaired with InstallSnapshot instead of log entries.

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
can be quoted verbatim and the random-fault tests are stable in CI.
Nothing in the protocol reads the wall clock; benchmarks use it only
to report throughput.

## Differentiation: etcd, Redis, and this simulator

The `key-value-store` topic on GitHub lists 1,833 repositories
(GitHub API, 2026-12-10), headed by Redis at 77,991 stars. Production
key-value stores are a solved, crowded space; this project does not
compete with them and says so plainly:

| Aspect | etcd | Redis | distributed-kv-cluster |
|---|---|---|---|
| Purpose | Production coordination store (Kubernetes' backing store) | Production in-memory data store / cache | Studying and testing Raft + LSM behavior deterministically |
| Language / runtime | Go, real sockets, goroutine concurrency | C, real sockets, event loop | Python 3.11+, single-threaded tick simulation |
| Consistency | Raft, linearizable by default, MVCC revisions + watch | Single-leader replication, async by default; Cluster mode shards | Raft with Pre-Vote, joint consensus, snapshots; read-index linearizable reads; revision change feed |
| Data model | MVCC KV with leases, transactions, historical reads | Rich types (hashes, sets, streams...), TTL per key | Single-version string KV: put/get/delete/CAS, TTL leases, atomic batches, prefix scans |
| Storage | bbolt (B+ tree) | In-memory + RDB/AOF persistence | LSM: WAL + MemTable + SSTables, full-merge compaction |
| Fault testing | Jepsen-tested, years of production incidents | Extensive test suite, production-hardened | Seeded fault injection + invariant checker with independent replay model, in-process |
| Reproducibility | Real timing: failures are hard to replay exactly | Real timing | Bit-for-bit: same seed + same calls = same ticks, leaders, results |
| Scale | Thousands of writes/sec in production | 100k+ ops/sec in production | Simulation throughput only (see benchmarks); bounded by fsync-per-write and Python |
| Operations | Metrics, tracing, defrag, disaster recovery, auth/TLS | Persistence, replication, Cluster, ACLs, modules | Metrics counters, health report, JSON backup/restore; no auth/TLS, no sockets by design |

What this project offers that etcd and Redis do not: every run is
reproducible to the tick, faults (partitions, packet loss, delays,
crashes) are injected from a seed in-process, Raft safety invariants
are checked against an independent replay model, and the whole
system is about 3,300 lines of readable Python you can step through
with a debugger. It is a teaching and testing simulator, honestly
positioned as such — not a production database.

## FAQ

**Is this production-ready?**
No. There are no sockets, no threads, no auth and no TLS — by
design. It is a deterministic simulator for learning, teaching and
testing consensus/storage behavior. For production coordination use
etcd; for a production cache/data store use Redis.

**Why ticks instead of real time?**
Determinism. A failing scenario replays exactly, tick for tick,
which makes protocol bugs debuggable and tests stable. TTLs are
therefore expressed in ticks (`ttl_ticks`), not seconds.

**Are reads really linearizable?**
Yes — gets, batch gets, scans and watch polls all go through the
read-index protocol: the leader confirms leadership with a majority
heartbeat round and waits until its state machine has applied up to
its commit index before answering. A partitioned minority leader
cannot confirm, so its reads time out instead of returning stale
data.

**What happens to a TTL key if the leader dies before it expires?**
The lease is replicated state (stored in the LSM, included in
snapshots). The new leader sees the same deadline, hides the key
once it passes, and appends the replicated expire entry itself.

**Is `batch_put` atomic if the leader crashes mid-batch?**
Yes. The batch is one log entry: it either commits and applies in
full on every replica, or it never commits. Validation failures
apply nothing at all.

**Can I trust the invariant checker?**
It replays each node's snapshot + applied log through an independent
model implementation and compares visible state and revision, checks
log matching across nodes, leader-per-term history and commit
monotonicity. The test suite includes corruption tests proving it
catches tampered LSM contents, forged log entries, decreased commit
indexes and forged revisions.

**How do I run a chaos test?**
`run_chaos(cluster, plan, workload)` with a declarative plan, or
`random_fault_plan(seed, node_ids)` for a seeded random one. The
report tells you whether invariants held and whether the cluster
converged after healing.

**What are the reserved key prefixes?**
Keys starting with `__dedup__:`, `__ttl__:` or `__meta__:` are
internal (session table, leases, revision). Client writes to them
raise `ValueError`; scans and `kv_items` never expose them.

## Testing

```bash
PYTHONPATH=. python3 -m unittest discover -s tests -v
```

179 tests across 13 files, all standard-library `unittest`:

| File | Covers |
|---|---|
| `tests/test_lsm.py` | Put/get/delete, SSTable flush, compaction tombstone purge, WAL replay after crash, torn WAL tail, snapshot install |
| `tests/test_client_ops.py` | CRUD + CAS semantics, replication to all nodes, multi-client, exactly-once CAS across failover, dedup table |
| `tests/test_raft_election.py` | Single leader, committed writes survive leader crash (repeatedly), stale candidate cannot win, vote denial, joint-majority math |
| `tests/test_partitions.py` | Minority cannot write or linear-read, majority keeps working, heal truncates minority writes, packet loss + delay progress |
| `tests/test_snapshot_membership.py` | Snapshot log compaction, lagging follower repaired by InstallSnapshot, add member (catches up, votes), remove member (cluster stays up), single-server-step guard |
| `tests/test_persistence.py` | Node restart recovers log + data, full-cluster restart, durable term |
| `tests/test_random_faults.py` | Seeded chaos (partitions/kills/restarts/loss/delay) with final consistency + no lost acked writes; throughput smoke |
| `tests/test_ttl.py` | TTL visibility/expiry, lease clearing and replacement, CAS-on-expired, replication, failover and snapshot survival, stale-expire safety, randomized TTL-vs-reference-model (5 seeds × 60 ops) |
| `tests/test_batch_scan.py` | Batch forms, single-log-entry atomicity, all-or-nothing validation (client and raw paths), batch_get, scan ordering/prefix/limit, failover reads |
| `tests/test_watch.py` | Event fields, revision accounting (failed CAS / missing delete / dedup emit nothing), key/prefix filters, Watcher cursors, failover and snapshot survival, event stream equals an independently built reference |
| `tests/test_metrics_invariants.py` | Every counter increments correctly, dedup replays count nothing, metrics report totals, invariant checker passes healthy/failover/partition scenarios and detects tampered LSM, forged log entries, commit decrease, revision forgery |
| `tests/test_chaos_backup.py` | Chaos plans applied at the right ticks, failed ops recorded, 30 seeded chaos runs (invariants + convergence), backup format, restore round-trip on a random workload, restore-into-live, idempotent restore, TTL lease survival |
| `tests/test_v2_units.py` | Version/exports, client validation, state-machine snapshot/restore units, single-node cluster TTL/batch/watch/backup, convenience APIs |

## Roadmap

- [ ] Lease-based reads as an alternative to read-index (with clock-skew caveats documented)
- [ ] AppendEntries pipelining to cut ticks/op under load
- [ ] Leveled/tiered compaction instead of full-merge, plus bloom filters per SSTable
- [ ] Multi-key transactions (compare-and-swap across keys via a single log entry)
- [ ] MVCC historical reads at a past revision (the revision counter is already persisted)
- [ ] A real socket transport behind the same node interface, keeping the simulator for tests
- [ ] Linearizability checker (history recording + Wing-style verification) in the chaos runner
- [ ] Metrics export (Prometheus text format) from the metrics report

## Limitations

- Single-threaded simulation: no real concurrency bugs can be
  reproduced, only protocol-level interleavings.
- Keys and values are strings; there is no binary value support and
  no multi-key transaction API (batches are write-only).
- The change feed's event list is in memory: a node that installs a
  snapshot or restarts keeps the revision counter but not pre-restart
  events, so watch polls are served from the leader's applied
  history since its last snapshot install.
- SSTables are JSON files cached in memory — fine for study, not for
  large datasets.
- Membership changes are single-server steps only, one at a time.
- No authentication, encryption or multi-tenancy; the client API is
  in-process.

## License

MIT — see [LICENSE](LICENSE).
