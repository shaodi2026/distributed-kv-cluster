# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [2.0.0] - 2026-12-10

### Added

- TTL leases: `put`/`cas` accept `ttl_ticks`; the client stamps an
  absolute `expire_at` deadline into the command, leases are stored
  in the LSM (`__ttl__:` keys) so they survive snapshots, restarts
  and backups, expired keys are invisible to all reads, and the
  leader replicates `expire` entries that can never delete a
  fresher write.
- Atomic batches: `batch_put` (dict, pairs, or pairs with TTL) as a
  single log entry with all-or-nothing validation on both the
  client and the state machine; linearizable `batch_get` via a
  generalized read-index (`start_read_multi`).
- Linearizable prefix scans: `scan(prefix, limit)` served through
  read-index, excluding expired and internal keys.
- Watch/change feed: a persisted monotonic revision, one event per
  affected key (put/delete/cas/batch_put/expire), linearizable
  `poll_events` and a `Watcher` cursor object.
- Metrics: per-node counters (`dkv_cluster/metrics.py`) for writes,
  reads, CAS outcomes, batches, expirations, elections, snapshots,
  replicated entries/bytes, scans and watch polls, plus
  `Cluster.metrics_report()`; `RaftNode.status()` gains `revision`.
- Invariant checker (`dkv_cluster/invariants.py`): single leader
  per term including observed history, log matching, commit
  monotonicity and bounds, and applied-state-equals-replay against
  an independent model implementation; `Cluster.check_invariants()`.
- Chaos runner (`dkv_cluster/chaos.py`): declarative fault plans
  (kill/restart/partition/isolate/heal/drop_rate/delay) plus
  workloads, per-tick invariant observation, heal-and-settle, and
  `random_fault_plan` for seeded plans.
- Backup/restore (`dkv_cluster/backup.py`): JSON `dkv-backup/1`
  export of the full state (keys, dedup table, leases, revision)
  and restore as an idempotent replicated log entry, into live or
  fresh clusters.
- `benchmarks/bench.py` (seeded tick benchmarks), `llms.txt`, and
  `ci/tests.yml`; demo extended with v2 feature sections.
- Test suite grown from 33 to 179 tests, including randomized
  TTL-vs-reference-model checks, a watch event-stream reference
  test, 30 seeded chaos runs asserting invariants and convergence,
  corruption-detection tests for the invariant checker, and a
  backup/restore round-trip on a random workload.

### Changed

- `KVStateMachine.get`/`kv_items` accept an optional `now` for TTL
  visibility; `Cluster.converged`, read serving and node status pass
  the cluster clock. Existing public APIs and all 33 v1 tests are
  preserved unmodified.
- Package version bumped to 2.0.0; new public exports:
  `InvariantChecker`, `check_invariants`, `run_chaos`,
  `random_fault_plan`, `export_backup`, `restore_backup`,
  `restore_into`, `load_backup`, `Watcher`, `Metrics`,
  `KVStateMachine`.

## [0.1.0] - 2026-12-08

### Added

- Raft consensus with Pre-Vote leader election, log replication with
  consistency checks and conflict truncation, and commit advancement
  under the current-term rule.
- State-machine snapshots with log compaction and snapshot install for
  lagging followers.
- Single-server membership changes via joint consensus
  (`C_old,new` majorities), including learner catch-up before a new
  server joins the configuration.
- LSM storage engine: CRC-framed WAL with fsync, MemTable, SSTable
  flush, full compaction with tombstone purge, and crash recovery by
  WAL replay (torn tails ignored).
- Linearizable client: `put` / `get` / `delete` / `cas`, read-index
  linearizable reads, `(client_id, seq)` exactly-once deduplication,
  and leader redirect with retries across failovers.
- Deterministic simulation harness: seeded simulated clock and
  network with message delay, packet-loss and partition injection;
  crash/restart faults; per-node status snapshots and a cluster
  health report.
- Test suite covering client operations, election safety, partitions,
  snapshots, membership changes, persistence, seeded random fault
  injection, and a throughput smoke test.
- `examples/demo.py` end-to-end walkthrough and
  `examples/benchmark.py` for reproducible measurements.
