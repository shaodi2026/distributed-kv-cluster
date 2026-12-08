# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
