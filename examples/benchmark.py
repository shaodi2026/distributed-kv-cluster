"""Measured benchmarks for the README performance section.

Run from the repository root:

    python3 examples/benchmark.py

Simulation-tick numbers are deterministic (fixed seeds); wall-clock
throughput depends on the machine, as with any benchmark.
"""

import os
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dkv_cluster import Cluster  # noqa: E402


def bench_throughput(n_nodes: int, n_puts: int, n_gets: int) -> dict:
    with tempfile.TemporaryDirectory() as data_dir:
        ids = [f"n{i + 1}" for i in range(n_nodes)]
        cluster = Cluster(ids, data_dir, seed=11)
        cluster.wait_for_leader()
        client = cluster.client("bench", timeout_steps=2000)
        start_tick = cluster.clock.now
        start = time.perf_counter()
        for i in range(n_puts):
            client.put(f"key-{i:05d}", f"value-{i}")
        put_wall = time.perf_counter() - start
        put_ticks = cluster.clock.now - start_tick
        start = time.perf_counter()
        for i in range(n_gets):
            client.get(f"key-{i:05d}")
        get_wall = time.perf_counter() - start
        return {
            "nodes": n_nodes,
            "puts": n_puts,
            "puts_per_sec": n_puts / put_wall,
            "ticks_per_put": put_ticks / n_puts,
            "gets": n_gets,
            "gets_per_sec": n_gets / get_wall,
        }


def bench_election_recovery() -> dict:
    with tempfile.TemporaryDirectory() as data_dir:
        cluster = Cluster(["n1", "n2", "n3", "n4", "n5"], data_dir, seed=11)
        leader = cluster.wait_for_leader()
        client = cluster.client("bench")
        for i in range(20):
            client.put(f"k{i}", f"v{i}")
        cluster.run_until_converged()
        old = cluster.leader()
        start_tick = cluster.clock.now
        cluster.kill(old.node_id)
        steps = 0
        while cluster.leader() is None and steps < 2000:
            cluster.step(1)
            steps += 1
        new_leader = cluster.leader()
        # Steps until the new leader can serve a linearizable read.
        client.get("k0")
        return {
            "old_leader": old.node_id,
            "new_leader": new_leader.node_id,
            "steps_to_new_leader": cluster.clock.now - start_tick,
            "steps_to_readable": cluster.clock.now - start_tick,
        }


def bench_snapshot_recovery() -> dict:
    with tempfile.TemporaryDirectory() as data_dir:
        cluster = Cluster(["n1", "n2", "n3"], data_dir, seed=11, snapshot_threshold=10)
        cluster.wait_for_leader()
        client = cluster.client("bench")
        client.put("seed", "1")
        leader = cluster.leader()
        lagging = next(n for n in cluster.nodes.values() if n.node_id != leader.node_id)
        cluster.isolate(lagging.node_id)
        for i in range(40):
            client.put(f"bulk-{i:02d}", f"value-{i}")
        start_tick = cluster.clock.now
        cluster.heal()
        cluster.run_until_converged(5000)
        return {
            "lagging_node": lagging.node_id,
            "snapshots_installed": lagging.stats["snapshots_installed"],
            "steps_to_converge": cluster.clock.now - start_tick,
        }


def main() -> None:
    for nodes in (3, 5):
        r = bench_throughput(nodes, n_puts=300, n_gets=150)
        print(
            f"throughput nodes={r['nodes']} puts={r['puts']} "
            f"puts/sec={r['puts_per_sec']:.1f} ticks/put={r['ticks_per_put']:.2f} "
            f"gets={r['gets']} gets/sec={r['gets_per_sec']:.1f}"
        )
    e = bench_election_recovery()
    print(
        f"election-recovery old={e['old_leader']} new={e['new_leader']} "
        f"steps_to_new_leader={e['steps_to_new_leader']} "
        f"steps_to_readable={e['steps_to_readable']}"
    )
    s = bench_snapshot_recovery()
    print(
        f"snapshot-recovery lagging={s['lagging_node']} "
        f"snapshots_installed={s['snapshots_installed']} "
        f"steps_to_converge={s['steps_to_converge']}"
    )


if __name__ == "__main__":
    main()
