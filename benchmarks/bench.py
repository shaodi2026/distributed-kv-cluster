"""Deterministic v2 benchmarks: ticks first, wall-clock second.

Run from the repository root:

    PYTHONPATH=. python3 benchmarks/bench.py

Every workload is seeded, so the simulation-tick numbers are
identical on every run and every machine.  Wall-clock numbers are
reported for scale only (this machine, this Python) and are
dominated by fsync-per-write durability, as in the test suite.
"""

import os
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dkv_cluster import (  # noqa: E402
    Cluster,
    check_invariants,
    random_fault_plan,
    run_chaos,
)


def _cluster(data_dir, seed=42, **kwargs):
    cluster = Cluster(["n1", "n2", "n3"], data_dir, seed=seed, **kwargs)
    cluster.wait_for_leader()
    return cluster


def bench_puts() -> dict:
    with tempfile.TemporaryDirectory() as data_dir:
        cluster = _cluster(data_dir)
        client = cluster.client("bench", timeout_steps=2000)
        start_tick = cluster.clock.now
        start = time.perf_counter()
        for i in range(500):
            client.put(f"key-{i:04d}", f"value-{i}")
        wall = time.perf_counter() - start
        ticks = cluster.clock.now - start_tick
        return {
            "puts": 500,
            "ticks": ticks,
            "puts_per_1000_ticks": 500 / ticks * 1000,
            "wall": wall,
            "puts_per_sec": 500 / wall,
        }


def bench_gets() -> dict:
    with tempfile.TemporaryDirectory() as data_dir:
        cluster = _cluster(data_dir)
        client = cluster.client("bench", timeout_steps=2000)
        for i in range(50):
            client.put(f"key-{i:04d}", f"value-{i}")
        start_tick = cluster.clock.now
        start = time.perf_counter()
        for i in range(500):
            client.get(f"key-{i % 50:04d}")
        wall = time.perf_counter() - start
        ticks = cluster.clock.now - start_tick
        return {
            "gets": 500,
            "ticks": ticks,
            "ticks_per_get": ticks / 500,
            "wall": wall,
            "gets_per_sec": 500 / wall,
        }


def bench_batches() -> dict:
    with tempfile.TemporaryDirectory() as data_dir:
        cluster = _cluster(data_dir)
        client = cluster.client("bench", timeout_steps=2000)
        start_tick = cluster.clock.now
        start = time.perf_counter()
        for batch in range(50):
            client.batch_put(
                [(f"b{batch:02d}-k{j}", f"v{j}") for j in range(10)]
            )
        wall = time.perf_counter() - start
        ticks = cluster.clock.now - start_tick
        return {
            "batches": 50,
            "keys": 500,
            "ticks": ticks,
            "ticks_per_batch": ticks / 50,
            "wall": wall,
            "keys_per_sec": 500 / wall,
        }


def bench_scan() -> dict:
    with tempfile.TemporaryDirectory() as data_dir:
        cluster = _cluster(data_dir)
        client = cluster.client("bench", timeout_steps=2000)
        for batch in range(100):
            client.batch_put(
                [(f"scan-{batch * 10 + j:04d}", f"v{j}") for j in range(10)]
            )
        start_tick = cluster.clock.now
        start = time.perf_counter()
        result = client.scan("scan-", limit=None)
        wall = time.perf_counter() - start
        ticks = cluster.clock.now - start_tick
        assert len(result) == 1000
        return {"keys": 1000, "ticks": ticks, "wall": wall}


def bench_watch() -> dict:
    with tempfile.TemporaryDirectory() as data_dir:
        cluster = _cluster(data_dir)
        client = cluster.client("bench", timeout_steps=2000)
        for i in range(100):
            client.put(f"w-{i:03d}", str(i))
        start_tick = cluster.clock.now
        start = time.perf_counter()
        total_events = 0
        for _ in range(100):
            events, _ = client.poll_events(0)
            total_events += len(events)
        wall = time.perf_counter() - start
        ticks = cluster.clock.now - start_tick
        return {
            "polls": 100,
            "events_per_poll": total_events // 100,
            "ticks": ticks,
            "ticks_per_poll": ticks / 100,
            "wall": wall,
            "polls_per_sec": 100 / wall,
        }


def bench_chaos_invariants() -> dict:
    runs = 30
    start = time.perf_counter()
    total_ticks = 0
    check_wall = 0.0
    for seed in range(runs):
        with tempfile.TemporaryDirectory() as data_dir:
            cluster = _cluster(data_dir, seed=500 + seed)
            plan = random_fault_plan(seed, ["n1", "n2", "n3"], ticks=80, n_actions=5)
            workload = [
                (tick, ("put", f"k{tick % 5}", f"v{tick}"))
                for tick in range(0, 80, 8)
            ]
            report = run_chaos(
                cluster, plan, workload=workload, max_ticks=300, settle_ticks=400
            )
            assert report["invariants_ok"] and report["converged"]
            total_ticks += report["ticks_run"]
            check_start = time.perf_counter()
            check_invariants(cluster)
            check_wall += time.perf_counter() - check_start
    wall = time.perf_counter() - start
    return {
        "runs": runs,
        "ticks": total_ticks,
        "wall": wall,
        "invariant_check_wall": check_wall,
        "check_ms_per_run": check_wall / runs * 1000,
    }


def main() -> None:
    r = bench_puts()
    print(
        f"puts nodes=3 puts={r['puts']} ticks={r['ticks']} "
        f"puts/1000ticks={r['puts_per_1000_ticks']:.1f} "
        f"wall={r['wall']:.3f}s puts/sec={r['puts_per_sec']:.1f}"
    )
    r = bench_gets()
    print(
        f"gets nodes=3 gets={r['gets']} ticks={r['ticks']} "
        f"ticks/get={r['ticks_per_get']:.2f} "
        f"wall={r['wall']:.3f}s gets/sec={r['gets_per_sec']:.1f}"
    )
    r = bench_batches()
    print(
        f"batches batches={r['batches']}x10 keys={r['keys']} ticks={r['ticks']} "
        f"ticks/batch={r['ticks_per_batch']:.2f} "
        f"wall={r['wall']:.3f}s keys/sec={r['keys_per_sec']:.1f}"
    )
    r = bench_scan()
    print(
        f"scan keys={r['keys']} ticks={r['ticks']} wall={r['wall']:.3f}s"
    )
    r = bench_watch()
    print(
        f"watch polls={r['polls']} events/poll={r['events_per_poll']} "
        f"ticks={r['ticks']} ticks/poll={r['ticks_per_poll']:.2f} "
        f"wall={r['wall']:.3f}s polls/sec={r['polls_per_sec']:.1f}"
    )
    r = bench_chaos_invariants()
    print(
        f"chaos runs={r['runs']} ticks={r['ticks']} wall={r['wall']:.3f}s "
        f"invariant-check={r['check_ms_per_run']:.2f}ms/run"
    )


if __name__ == "__main__":
    main()
