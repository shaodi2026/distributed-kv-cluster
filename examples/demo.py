"""End-to-end demo: election, writes, leader crash, snapshot, membership,
then the v2 features (TTL, batch, scan, watch, metrics, invariants,
chaos, backup/restore).

Run from the repository root:

    python3 examples/demo.py

The simulation is fully deterministic (seeded), so this output is
identical on every run.
"""

import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dkv_cluster import Cluster, restore_backup  # noqa: E402


def main() -> None:
    with tempfile.TemporaryDirectory() as data_dir:
        cluster = Cluster(["n1", "n2", "n3"], data_dir, seed=7, snapshot_threshold=8)
        leader = cluster.wait_for_leader()
        print(f"leader elected: {leader.node_id} (term {leader.current_term})")

        client = cluster.client("demo-client")
        client.put("greeting", "hello")
        client.put("counter", "1")
        swapped = client.cas("counter", "1", "2")
        print(f"put greeting=hello, cas counter 1->2: {swapped}")
        print(f"get greeting -> {client.get('greeting')!r}")
        print(f"get counter  -> {client.get('counter')!r}")

        old_leader = cluster.leader()
        cluster.kill(old_leader.node_id)
        new_leader = cluster.wait_for_leader()
        print(
            f"killed leader {old_leader.node_id}; "
            f"new leader: {new_leader.node_id} (term {new_leader.current_term})"
        )
        print(f"get greeting after failover -> {client.get('greeting')!r}")
        cluster.restart(old_leader.node_id)

        for i in range(12):
            client.put(f"bulk-{i:02d}", f"value-{i}")
        cluster.run_until_converged()
        leader = cluster.leader()
        print(
            f"after 12 more puts: leader snapshot_index={leader.snapshot_index}, "
            f"snapshots_taken={leader.stats['snapshots_taken']}, "
            f"log_length={leader.status()['log_length']}"
        )

        cluster.add_member("n4")
        print(f"members after add: {sorted(cluster.members())}")
        cluster.remove_member("n4")
        print(f"members after remove: {sorted(cluster.members())}")
        print(f"get bulk-11 -> {client.get('bulk-11')!r}")

        health = cluster.health_report()
        print(
            f"health: leader={health['leader']} term={health['term']} "
            f"healthy={health['healthy']} tick={health['tick']}"
        )
        for node_id, status in sorted(health["nodes"].items()):
            print(
                f"  {node_id}: role={status['role']} term={status['term']} "
                f"commit={status['commit_index']} applied={status['last_applied']} "
                f"kv_size={status['kv_size']}"
            )

        print("-- v2 features --")

        client.put("session", "token-123", ttl_ticks=20)
        print(f"ttl: get session -> {client.get('session')!r}")
        cluster.step(25)
        print(f"ttl: get session after 25 ticks -> {client.get('session')!r}")

        client.batch_put([("user:1", "amy"), ("user:2", "bob"), ("user:3", "cy")])
        got = client.batch_get(["user:2", "user:9", "user:1"])
        print(f"batch_get -> {dict(sorted(got.items()))}")
        print(f"scan user: limit=2 -> {client.scan('user:', limit=2)}")

        watcher = client.watcher(prefix="user:")
        client.put("user:4", "dee")
        client.delete("user:2")
        events = watcher.poll()
        print(
            "watch user: -> "
            + ", ".join(
                f"r{e['revision']} {e['type']} {e['key']}={e['value']}"
                for e in events
            )
        )

        totals = cluster.metrics_report()["totals"]
        print(
            f"metrics totals: puts={totals['puts']} gets={totals['gets']} "
            f"batches={totals['batches']} expirations={totals['expirations']} "
            f"scans={totals['scans_served']} watch_polls={totals['watch_polls']}"
        )

        result = cluster.check_invariants()
        checks = ", ".join(
            f"{name}={ok}" for name, ok in sorted(result["checks"].items())
        )
        print(f"invariants ok={result['ok']} ({checks})")

        report = cluster.run_chaos(
            [(3, "kill", "n1"), (30, "restart", "n1"), (35, "drop_rate", 0.1), (60, "heal")],
            workload=[(10, ("put", "chaos-key", "survived")), (50, ("get", "chaos-key"))],
        )
        print(
            f"chaos: actions={report['actions_applied']} "
            f"ops_ok={report['ops_succeeded']} ops_failed={report['ops_failed']} "
            f"invariants_ok={report['invariants_ok']} converged={report['converged']}"
        )
        print(f"get chaos-key -> {client.get('chaos-key')!r}")

        backup_path = f"{data_dir}/backup.json"
        backup = cluster.export_backup(backup_path)
        restored = restore_backup(backup_path, f"{data_dir}/restored", seed=7)
        restored_kv = restored.leader().state_machine.kv_items(
            now=restored.clock.now
        )
        print(
            f"backup/restore: revision={backup['revision']} "
            f"keys={len(backup['kv'])} restored_match={restored_kv == backup['kv']}"
        )
        print(
            f"restored get greeting -> "
            f"{restored.client('demo-restore').get('greeting')!r}"
        )


if __name__ == "__main__":
    main()
