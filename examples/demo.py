"""End-to-end demo: election, writes, leader crash, snapshot, membership.

Run from the repository root:

    python3 examples/demo.py

The simulation is fully deterministic (seeded), so this output is
identical on every run.
"""

import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dkv_cluster import Cluster  # noqa: E402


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


if __name__ == "__main__":
    main()
