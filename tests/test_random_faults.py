import os
import random
import sys
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from support import make_cluster  # noqa: E402

from dkv_cluster import UnavailableError  # noqa: E402


class TestRandomFaultInjection(unittest.TestCase):
    def test_random_faults_final_consistency(self):
        """Seeded chaos: partitions, kills, restarts, loss and delay.

        Every acknowledged write (unique key per write) must survive;
        after healing, all live nodes must agree exactly.
        """
        cluster = make_cluster(
            self, node_ids=("n1", "n2", "n3", "n4", "n5"), seed=2024
        )
        client = cluster.client("chaos", timeout_steps=250)
        rng = random.Random(99)
        acked: dict[str, str] = {}
        node_ids = list(cluster.nodes)
        for round_no in range(70):
            action = rng.random()
            if action < 0.45:
                key = f"chaos-{round_no:03d}"
                try:
                    client.put(key, f"value-{round_no}")
                    acked[key] = f"value-{round_no}"
                except UnavailableError:
                    pass  # unacknowledged: may or may not exist later
            elif action < 0.60:
                rng.shuffle(node_ids)
                cut = rng.randint(1, 4)
                cluster.partition(
                    [set(node_ids[:cut]), set(node_ids[cut:])]
                )
            elif action < 0.72:
                cluster.heal()
            elif action < 0.82:
                victim = rng.choice(node_ids)
                if cluster.nodes[victim].alive:
                    cluster.kill(victim)
            elif action < 0.92:
                victim = rng.choice(node_ids)
                if not cluster.nodes[victim].alive:
                    cluster.restart(victim)
            else:
                cluster.set_drop_rate(rng.choice([0.0, 0.1, 0.25]))
                cluster.set_delay(1, rng.choice([0, 2, 4]))
            cluster.step(rng.randint(1, 5))

        # Heal everything and let the cluster settle.
        cluster.heal()
        cluster.set_drop_rate(0.0)
        cluster.set_delay(1, 0)
        for node_id, node in list(cluster.nodes.items()):
            if not node.alive:
                cluster.restart(node_id)
        self.assertTrue(
            cluster.run_until_converged(5000),
            "cluster did not converge after healing",
        )
        self.assertGreater(len(acked), 0, "chaos run acked no writes at all")
        reference = cluster.leader().state_machine.kv_items()
        for node in cluster.nodes.values():
            self.assertEqual(node.state_machine.kv_items(), reference)
        for key, value in acked.items():
            self.assertEqual(
                reference.get(key), value, f"acknowledged write {key} was lost"
            )
            self.assertEqual(client.get(key), value)


class TestThroughputSmoke(unittest.TestCase):
    def test_throughput_smoke_records_measured_ops(self):
        cluster = make_cluster(self)
        client = cluster.client("bench", timeout_steps=1000)
        n_puts = 120
        start_tick = cluster.clock.now
        start_wall = time.perf_counter()
        for i in range(n_puts):
            client.put(f"bench-{i:04d}", f"value-{i}")
        wall = time.perf_counter() - start_wall
        ticks = cluster.clock.now - start_tick
        n_gets = 60
        for i in range(n_gets):
            self.assertEqual(client.get(f"bench-{i:04d}"), f"value-{i}")
        ops_per_sec = n_puts / wall if wall > 0 else float("inf")
        ticks_per_put = ticks / n_puts
        print(
            f"\n[throughput-smoke] puts={n_puts} gets={n_gets} "
            f"wall={wall:.3f}s puts/sec={ops_per_sec:.1f} "
            f"sim_ticks/put={ticks_per_put:.2f}"
        )
        self.assertGreater(ops_per_sec, 0)
        self.assertLess(ticks_per_put, 100)


if __name__ == "__main__":
    unittest.main()
