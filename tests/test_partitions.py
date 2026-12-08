import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from support import make_cluster  # noqa: E402

from dkv_cluster import UnavailableError  # noqa: E402


class TestPartitions(unittest.TestCase):
    def setUp(self):
        self.cluster = make_cluster(self, node_ids=("n1", "n2", "n3", "n4", "n5"))
        self.client = self.cluster.client("writer")
        self.client.put("stable", "before-partition")

    def _split_minority(self):
        """Partition off a 2-node minority that includes the leader."""
        leader = self.cluster.leader()
        others = [nid for nid in self.cluster.nodes if nid != leader.node_id]
        minority = {leader.node_id, others[0]}
        majority = set(self.cluster.nodes) - minority
        self.cluster.partition([minority, majority])
        return minority, majority

    def test_minority_cannot_write_or_linear_read(self):
        minority, _ = self._split_minority()
        minority_client = self.cluster.client(
            "minority-client",
            contact_nodes=sorted(minority),
            timeout_steps=150,
        )
        with self.assertRaises(UnavailableError):
            minority_client.put("minority-key", "should-not-commit")
        with self.assertRaises(UnavailableError):
            minority_client.get("stable")

    def test_majority_side_keeps_working(self):
        _, majority = self._split_minority()
        majority_client = self.cluster.client(
            "majority-client",
            contact_nodes=sorted(majority),
            timeout_steps=300,
        )
        # Majority elects its own leader and serves reads/writes.
        self.assertTrue(
            self.cluster.run_until(
                lambda c: any(
                    c.nodes[nid].role == "leader" for nid in majority
                ),
                500,
            )
        )
        majority_client.put("majority-key", "committed")
        self.assertEqual(majority_client.get("majority-key"), "committed")
        self.assertEqual(majority_client.get("stable"), "before-partition")

    def test_partition_heal_converges_and_truncates_minority_writes(self):
        minority, majority = self._split_minority()
        minority_client = self.cluster.client(
            "minority-client",
            contact_nodes=sorted(minority),
            timeout_steps=120,
        )
        with self.assertRaises(UnavailableError):
            minority_client.put("doomed", "minority-only")
        majority_client = self.cluster.client(
            "majority-client",
            contact_nodes=sorted(majority),
            timeout_steps=300,
        )
        majority_client.put("survivor", "majority-value")

        self.cluster.heal()
        self.assertTrue(self.cluster.run_until_converged(2000))
        # The uncommitted minority write is gone everywhere; the
        # majority write is present on every node.
        for node in self.cluster.nodes.values():
            self.assertIsNone(node.state_machine.get("doomed"))
            self.assertEqual(node.state_machine.get("survivor"), "majority-value")
        self.assertIsNone(self.client.get("doomed"))
        self.assertEqual(self.client.get("survivor"), "majority-value")

    def test_packet_loss_and_delay_still_progress(self):
        self.cluster.set_drop_rate(0.3)
        self.cluster.set_delay(1, 3)
        client = self.cluster.client("lossy", timeout_steps=3000)
        for i in range(5):
            client.put(f"lossy-{i}", f"v{i}")
        for i in range(5):
            self.assertEqual(client.get(f"lossy-{i}"), f"v{i}")
        self.cluster.set_drop_rate(0.0)
        self.cluster.set_delay(1, 0)
        self.assertTrue(self.cluster.run_until_converged(2000))
        stats = self.cluster.network.stats
        self.assertGreater(stats["dropped_loss"], 0)


if __name__ == "__main__":
    unittest.main()
