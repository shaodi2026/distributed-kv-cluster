import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from support import make_cluster  # noqa: E402


class TestPersistence(unittest.TestCase):
    def test_restarted_node_recovers_data_and_log(self):
        cluster = make_cluster(self)
        client = cluster.client("writer")
        for i in range(6):
            client.put(f"persist-{i}", f"v{i}")
        self.assertTrue(cluster.run_until_converged(500))
        follower = next(
            n for n in cluster.nodes.values() if n.role != "leader"
        )
        log_len_before = follower.last_log_index
        cluster.kill(follower.node_id)
        restarted = cluster.restart(follower.node_id)
        # Recovered purely from disk: log and KV state are back.
        self.assertEqual(restarted.last_log_index, log_len_before)
        for i in range(6):
            self.assertEqual(restarted.state_machine.get(f"persist-{i}"), f"v{i}")
        self.assertTrue(cluster.run_until_converged(1000))

    def test_full_cluster_restart_recovers_everything(self):
        cluster = make_cluster(self)
        client = cluster.client("writer")
        client.put("alpha", "1")
        client.put("beta", "2")
        client.delete("beta")
        client.put("gamma", "3")
        self.assertTrue(cluster.run_until_converged(500))
        cluster.restart_all()
        self.assertIsNotNone(cluster.wait_for_leader(800))
        self.assertEqual(client.get("alpha"), "1")
        self.assertIsNone(client.get("beta"))
        self.assertEqual(client.get("gamma"), "3")
        client.put("delta", "4")
        self.assertEqual(client.get("delta"), "4")

    def test_restart_preserves_term_and_vote(self):
        cluster = make_cluster(self)
        client = cluster.client("writer")
        client.put("x", "1")
        leader = cluster.leader()
        cluster.kill(leader.node_id)
        new_leader = cluster.wait_for_leader(500)
        self.assertIsNotNone(new_leader)
        term_before = new_leader.current_term
        restarted = cluster.restart(new_leader.node_id)
        # Term is durable: a restarted node never goes back in term.
        self.assertGreaterEqual(restarted.current_term, term_before)
        self.assertIsNotNone(cluster.wait_for_leader(800))
        self.assertEqual(client.get("x"), "1")


if __name__ == "__main__":
    unittest.main()
