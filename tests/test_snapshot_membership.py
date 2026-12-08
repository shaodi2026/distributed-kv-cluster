import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from support import make_cluster  # noqa: E402


class TestSnapshots(unittest.TestCase):
    def test_snapshot_compacts_log(self):
        cluster = make_cluster(self, snapshot_threshold=10)
        client = cluster.client("writer")
        for i in range(25):
            client.put(f"k{i:02d}", f"v{i}")
        leader = cluster.leader()
        self.assertGreaterEqual(leader.stats["snapshots_taken"], 1)
        self.assertGreater(leader.snapshot_index, 0)
        # Log was compacted: retained entries are fewer than writes.
        self.assertLess(len(leader._entries), 25)
        for i in range(25):
            self.assertEqual(client.get(f"k{i:02d}"), f"v{i}")

    def test_lagging_follower_recovers_via_snapshot_install(self):
        cluster = make_cluster(self, snapshot_threshold=10)
        client = cluster.client("writer")
        client.put("seed", "1")
        leader = cluster.leader()
        lagging = next(
            n for n in cluster.nodes.values() if n.node_id != leader.node_id
        )
        # Cut the follower off, then write enough to snapshot past it.
        cluster.isolate(lagging.node_id)
        for i in range(30):
            client.put(f"bulk-{i:02d}", f"value-{i}")
        leader = cluster.leader()
        self.assertGreater(leader.snapshot_index, lagging.last_log_index)
        # Heal: the leader's log no longer reaches back far enough, so
        # the follower must be repaired with InstallSnapshot.
        cluster.heal()
        self.assertTrue(cluster.run_until_converged(3000))
        self.assertGreaterEqual(lagging.stats["snapshots_installed"], 1)
        self.assertEqual(lagging.state_machine.get("bulk-29"), "value-29")
        self.assertEqual(lagging.state_machine.get("seed"), "1")
        self.assertEqual(client.get("bulk-07"), "value-7")

    def test_snapshot_preserves_dedup_and_deletes(self):
        cluster = make_cluster(self, snapshot_threshold=5)
        client = cluster.client("writer")
        client.put("gone", "x")
        client.delete("gone")
        for i in range(10):
            client.put(f"filler-{i}", "y")
        self.assertTrue(cluster.run_until_converged(1000))
        for node in cluster.nodes.values():
            self.assertIsNone(node.state_machine.get("gone"))
        self.assertIsNone(client.get("gone"))


class TestMembership(unittest.TestCase):
    def test_add_member_catches_up_and_votes(self):
        cluster = make_cluster(self)
        client = cluster.client("writer")
        client.put("before", "add")
        node = cluster.add_member("n4")
        self.assertEqual(cluster.members(), {"n1", "n2", "n3", "n4"})
        self.assertEqual(node.state_machine.get("before"), "add")
        client.put("after", "add")
        self.assertTrue(cluster.run_until_converged(1000))
        self.assertEqual(node.state_machine.get("after"), "add")
        # The new member participates in elections: kill the leader,
        # the remaining 3 (including n4) must elect a new one.
        leader = cluster.leader()
        cluster.kill(leader.node_id)
        new_leader = cluster.wait_for_leader(800)
        self.assertIsNotNone(new_leader)
        self.assertEqual(client.get("after"), "add")

    def test_remove_member_cluster_stays_available(self):
        cluster = make_cluster(self, node_ids=("n1", "n2", "n3", "n4", "n5"))
        client = cluster.client("writer")
        client.put("keep", "me")
        leader = cluster.leader()
        victim = next(nid for nid in cluster.nodes if nid != leader.node_id)
        cluster.remove_member(victim)
        self.assertNotIn(victim, cluster.members())
        self.assertTrue(cluster.nodes[victim].decommissioned)
        client.put("still", "working")
        self.assertEqual(client.get("still"), "working")
        self.assertEqual(client.get("keep"), "me")
        # 4 members remain (majority 3): losing one more still works.
        leader = cluster.leader()
        cluster.kill(leader.node_id)
        self.assertIsNotNone(cluster.wait_for_leader(800))
        self.assertEqual(client.get("still"), "working")

    def test_membership_change_requires_single_server_steps(self):
        cluster = make_cluster(self)
        leader = cluster.leader()
        with self.assertRaises(ValueError):
            leader.propose_membership({"n1", "n2", "n3", "n4", "n5"})


if __name__ == "__main__":
    unittest.main()
