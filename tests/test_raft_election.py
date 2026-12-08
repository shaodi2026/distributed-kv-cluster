import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from support import make_cluster  # noqa: E402

from dkv_cluster.raft import Config  # noqa: E402


class TestElectionAndSafety(unittest.TestCase):
    def test_single_leader_elected(self):
        cluster = make_cluster(self)
        leaders = [n for n in cluster.nodes.values() if n.role == "leader"]
        self.assertEqual(len(leaders), 1)

    def test_leader_crash_new_leader_keeps_committed_writes(self):
        cluster = make_cluster(self)
        client = cluster.client("writer")
        for i in range(5):
            client.put(f"key-{i}", f"value-{i}")
        old_leader = cluster.leader()
        old_term = old_leader.current_term
        cluster.kill(old_leader.node_id)
        new_leader = cluster.wait_for_leader(500)
        self.assertIsNotNone(new_leader)
        self.assertNotEqual(new_leader.node_id, old_leader.node_id)
        self.assertGreater(new_leader.current_term, old_term)
        for i in range(5):
            self.assertEqual(client.get(f"key-{i}"), f"value-{i}")

    def test_repeated_leader_crashes_never_lose_acked_writes(self):
        cluster = make_cluster(self, node_ids=("a", "b", "c", "d", "e"))
        client = cluster.client("writer")
        acked = {}
        for round_no in range(3):
            for i in range(3):
                key = f"r{round_no}-{i}"
                client.put(key, f"v-{key}")
                acked[key] = f"v-{key}"
            leader = cluster.leader()
            cluster.kill(leader.node_id)
            self.assertIsNotNone(cluster.wait_for_leader(800))
            cluster.restart(leader.node_id)
            self.assertTrue(cluster.run_until_converged(1500))
        for key, value in acked.items():
            self.assertEqual(client.get(key), value)

    def test_stale_candidate_cannot_win_election(self):
        """Election restriction: a node missing committed entries
        must not be able to become leader."""
        cluster = make_cluster(self)
        client = cluster.client("writer")
        client.put("before", "partition")
        leader = cluster.leader()
        followers = [n for n in cluster.nodes.values() if n.node_id != leader.node_id]
        stale = followers[0]
        # Isolate one follower, commit more writes without it.
        cluster.isolate(stale.node_id)
        client.put("after", "partition")
        self.assertLess(stale.last_log_index, leader.last_log_index)
        # Kill the leader and heal: the up-to-date follower must win,
        # never the stale one.
        cluster.kill(leader.node_id)
        cluster.heal()
        new_leader = cluster.wait_for_leader(800)
        self.assertIsNotNone(new_leader)
        self.assertNotEqual(new_leader.node_id, stale.node_id)
        self.assertEqual(client.get("after"), "partition")
        self.assertTrue(cluster.run_until_converged(1000))
        self.assertEqual(stale.state_machine.get("after"), "partition")

    def test_vote_denied_to_candidate_with_shorter_log(self):
        cluster = make_cluster(self)
        client = cluster.client("writer")
        client.put("x", "1")
        leader = cluster.leader()
        follower = next(
            n for n in cluster.nodes.values() if n.node_id != leader.node_id
        )
        # Directly exercise the vote handler with a stale log claim.
        replies = []
        original_send = follower._send

        def capture(peer, msg_type, payload):
            replies.append((msg_type, payload))

        follower._send = capture
        try:
            follower._handle_request_vote(
                leader.node_id,
                {
                    "term": follower.current_term + 5,
                    "candidate_id": leader.node_id,
                    "last_log_index": 0,
                    "last_log_term": 0,
                },
            )
        finally:
            follower._send = original_send
        self.assertEqual(replies[0][0], "RequestVoteReply")
        self.assertFalse(replies[0][1]["vote_granted"])

    def test_joint_config_majority_math(self):
        joint = Config(old=frozenset({"a", "b", "c"}), new=frozenset({"a", "b", "c", "d"}))
        # Majority of old = 2, majority of new = 3.
        self.assertFalse(joint.has_majority({"a", "b"}))  # only 2 of new
        self.assertTrue(joint.has_majority({"a", "b", "d"}))
        # {"b","c","d"} has 2 of old {b,c} and 3 of new: a joint majority.
        self.assertTrue(joint.has_majority({"b", "c", "d"}))
        # 3 of new but only 1 of old is not a joint majority.
        self.assertFalse(joint.has_majority({"a", "d", "x"}))
        self.assertFalse(joint.has_majority({"d"}))
        simple = Config(old=None, new=frozenset({"a", "b", "c"}))
        self.assertTrue(simple.has_majority({"a", "c"}))
        self.assertFalse(simple.has_majority({"a"}))


if __name__ == "__main__":
    unittest.main()
