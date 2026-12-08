import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from support import make_cluster  # noqa: E402


class TestClientOps(unittest.TestCase):
    def setUp(self):
        self.cluster = make_cluster(self)
        self.client = self.cluster.client("alice")

    def test_put_get_delete(self):
        self.client.put("color", "blue")
        self.assertEqual(self.client.get("color"), "blue")
        self.client.put("color", "green")
        self.assertEqual(self.client.get("color"), "green")
        self.assertTrue(self.client.delete("color"))
        self.assertIsNone(self.client.get("color"))
        self.assertFalse(self.client.delete("color"))

    def test_cas(self):
        # Create-if-absent.
        self.assertTrue(self.client.cas("counter", None, "1"))
        self.assertFalse(self.client.cas("counter", None, "99"))
        self.assertEqual(self.client.get("counter"), "1")
        # Swap with the right expected value.
        self.assertTrue(self.client.cas("counter", "1", "2"))
        # Stale expected value fails and leaves data untouched.
        self.assertFalse(self.client.cas("counter", "1", "3"))
        self.assertEqual(self.client.get("counter"), "2")

    def test_writes_replicate_to_all_nodes(self):
        self.client.put("replicated", "everywhere")
        self.assertTrue(self.cluster.run_until_converged(500))
        for node in self.cluster.nodes.values():
            self.assertEqual(node.state_machine.get("replicated"), "everywhere")

    def test_multiple_clients(self):
        bob = self.cluster.client("bob")
        self.client.put("shared", "from-alice")
        self.assertEqual(bob.get("shared"), "from-alice")
        bob.put("shared", "from-bob")
        self.assertEqual(self.client.get("shared"), "from-bob")

    def test_exactly_once_cas_retry_after_leader_change(self):
        self.client.put("flag", "off")
        self.assertTrue(self.client.cas("flag", "off", "on"))
        # Kill the leader; the same CAS retried against the new leader
        # with a fresh seq must fail (value already swapped), proving
        # the original swap was applied exactly once and not lost.
        leader = self.cluster.leader()
        self.cluster.kill(leader.node_id)
        self.assertIsNotNone(self.cluster.wait_for_leader(500))
        self.assertEqual(self.client.get("flag"), "on")
        self.assertFalse(self.client.cas("flag", "off", "on-again"))
        self.assertEqual(self.client.get("flag"), "on")

    def test_dedup_table_returns_cached_result(self):
        self.client.put("k", "v1")
        leader = self.cluster.leader()
        # Re-applying the same (client_id, seq) at the state machine
        # level returns the cached result without changing state.
        cmd = {
            "type": "cas",
            "key": "k",
            "expected": "v1",
            "value": "v2",
            "client_id": "carol",
            "seq": 7,
        }
        first = leader.state_machine.apply(cmd)
        second = leader.state_machine.apply(cmd)
        self.assertEqual(first, {"ok": True, "swapped": True})
        self.assertEqual(second, first)
        self.assertEqual(leader.state_machine.get("k"), "v2")


if __name__ == "__main__":
    unittest.main()
