import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from support import make_cluster  # noqa: E402


class TestBatchPut(unittest.TestCase):
    def setUp(self):
        self.cluster = make_cluster(self)
        self.client = self.cluster.client("alice")

    def test_batch_put_dict_form(self):
        self.client.batch_put({"a": "1", "b": "2"})
        self.assertEqual(self.client.get("a"), "1")
        self.assertEqual(self.client.get("b"), "2")

    def test_batch_put_list_pairs(self):
        self.client.batch_put([("x", "1"), ("y", "2"), ("z", "3")])
        self.assertEqual(
            self.client.batch_get(["x", "y", "z"]),
            {"x": "1", "y": "2", "z": "3"},
        )

    def test_batch_put_with_ttl_items(self):
        self.client.batch_put([("short", "s", 5), ("long", "l", 500)])
        self.cluster.step(15)
        self.assertIsNone(self.client.get("short"))
        self.assertEqual(self.client.get("long"), "l")

    def test_batch_put_is_single_log_entry(self):
        leader = self.cluster.leader()
        before = leader.last_log_index
        self.client.batch_put([(f"k{i}", str(i)) for i in range(6)])
        self.assertEqual(leader.last_log_index, before + 1)

    def test_batch_overwrites_existing(self):
        self.client.put("a", "old")
        self.client.batch_put({"a": "new", "b": "2"})
        self.assertEqual(self.client.get("a"), "new")

    def test_batch_atomic_across_nodes(self):
        self.client.batch_put([(f"n{i}", str(i)) for i in range(5)])
        self.assertTrue(self.cluster.run_until_converged(500))
        for node in self.cluster.nodes.values():
            for i in range(5):
                self.assertEqual(
                    node.state_machine.get(f"n{i}"), str(i)
                )

    def test_batch_revision_bumps_per_key(self):
        leader = self.cluster.leader()
        before = leader.state_machine.revision
        self.client.batch_put({"a": "1", "b": "2", "c": "3"})
        self.assertEqual(leader.state_machine.revision, before + 3)


class TestBatchValidation(unittest.TestCase):
    def setUp(self):
        self.cluster = make_cluster(self)
        self.client = self.cluster.client("alice")
        self.client.put("stable", "before")

    def _assert_untouched(self):
        leader = self.cluster.leader()
        self.assertEqual(
            leader.state_machine.kv_items(now=self.cluster.clock.now),
            {"stable": "before"},
        )
        self.assertEqual(self.client.get("stable"), "before")

    def test_batch_duplicate_keys_rejected(self):
        with self.assertRaises(ValueError):
            self.client.batch_put([("a", "1"), ("a", "2")])
        self._assert_untouched()

    def test_batch_empty_rejected(self):
        with self.assertRaises(ValueError):
            self.client.batch_put([])
        with self.assertRaises(ValueError):
            self.client.batch_put({})
        self._assert_untouched()

    def test_batch_empty_key_rejected(self):
        with self.assertRaises(ValueError):
            self.client.batch_put([("good", "1"), ("", "2")])
        self._assert_untouched()

    def test_batch_non_string_value_rejected(self):
        with self.assertRaises(ValueError):
            self.client.batch_put([("good", "1"), ("bad", 42)])
        self._assert_untouched()

    def test_batch_reserved_key_rejected(self):
        with self.assertRaises(ValueError):
            self.client.batch_put([("__ttl__:x", "1")])
        self._assert_untouched()

    def test_batch_negative_ttl_rejected(self):
        with self.assertRaises(ValueError):
            self.client.batch_put([("a", "1", -5)])
        self._assert_untouched()

    def test_batch_raw_submit_invalid_applies_nothing(self):
        leader = self.cluster.leader()
        revision_before = leader.state_machine.revision
        index = leader.submit_client(
            {
                "type": "batch_put",
                "items": [
                    {"key": "good", "value": "1"},
                    {"key": "good", "value": "2"},
                ],
                "client_id": "raw",
                "seq": 1,
                "tick": self.cluster.clock.now,
            }
        )
        applied = self.cluster.run_until(
            lambda c: leader.last_applied >= index, 500
        )
        self.assertTrue(applied)
        result = leader.cached_result("raw", 1)
        self.assertFalse(result["ok"])
        self.assertIn("error", result)
        self.assertEqual(leader.state_machine.revision, revision_before)
        self._assert_untouched()

    def test_batch_raw_submit_valid_applies_all(self):
        leader = self.cluster.leader()
        index = leader.submit_client(
            {
                "type": "batch_put",
                "items": [
                    {"key": "r1", "value": "1"},
                    {"key": "r2", "value": "2"},
                ],
                "client_id": "raw",
                "seq": 1,
                "tick": self.cluster.clock.now,
            }
        )
        self.assertTrue(
            self.cluster.run_until(lambda c: leader.last_applied >= index, 500)
        )
        self.assertEqual(leader.cached_result("raw", 1), {"ok": True, "applied": 2})
        self.assertEqual(self.client.get("r2"), "2")


class TestBatchGet(unittest.TestCase):
    def setUp(self):
        self.cluster = make_cluster(self)
        self.client = self.cluster.client("alice")
        self.client.batch_put({"a": "1", "b": "2"})

    def test_batch_get_values_and_missing(self):
        self.assertEqual(
            self.client.batch_get(["a", "missing", "b"]),
            {"a": "1", "missing": None, "b": "2"},
        )

    def test_batch_get_empty_list(self):
        self.assertEqual(self.client.batch_get([]), {})

    def test_batch_get_duplicate_keys_collapse(self):
        self.assertEqual(self.client.batch_get(["a", "a"]), {"a": "1"})

    def test_batch_get_non_string_key_rejected(self):
        with self.assertRaises(ValueError):
            self.client.batch_get(["a", 3])

    def test_batch_get_after_failover(self):
        old_leader = self.cluster.leader()
        self.cluster.kill(old_leader.node_id)
        self.assertIsNotNone(self.cluster.wait_for_leader(500))
        self.assertEqual(
            self.client.batch_get(["a", "b"]), {"a": "1", "b": "2"}
        )


class TestScan(unittest.TestCase):
    def setUp(self):
        self.cluster = make_cluster(self)
        self.client = self.cluster.client("alice")
        self.client.batch_put(
            {
                "user:2": "bob",
                "user:1": "amy",
                "user:3": "cy",
                "order:1": "x",
                "order:2": "y",
            }
        )

    def test_scan_sorted_order(self):
        self.assertEqual(
            self.client.scan("user:"),
            [("user:1", "amy"), ("user:2", "bob"), ("user:3", "cy")],
        )

    def test_scan_prefix_filter(self):
        self.assertEqual(
            self.client.scan("order:"),
            [("order:1", "x"), ("order:2", "y")],
        )

    def test_scan_limit(self):
        self.assertEqual(self.client.scan("user:", limit=2), [
            ("user:1", "amy"),
            ("user:2", "bob"),
        ])

    def test_scan_limit_none_returns_all(self):
        self.assertEqual(len(self.client.scan("", limit=None)), 5)

    def test_scan_default_limit_is_100(self):
        self.assertEqual(len(self.client.scan("")), 5)

    def test_scan_limit_zero_rejected(self):
        with self.assertRaises(ValueError):
            self.client.scan("user:", limit=0)

    def test_scan_negative_limit_rejected(self):
        with self.assertRaises(ValueError):
            self.client.scan("user:", limit=-1)

    def test_scan_excludes_internal_keys(self):
        keys = [k for k, _ in self.client.scan("", limit=None)]
        self.assertFalse(any(k.startswith("__") for k in keys))

    def test_scan_no_matches(self):
        self.assertEqual(self.client.scan("nope:"), [])

    def test_scan_after_failover(self):
        old_leader = self.cluster.leader()
        self.cluster.kill(old_leader.node_id)
        self.assertIsNotNone(self.cluster.wait_for_leader(500))
        self.assertEqual(len(self.client.scan("user:")), 3)

    def test_scan_sees_latest_writes(self):
        self.client.put("user:0", "zed")
        self.client.delete("user:2")
        self.assertEqual(
            self.client.scan("user:"),
            [("user:0", "zed"), ("user:1", "amy"), ("user:3", "cy")],
        )


if __name__ == "__main__":
    unittest.main()
