import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from support import make_cluster  # noqa: E402

import dkv_cluster  # noqa: E402
from dkv_cluster import Cluster  # noqa: E402
from dkv_cluster.state_machine import KVStateMachine, validate_batch_items  # noqa: E402


class TestPackageSurface(unittest.TestCase):
    def test_version_is_2_0_0(self):
        self.assertEqual(dkv_cluster.__version__, "2.0.0")

    def test_public_exports_exist(self):
        for name in [
            "Cluster",
            "ClusterClient",
            "Config",
            "InvariantChecker",
            "KVStateMachine",
            "LSMStore",
            "LogEntry",
            "Metrics",
            "RaftNode",
            "UnavailableError",
            "Watcher",
            "check_invariants",
            "export_backup",
            "load_backup",
            "random_fault_plan",
            "restore_backup",
            "restore_into",
            "run_chaos",
        ]:
            self.assertTrue(hasattr(dkv_cluster, name), name)


class TestClientValidation(unittest.TestCase):
    def setUp(self):
        self.cluster = make_cluster(self)
        self.client = self.cluster.client("alice")

    def test_reserved_key_put_rejected(self):
        with self.assertRaises(ValueError):
            self.client.put("__ttl__:x", "1")

    def test_empty_key_put_rejected(self):
        with self.assertRaises(ValueError):
            self.client.put("", "1")

    def test_non_string_value_rejected(self):
        with self.assertRaises(ValueError):
            self.client.put("k", 42)

    def test_non_string_cas_value_rejected(self):
        with self.assertRaises(ValueError):
            self.client.cas("k", None, 42)

    def test_scan_bool_limit_rejected(self):
        with self.assertRaises(ValueError):
            self.client.scan("", limit=True)

    def test_batch_put_wrong_type_rejected(self):
        with self.assertRaises(ValueError):
            self.client.batch_put("not-a-batch")

    def test_batch_put_malformed_pair_rejected(self):
        with self.assertRaises(ValueError):
            self.client.batch_put([("only-key",)])

    def test_watcher_negative_since_rejected(self):
        with self.assertRaises(ValueError):
            self.client.watcher(since_revision=-2)


class TestStateMachineUnits(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.sm = KVStateMachine(self.tmp.name)

    def _put(self, key, value, seq, expire_at=None):
        cmd = {
            "type": "put",
            "key": key,
            "value": value,
            "client_id": "unit",
            "seq": seq,
            "tick": 0,
        }
        if expire_at is not None:
            cmd["expire_at"] = expire_at
        return self.sm.apply(cmd)

    def test_snapshot_includes_ttl_and_revision(self):
        self._put("k", "v", seq=1, expire_at=99)
        snapshot = self.sm.snapshot()
        self.assertEqual(snapshot["__ttl__:k"], "99")
        self.assertEqual(snapshot["__meta__:revision"], "1")

    def test_snapshot_round_trip_through_install(self):
        self._put("k", "v", seq=1, expire_at=99)
        self._put("k2", "v2", seq=2)
        other_dir = tempfile.TemporaryDirectory()
        self.addCleanup(other_dir.cleanup)
        other = KVStateMachine(other_dir.name)
        other.install_snapshot(self.sm.snapshot())
        self.assertEqual(other.kv_items(now=50), {"k": "v", "k2": "v2"})
        self.assertEqual(other.kv_items(now=100), {"k2": "v2"})
        self.assertEqual(other.revision, 2)

    def test_restore_entry_idempotent_at_state_machine(self):
        self._put("k", "v", seq=1)
        snapshot = self.sm.snapshot()
        self._put("k", "changed", seq=2)
        first = self.sm.apply({"type": "restore", "data": snapshot})
        second = self.sm.apply({"type": "restore", "data": snapshot})
        self.assertEqual(first, {"ok": True, "revision": 1})
        self.assertEqual(second, first)
        self.assertEqual(self.sm.get("k"), "v")

    def test_restore_rejects_non_object_data(self):
        result = self.sm.apply({"type": "restore", "data": "junk"})
        self.assertFalse(result["ok"])

    def test_kv_items_excludes_all_internal_prefixes(self):
        self._put("k", "v", seq=1, expire_at=99)
        self.assertEqual(self.sm.kv_items(), {"k": "v"})

    def test_scan_at_state_machine_level(self):
        self._put("user:2", "b", seq=1)
        self._put("user:1", "a", seq=2)
        self._put("order:1", "x", seq=3)
        self.assertEqual(
            self.sm.scan("user:"), [("user:1", "a"), ("user:2", "b")]
        )
        self.assertEqual(self.sm.scan("user:", limit=1), [("user:1", "a")])

    def test_validate_batch_items_direct(self):
        self.assertIsNone(
            validate_batch_items([{"key": "a", "value": "1"}])
        )
        self.assertIsNotNone(validate_batch_items([]))
        self.assertIsNotNone(validate_batch_items("nope"))
        self.assertIsNotNone(
            validate_batch_items([{"key": "a", "value": "1", "expire_at": -1}])
        )
        self.assertIsNotNone(
            validate_batch_items([{"key": "a", "value": "1"}, {"key": "a", "value": "2"}])
        )


class TestSingleNodeCluster(unittest.TestCase):
    def _single(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        cluster = Cluster(["solo"], tmp.name, seed=3)
        self.assertIsNotNone(cluster.wait_for_leader(200))
        return cluster

    def test_single_node_ttl_expires(self):
        cluster = self._single()
        client = cluster.client("solo-client")
        client.put("k", "v", ttl_ticks=5)
        cluster.step(15)
        self.assertIsNone(client.get("k"))
        self.assertTrue(cluster.check_invariants()["ok"])

    def test_single_node_batch_scan_watch(self):
        cluster = self._single()
        client = cluster.client("solo-client")
        client.batch_put({"a": "1", "b": "2"})
        self.assertEqual(client.scan(""), [("a", "1"), ("b", "2")])
        events, revision = client.poll_events(0)
        self.assertEqual(revision, 2)
        self.assertEqual(len(events), 2)

    def test_single_node_backup_restore(self):
        cluster = self._single()
        cluster.client("c").put("a", "1")
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = os.path.join(tmp.name, "b.json")
        cluster.export_backup(path)
        restore_dir = tempfile.TemporaryDirectory()
        self.addCleanup(restore_dir.cleanup)
        restored = dkv_cluster.restore_backup(path, restore_dir.name)
        self.assertEqual(restored.client("r").get("a"), "1")


class TestClusterConvenience(unittest.TestCase):
    def test_metrics_report_network_stats_present(self):
        cluster = make_cluster(self)
        cluster.client("alice").put("a", "1")
        self.assertTrue(cluster.run_until_converged(500))
        report = cluster.metrics_report()
        self.assertGreater(report["network"]["sent"], 0)
        self.assertEqual(report["totals"]["puts"], 3)

    def test_health_report_still_works(self):
        cluster = make_cluster(self)
        cluster.client("alice").put("a", "1")
        self.assertTrue(cluster.run_until_converged(500))
        health = cluster.health_report()
        self.assertTrue(health["healthy"])
        self.assertEqual(health["nodes"][health["leader"]]["revision"], 1)


if __name__ == "__main__":
    unittest.main()
