import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from support import make_cluster  # noqa: E402

from dkv_cluster import InvariantChecker, Metrics, check_invariants  # noqa: E402
from dkv_cluster.state_machine import KVStateMachine  # noqa: E402


class TestMetricsCounters(unittest.TestCase):
    def setUp(self):
        self.cluster = make_cluster(self)
        self.client = self.cluster.client("alice")
        self.leader = self.cluster.leader()

    def test_puts_counter(self):
        self.client.put("a", "1")
        self.client.put("b", "2")
        self.assertEqual(self.leader.metrics()["puts"], 2)

    def test_gets_and_reads_served_counters(self):
        self.client.put("a", "1")
        self.client.get("a")
        self.client.get("missing")
        metrics = self.leader.metrics()
        self.assertEqual(metrics["gets"], 2)
        self.assertEqual(metrics["reads_served"], 2)

    def test_batch_get_counts_each_key(self):
        self.client.batch_put({"a": "1", "b": "2"})
        self.client.batch_get(["a", "b", "c"])
        metrics = self.leader.metrics()
        self.assertEqual(metrics["gets"], 3)
        self.assertEqual(metrics["reads_served"], 1)

    def test_deletes_counter(self):
        self.client.put("a", "1")
        self.client.delete("a")
        self.client.delete("ghost")
        self.assertEqual(self.leader.metrics()["deletes"], 2)

    def test_cas_counters(self):
        self.client.put("a", "1")
        self.client.cas("a", "1", "2")
        self.client.cas("a", "1", "3")
        metrics = self.leader.metrics()
        self.assertEqual(metrics["cas_success"], 1)
        self.assertEqual(metrics["cas_fail"], 1)
        self.assertEqual(metrics["puts"], 1)  # CAS does not count as put

    def test_batches_counter(self):
        self.client.batch_put({"a": "1", "b": "2", "c": "3"})
        metrics = self.leader.metrics()
        self.assertEqual(metrics["batches"], 1)
        self.assertEqual(metrics["puts"], 3)

    def test_expirations_counter(self):
        self.client.put("a", "1", ttl_ticks=5)
        self.cluster.step(20)
        self.assertTrue(self.cluster.run_until_converged(500))
        self.assertEqual(self.leader.metrics()["expirations"], 1)

    def test_elections_counters(self):
        metrics = self.leader.metrics()
        self.assertGreaterEqual(metrics["elections_started"], 1)
        self.assertGreaterEqual(metrics["elections_won"], 1)

    def test_replication_counters_positive(self):
        self.client.put("a", "1")
        metrics = self.leader.metrics()
        self.assertGreater(metrics["entries_replicated"], 0)
        self.assertGreater(metrics["bytes_replicated"], 0)

    def test_scans_and_watch_counters(self):
        self.client.put("a", "1")
        self.client.scan("a")
        self.client.poll_events(0)
        metrics = self.leader.metrics()
        self.assertEqual(metrics["scans_served"], 1)
        self.assertEqual(metrics["watch_polls"], 1)

    def test_failed_batch_counts_nothing(self):
        with self.assertRaises(ValueError):
            self.client.batch_put([("a", "1"), ("a", "2")])
        metrics = self.leader.metrics()
        self.assertEqual(metrics["batches"], 0)
        self.assertEqual(metrics["puts"], 0)

    def test_metrics_report_structure_and_totals(self):
        self.client.put("a", "1")
        self.assertTrue(self.cluster.run_until_converged(500))
        report = self.cluster.metrics_report()
        self.assertEqual(report["tick"], self.cluster.clock.now)
        self.assertEqual(sorted(report["nodes"]), ["n1", "n2", "n3"])
        self.assertIn("sent", report["network"])
        totals = report["totals"]
        for name, total in totals.items():
            self.assertEqual(
                total,
                sum(node[name] for node in report["nodes"].values()),
            )
        # The put was applied on every replica.
        self.assertEqual(totals["puts"], 3)

    def test_status_revision_key(self):
        self.client.put("a", "1")
        status = self.leader.status()
        self.assertEqual(status["revision"], 1)
        self.assertEqual(status["kv_size"], 1)


class TestMetricsSnapshots(unittest.TestCase):
    def test_snapshots_taken_counter(self):
        cluster = make_cluster(self, snapshot_threshold=5)
        client = cluster.client("alice")
        for i in range(12):
            client.put(f"k{i}", str(i))
        leader = cluster.leader()
        self.assertGreaterEqual(leader.metrics()["snapshots_taken"], 1)
        self.assertEqual(
            leader.metrics()["snapshots_taken"], leader.stats["snapshots_taken"]
        )

    def test_snapshots_installed_counter(self):
        cluster = make_cluster(self, snapshot_threshold=8)
        client = cluster.client("alice")
        leader = cluster.leader()
        lagging = next(
            n for n in cluster.nodes.values() if n.node_id != leader.node_id
        )
        cluster.isolate(lagging.node_id)
        for i in range(25):
            client.put(f"k{i:02d}", str(i))
        cluster.heal()
        self.assertTrue(cluster.run_until_converged(1000))
        self.assertGreaterEqual(lagging.metrics()["snapshots_installed"], 1)


class TestMetricsUnits(unittest.TestCase):
    def test_unknown_counter_raises(self):
        metrics = Metrics()
        with self.assertRaises(KeyError):
            metrics.inc("nope")
        with self.assertRaises(KeyError):
            metrics.get("nope")

    def test_counter_cannot_decrease(self):
        metrics = Metrics()
        with self.assertRaises(ValueError):
            metrics.inc("puts", -1)

    def test_totals_helper(self):
        totals = Metrics.totals(
            [{"puts": 2, "gets": 1}, {"puts": 3}, {"gets": 4, "batches": 1}]
        )
        self.assertEqual(totals["puts"], 5)
        self.assertEqual(totals["gets"], 5)
        self.assertEqual(totals["batches"], 1)
        self.assertEqual(totals["deletes"], 0)

    def test_dedup_replay_does_not_count(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        sm = KVStateMachine(tmp.name)
        cmd = {
            "type": "put",
            "key": "k",
            "value": "v",
            "client_id": "unit",
            "seq": 1,
            "tick": 0,
        }
        sm.apply(cmd)
        sm.apply(cmd)
        self.assertEqual(sm.metrics["puts"], 1)


class TestInvariantsPass(unittest.TestCase):
    def test_invariants_pass_healthy_cluster(self):
        cluster = make_cluster(self)
        client = cluster.client("alice")
        client.put("a", "1")
        client.batch_put({"b": "2", "c": "3"})
        client.put("ttl", "x", ttl_ticks=5)
        cluster.step(15)
        result = check_invariants(cluster)
        self.assertTrue(result["ok"], result["violations"])
        self.assertTrue(all(result["checks"].values()))

    def test_invariants_pass_after_failover(self):
        cluster = make_cluster(self)
        client = cluster.client("alice")
        for i in range(5):
            client.put(f"k{i}", str(i))
        checker = InvariantChecker()
        cluster.add_tick_observer(lambda c: checker.observe(c))
        cluster.kill(cluster.leader().node_id)
        self.assertIsNotNone(cluster.wait_for_leader(500))
        client.put("after", "failover")
        self.assertTrue(cluster.run_until_converged(500))
        result = checker.check(cluster)
        self.assertTrue(result["ok"], result["violations"])
        self.assertGreater(checker.observations, 0)

    def test_invariants_pass_after_partition_heal(self):
        cluster = make_cluster(self)
        client = cluster.client("alice")
        client.put("stable", "1")
        checker = InvariantChecker()
        cluster.add_tick_observer(lambda c: checker.observe(c))
        leader = cluster.leader()
        others = [n for n in cluster.nodes if n != leader.node_id]
        cluster.partition([{leader.node_id}, set(others)])
        cluster.step(30)
        cluster.heal()
        self.assertTrue(cluster.run_until_converged(1000))
        result = checker.check(cluster)
        self.assertTrue(result["ok"], result["violations"])

    def test_cluster_check_invariants_convenience(self):
        cluster = make_cluster(self)
        cluster.client("alice").put("a", "1")
        self.assertTrue(cluster.check_invariants()["ok"])


class TestInvariantsDetectCorruption(unittest.TestCase):
    def setUp(self):
        self.cluster = make_cluster(self)
        self.client = self.cluster.client("alice")
        for i in range(4):
            self.client.put(f"k{i}", f"v{i}")
        self.assertTrue(self.cluster.run_until_converged(500))
        self.assertTrue(check_invariants(self.cluster)["ok"])

    def test_detects_tampered_lsm(self):
        node = next(iter(self.cluster.nodes.values()))
        node.state_machine.lsm.put("evil", "injected")
        result = check_invariants(self.cluster)
        self.assertFalse(result["ok"])
        self.assertFalse(result["checks"]["applied_state_equals_replay"])
        self.assertTrue(result["violations"])

    def test_detects_tampered_value(self):
        node = self.cluster.leader()
        node.state_machine.lsm.put("k0", "forged")
        result = check_invariants(self.cluster)
        self.assertFalse(result["checks"]["applied_state_equals_replay"])

    def test_detects_log_mismatch(self):
        leader = self.cluster.leader()
        follower = next(
            n for n in self.cluster.nodes.values() if n.node_id != leader.node_id
        )
        entry = follower.entry_at(follower.snapshot_index + 1)
        self.assertIsNotNone(entry)
        entry.command = {"type": "put", "key": "forged", "value": "x"}
        result = check_invariants(self.cluster)
        self.assertFalse(result["ok"])
        self.assertFalse(result["checks"]["log_matching"])

    def test_detects_commit_decrease(self):
        checker = InvariantChecker()
        checker.observe(self.cluster)
        node = self.cluster.leader()
        self.assertGreater(node.commit_index, 0)
        node.commit_index -= 1
        result = checker.check(self.cluster)
        self.assertFalse(result["ok"])
        self.assertFalse(result["checks"]["commit_monotonic"])

    def test_detects_revision_tamper(self):
        node = self.cluster.leader()
        node.state_machine._revision += 5
        result = check_invariants(self.cluster)
        self.assertFalse(result["checks"]["applied_state_equals_replay"])
        self.assertTrue(
            any("revision" in v for v in result["violations"])
        )

    def test_detects_commit_beyond_log(self):
        node = self.cluster.leader()
        node.commit_index = node.last_log_index + 10
        result = check_invariants(self.cluster)
        self.assertFalse(result["checks"]["commit_bounds"])


if __name__ == "__main__":
    unittest.main()
