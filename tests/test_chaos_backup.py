import json
import os
import random
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from support import make_cluster  # noqa: E402

from dkv_cluster import (  # noqa: E402
    Cluster,
    load_backup,
    random_fault_plan,
    restore_backup,
    restore_into,
    run_chaos,
)


class TestChaosRunner(unittest.TestCase):
    def test_chaos_kill_and_restart_plan(self):
        cluster = make_cluster(self)
        leader_id = cluster.leader().node_id
        report = run_chaos(
            cluster,
            [(5, "kill", leader_id), (40, "restart", leader_id)],
            workload=[(10, ("put", "a", "1")), (60, ("get", "a"))],
        )
        self.assertEqual(report["actions_applied"], 2)
        self.assertEqual(report["ops_succeeded"], 2)
        self.assertTrue(report["invariants_ok"], report["violations"])
        self.assertTrue(report["converged"])
        self.assertEqual(report["final_kv"], {"a": "1"})

    def test_chaos_actions_applied_at_right_ticks(self):
        cluster = make_cluster(self)
        leader_id = cluster.leader().node_id
        target = next(n for n in cluster.nodes if n != leader_id)
        start = cluster.clock.now
        alive_by_tick = {}

        def record(c):
            alive_by_tick[c.clock.now - start] = c.nodes[target].alive

        cluster.add_tick_observer(record)
        report = run_chaos(
            cluster,
            [(4, "kill", target)],
            workload=[(10, ("put", "a", "1"))],
        )
        self.assertEqual(report["actions_applied"], 1)
        # The test observer runs before the chaos observer each tick:
        # at tick 4 the node is still alive, at tick 5 it is dead.
        self.assertTrue(alive_by_tick[4])
        self.assertFalse(alive_by_tick[5])
        self.assertTrue(report["converged"])

    def test_chaos_dict_plan_entries(self):
        cluster = make_cluster(self)
        leader_id = cluster.leader().node_id
        report = run_chaos(
            cluster,
            [
                {"tick": 3, "action": "drop_rate", "rate": 0.1},
                {"tick": 20, "action": "drop_rate", "rate": 0.0},
                {"tick": 25, "action": "isolate", "node": leader_id},
                {"tick": 60, "action": "heal"},
            ],
            workload=[(30, ("put", "x", "1")), (70, ("get", "x"))],
        )
        self.assertEqual(report["actions_applied"], 4)
        self.assertTrue(report["invariants_ok"], report["violations"])
        self.assertTrue(report["converged"])

    def test_chaos_partition_majority_keeps_working(self):
        cluster = make_cluster(self)
        leader_id = cluster.leader().node_id
        others = sorted(n for n in cluster.nodes if n != leader_id)
        report = run_chaos(
            cluster,
            [
                (2, "partition", [[leader_id], others]),
                (80, "heal"),
            ],
            workload=[(10, ("put", "maj", "1")), (90, ("get", "maj"))],
        )
        self.assertEqual(report["ops_succeeded"], 2)
        self.assertTrue(report["converged"])
        self.assertEqual(report["final_kv"].get("maj"), "1")

    def test_chaos_failed_ops_recorded_not_fatal(self):
        cluster = make_cluster(self)
        nodes = sorted(cluster.nodes)
        report = run_chaos(
            cluster,
            [(0, "partition", [[n] for n in nodes])],
            workload=[(2, ("put", "never", "commits"))],
            max_ticks=400,
        )
        self.assertEqual(report["ops_failed"], 1)
        self.assertEqual(report["ops_succeeded"], 0)
        self.assertTrue(report["converged"])  # settle heals the partition
        self.assertTrue(report["invariants_ok"], report["violations"])

    def test_chaos_report_final_kv_matches_leader(self):
        cluster = make_cluster(self)
        report = run_chaos(
            cluster,
            [(5, "delay", 2, 1)],
            workload=[(3, ("put", "a", "1")), (6, ("put", "b", "2"))],
        )
        leader = cluster.leader()
        self.assertEqual(
            report["final_kv"],
            leader.state_machine.kv_items(now=cluster.clock.now),
        )
        self.assertGreater(report["metrics"]["puts"], 0)

    def test_chaos_invalid_action_rejected(self):
        cluster = make_cluster(self)
        with self.assertRaises(ValueError):
            run_chaos(cluster, [(1, "explode", "n1")])

    def test_chaos_via_cluster_convenience(self):
        cluster = make_cluster(self)
        report = cluster.run_chaos(
            [(2, "heal")], workload=[(1, ("put", "a", "1"))]
        )
        self.assertTrue(report["converged"])
        self.assertTrue(report["invariants_ok"])


class TestRandomFaultPlan(unittest.TestCase):
    def test_random_fault_plan_deterministic(self):
        a = random_fault_plan(7, ["n1", "n2", "n3"], ticks=50, n_actions=5)
        b = random_fault_plan(7, ["n1", "n2", "n3"], ticks=50, n_actions=5)
        self.assertEqual(a, b)

    def test_random_fault_plan_shape(self):
        plan = random_fault_plan(11, ["n1", "n2", "n3"], ticks=80, n_actions=6)
        self.assertEqual(len(plan), 6)
        ticks = [entry[0] for entry in plan]
        self.assertEqual(ticks, sorted(ticks))
        self.assertTrue(all(0 <= t <= 80 for t in ticks))
        valid = {"kill", "restart", "partition", "isolate", "heal", "drop_rate", "delay"}
        self.assertTrue(all(entry[1] in valid for entry in plan))

    def test_random_fault_plan_differs_by_seed(self):
        a = random_fault_plan(1, ["n1", "n2", "n3"])
        b = random_fault_plan(2, ["n1", "n2", "n3"])
        self.assertNotEqual(a, b)


class TestChaosSeededRuns(unittest.TestCase):
    def test_30_seeded_chaos_runs(self):
        for seed in range(30):
            with self.subTest(seed=seed):
                self._run_seed(seed)

    def _run_seed(self, seed):
        cluster = make_cluster(self, seed=500 + seed)
        rng = random.Random(seed * 31 + 7)
        keys = [f"k{i}" for i in range(5)]
        workload = []
        for _ in range(10):
            tick = rng.randint(0, 80)
            kind = rng.choice(["put", "put_ttl", "get", "delete", "cas"])
            key = rng.choice(keys)
            if kind == "put":
                op = ("put", key, f"v{rng.randint(0, 999)}")
            elif kind == "put_ttl":
                op = ("put_ttl", key, f"v{rng.randint(0, 999)}", rng.choice([10, 50, 500]))
            elif kind == "get":
                op = ("get", key)
            elif kind == "delete":
                op = ("delete", key)
            else:
                op = ("cas", key, None, f"v{rng.randint(0, 999)}")
            workload.append((tick, op))
        plan = random_fault_plan(seed, ["n1", "n2", "n3"], ticks=80, n_actions=5)
        report = run_chaos(cluster, plan, workload=workload, max_ticks=300, settle_ticks=400)
        self.assertTrue(report["invariants_ok"], report["violations"])
        self.assertEqual(report["violations"], [])
        self.assertTrue(report["converged"])


class TestBackupRestore(unittest.TestCase):
    def _export(self, cluster):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = os.path.join(tmp.name, "backup.json")
        backup = cluster.export_backup(path)
        return path, backup

    def test_backup_export_format_fields(self):
        cluster = make_cluster(self)
        client = cluster.client("alice")
        client.put("a", "1")
        path, backup = self._export(cluster)
        self.assertEqual(backup["format"], "dkv-backup/1")
        self.assertEqual(backup["members"], ["n1", "n2", "n3"])
        self.assertEqual(backup["kv"], {"a": "1"})
        self.assertEqual(backup["revision"], 1)
        self.assertIn("a", backup["state"])
        with open(path) as fh:
            on_disk = json.load(fh)
        self.assertEqual(on_disk["format"], "dkv-backup/1")

    def test_backup_restore_round_trip_random_workload(self):
        cluster = make_cluster(self, seed=77)
        client = cluster.client("alice")
        rng = random.Random(1234)
        keys = [f"k{i}" for i in range(8)]
        for i in range(30):
            op = rng.choice(["put", "put_ttl", "delete", "cas", "batch"])
            key = rng.choice(keys)
            if op == "put":
                client.put(key, f"v{i}")
            elif op == "put_ttl":
                client.put(key, f"v{i}", ttl_ticks=100000)
            elif op == "delete":
                client.delete(key)
            elif op == "cas":
                client.cas(key, client.get(key), f"v{i}")
            else:
                client.batch_put({rng.choice(keys): f"b{i}", rng.choice(keys): f"b{i}x"})
        self.assertTrue(cluster.run_until_converged(1000))
        path, backup = self._export(cluster)
        restore_dir = tempfile.TemporaryDirectory()
        self.addCleanup(restore_dir.cleanup)
        restored = restore_backup(path, restore_dir.name, seed=9)
        leader = restored.leader()
        self.assertEqual(
            leader.state_machine.kv_items(now=restored.clock.now), backup["kv"]
        )
        self.assertEqual(leader.state_machine.revision, backup["revision"])
        self.assertTrue(restored.check_invariants()["ok"])
        new_client = restored.client("after-restore")
        new_client.put("fresh", "works")
        self.assertEqual(new_client.get("fresh"), "works")

    def test_restore_into_existing_cluster_replaces_state(self):
        source = make_cluster(self, seed=31)
        source_client = source.client("alice")
        source_client.put("from-source", "yes")
        path, backup = self._export(source)

        target = make_cluster(self, seed=32)
        target_client = target.client("bob")
        target_client.put("target-only", "old")
        restore_into(target, path)
        leader = target.leader()
        self.assertEqual(
            leader.state_machine.kv_items(now=target.clock.now), backup["kv"]
        )
        self.assertIsNone(target_client.get("target-only"))

    def test_restore_then_more_writes_work(self):
        source = make_cluster(self)
        source.client("alice").put("a", "1")
        path, _ = self._export(source)
        restore_dir = tempfile.TemporaryDirectory()
        self.addCleanup(restore_dir.cleanup)
        restored = restore_backup(path, restore_dir.name)
        client = restored.client("writer")
        client.put("b", "2")
        client.batch_put({"c": "3", "d": "4"})
        self.assertEqual(client.scan("", limit=None), [
            ("a", "1"), ("b", "2"), ("c", "3"), ("d", "4"),
        ])

    def test_restore_idempotent(self):
        source = make_cluster(self)
        source.client("alice").put("a", "1")
        path, backup = self._export(source)
        target = make_cluster(self, seed=55)
        restore_into(target, path)
        restore_into(target, path)
        leader = target.leader()
        self.assertEqual(leader.state_machine.revision, backup["revision"])
        self.assertEqual(
            leader.state_machine.kv_items(now=target.clock.now), backup["kv"]
        )

    def test_backup_ttl_lease_survives_restore(self):
        source = make_cluster(self)
        client = source.client("alice")
        now0 = source.clock.now
        client.put("leased", "v", ttl_ticks=40)
        path, _ = self._export(source)
        restore_dir = tempfile.TemporaryDirectory()
        self.addCleanup(restore_dir.cleanup)
        restored = restore_backup(path, restore_dir.name)
        leader = restored.leader()
        self.assertEqual(leader.state_machine.lease_for("leased"), now0 + 40)
        restored_client = restored.client("reader")
        self.assertEqual(restored_client.get("leased"), "v")
        restored.step(80)
        self.assertIsNone(restored_client.get("leased"))

    def test_backup_revision_preserved(self):
        source = make_cluster(self)
        client = source.client("alice")
        client.batch_put({"a": "1", "b": "2"})
        client.delete("a")
        path, backup = self._export(source)
        self.assertEqual(backup["revision"], 3)
        restore_dir = tempfile.TemporaryDirectory()
        self.addCleanup(restore_dir.cleanup)
        restored = restore_backup(path, restore_dir.name)
        self.assertEqual(restored.leader().status()["revision"], 3)
        events, revision = restored.client("w").poll_events(0)
        self.assertEqual(events, [])  # feed cleared by restore
        self.assertEqual(revision, 3)

    def test_load_backup_rejects_bad_format(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = os.path.join(tmp.name, "bad.json")
        with open(path, "w") as fh:
            json.dump({"format": "something-else"}, fh)
        with self.assertRaises(ValueError):
            load_backup(path)

    def test_export_backup_requires_leader(self):
        cluster = make_cluster(self)
        for node_id in list(cluster.nodes):
            cluster.kill(node_id)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        with self.assertRaises(RuntimeError):
            cluster.export_backup(os.path.join(tmp.name, "b.json"))

    def test_restore_backup_custom_membership(self):
        source = make_cluster(self)
        source.client("alice").put("a", "1")
        path, _ = self._export(source)
        restore_dir = tempfile.TemporaryDirectory()
        self.addCleanup(restore_dir.cleanup)
        restored = restore_backup(
            path, restore_dir.name, node_ids=["x1", "x2", "x3", "x4", "x5"]
        )
        self.assertEqual(sorted(restored.nodes), ["x1", "x2", "x3", "x4", "x5"])
        self.assertEqual(restored.client("r").get("a"), "1")


if __name__ == "__main__":
    unittest.main()
