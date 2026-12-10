import os
import random
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from support import make_cluster  # noqa: E402

from dkv_cluster.state_machine import KVStateMachine  # noqa: E402


class TestTTLBasics(unittest.TestCase):
    def setUp(self):
        self.cluster = make_cluster(self)
        self.client = self.cluster.client("alice")

    def test_put_with_ttl_visible_before_deadline(self):
        self.client.put("session", "token", ttl_ticks=50)
        self.assertEqual(self.client.get("session"), "token")

    def test_put_with_ttl_expires_after_deadline(self):
        self.client.put("session", "token", ttl_ticks=8)
        self.cluster.step(20)
        self.assertIsNone(self.client.get("session"))

    def test_ttl_zero_immediately_invisible(self):
        self.client.put("flash", "gone", ttl_ticks=0)
        self.assertIsNone(self.client.get("flash"))

    def test_plain_put_clears_lease(self):
        self.client.put("k", "v1", ttl_ticks=6)
        self.client.put("k", "v2")
        self.cluster.step(20)
        self.assertEqual(self.client.get("k"), "v2")
        leader = self.cluster.leader()
        self.assertIsNone(leader.state_machine.lease_for("k"))

    def test_put_with_new_ttl_replaces_lease(self):
        self.client.put("k", "v1", ttl_ticks=6)
        self.client.put("k", "v2", ttl_ticks=100)
        self.cluster.step(20)
        self.assertEqual(self.client.get("k"), "v2")
        self.cluster.step(100)
        self.assertIsNone(self.client.get("k"))

    def test_delete_clears_lease(self):
        self.client.put("k", "v1", ttl_ticks=6)
        self.assertTrue(self.client.delete("k"))
        self.client.put("k", "v2")
        self.cluster.step(20)
        self.assertEqual(self.client.get("k"), "v2")

    def test_cas_with_ttl_sets_lease(self):
        self.assertTrue(self.client.cas("k", None, "v", ttl_ticks=8))
        self.assertEqual(self.client.get("k"), "v")
        self.cluster.step(20)
        self.assertIsNone(self.client.get("k"))

    def test_cas_without_ttl_clears_lease(self):
        self.client.put("k", "v1", ttl_ticks=6)
        self.assertTrue(self.client.cas("k", "v1", "v2"))
        self.cluster.step(20)
        self.assertEqual(self.client.get("k"), "v2")

    def test_cas_on_expired_key_sees_absent(self):
        self.client.put("k", "v1", ttl_ticks=5)
        self.cluster.step(15)
        self.assertFalse(self.client.cas("k", "v1", "v2"))
        self.assertTrue(self.client.cas("k", None, "v2"))
        self.assertEqual(self.client.get("k"), "v2")

    def test_delete_expired_key_reports_not_existed(self):
        self.client.put("k", "v1", ttl_ticks=5)
        self.cluster.step(15)
        self.assertFalse(self.client.delete("k"))

    def test_expired_key_excluded_from_scan_and_kv_items(self):
        self.client.put("keep", "1")
        self.client.put("drop", "2", ttl_ticks=5)
        self.cluster.step(15)
        self.assertEqual(self.client.scan(""), [("keep", "1")])
        leader = self.cluster.leader()
        self.assertEqual(
            leader.state_machine.kv_items(now=self.cluster.clock.now),
            {"keep": "1"},
        )

    def test_expire_entry_removes_key_physically(self):
        self.client.put("k", "v", ttl_ticks=5)
        self.cluster.step(20)
        self.assertTrue(self.cluster.run_until_converged(500))
        leader = self.cluster.leader()
        self.assertIsNone(leader.state_machine.lsm.get("k"))
        self.assertIsNone(leader.state_machine.lease_for("k"))

    def test_negative_ttl_rejected(self):
        with self.assertRaises(ValueError):
            self.client.put("k", "v", ttl_ticks=-1)
        with self.assertRaises(ValueError):
            self.client.cas("k", None, "v", ttl_ticks=-3)

    def test_expiration_bumps_revision_and_emits_event(self):
        self.client.put("k", "v", ttl_ticks=5)
        self.cluster.step(20)
        events, revision = self.client.poll_events(0)
        self.assertEqual(
            [(e["type"], e["key"], e["value"]) for e in events],
            [("put", "k", "v"), ("expire", "k", None)],
        )
        self.assertEqual(revision, 2)


class TestTTLReplication(unittest.TestCase):
    def test_ttl_replicated_to_followers(self):
        cluster = make_cluster(self)
        client = cluster.client("alice")
        now0 = cluster.clock.now
        client.put("shared", "v", ttl_ticks=500)
        self.assertTrue(cluster.run_until_converged(500))
        for node in cluster.nodes.values():
            self.assertEqual(
                node.state_machine.lease_for("shared"), now0 + 500
            )
            self.assertEqual(
                node.state_machine.get("shared", now=cluster.clock.now), "v"
            )

    def test_ttl_survives_leader_failover(self):
        cluster = make_cluster(self)
        client = cluster.client("alice")
        client.put("k", "v", ttl_ticks=40)
        old_leader = cluster.leader()
        cluster.kill(old_leader.node_id)
        new_leader = cluster.wait_for_leader(500)
        self.assertIsNotNone(new_leader)
        cluster.step(60)
        self.assertIsNone(client.get("k"))
        self.assertGreaterEqual(new_leader.metrics()["expirations"], 1)

    def test_ttl_survives_snapshot_and_install(self):
        cluster = make_cluster(self, snapshot_threshold=8)
        client = cluster.client("alice")
        leader = cluster.leader()
        lagging = next(
            n for n in cluster.nodes.values() if n.node_id != leader.node_id
        )
        cluster.isolate(lagging.node_id)
        now0 = cluster.clock.now
        client.put("lease-key", "v", ttl_ticks=1000)
        for i in range(20):
            client.put(f"bulk-{i:02d}", f"value-{i}")
        self.assertGreater(leader.snapshot_index, 0)
        self.assertIn("__ttl__:lease-key", leader._snapshot_data)
        cluster.heal()
        self.assertTrue(cluster.run_until_converged(1000))
        self.assertEqual(
            lagging.state_machine.lease_for("lease-key"), now0 + 1000
        )
        self.assertEqual(client.get("lease-key"), "v")


class TestTTLStateMachineUnits(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.sm = KVStateMachine(self.tmp.name)

    def _put(self, key, value, seq, expire_at=None, tick=0):
        cmd = {
            "type": "put",
            "key": key,
            "value": value,
            "client_id": "unit",
            "seq": seq,
            "tick": tick,
        }
        if expire_at is not None:
            cmd["expire_at"] = expire_at
        return self.sm.apply(cmd)

    def test_get_with_now_argument(self):
        self._put("k", "v", seq=1, expire_at=10)
        self.assertEqual(self.sm.get("k", now=9), "v")
        self.assertIsNone(self.sm.get("k", now=10))
        self.assertEqual(self.sm.get("k"), "v")  # no clock: raw value

    def test_stale_expire_entry_does_not_delete_newer_put(self):
        self._put("k", "v1", seq=1, expire_at=10)
        self._put("k", "v2", seq=2, expire_at=100)
        result = self.sm.apply(
            {"type": "expire", "key": "k", "expire_at": 10, "tick": 10}
        )
        self.assertEqual(result, {"ok": True, "expired": False})
        self.assertEqual(self.sm.get("k", now=50), "v2")
        result = self.sm.apply(
            {"type": "expire", "key": "k", "expire_at": 100, "tick": 100}
        )
        self.assertEqual(result, {"ok": True, "expired": True})
        self.assertIsNone(self.sm.get("k", now=100))

    def test_expire_without_lease_is_noop(self):
        self._put("k", "v", seq=1)
        result = self.sm.apply(
            {"type": "expire", "key": "k", "expire_at": 5, "tick": 5}
        )
        self.assertEqual(result, {"ok": True, "expired": False})
        self.assertEqual(self.sm.get("k"), "v")
        self.assertEqual(self.sm.revision, 1)


class TestTTLRandomModel(unittest.TestCase):
    """Random op sequences checked against an independent TTL model."""

    def test_random_ttl_against_reference_model(self):
        for seed in range(5):
            with self.subTest(seed=seed):
                self._run_seed(seed)

    def _run_seed(self, seed):
        cluster = make_cluster(self, seed=100 + seed)
        client = cluster.client("model-client")
        rng = random.Random(seed * 7919 + 13)
        keys = [f"k{i}" for i in range(6)]
        model: dict[str, tuple[str, int | None]] = {}

        def visible(key, now):
            entry = model.get(key)
            if entry is None:
                return None
            value, expire_at = entry
            if expire_at is not None and expire_at <= now:
                return None
            return value

        for step_i in range(60):
            op = rng.choice(
                ["put", "put", "put_ttl", "delete", "cas", "get", "scan", "step"]
            )
            key = rng.choice(keys)
            if op == "step":
                cluster.step(rng.randint(1, 5))
                continue
            if op == "put":
                client.put(key, f"v{step_i}")
                model[key] = (f"v{step_i}", None)
            elif op == "put_ttl":
                ttl = rng.choice([0, 2, 5, 9, 20])
                now0 = cluster.clock.now
                client.put(key, f"v{step_i}", ttl_ticks=ttl)
                model[key] = (f"v{step_i}", now0 + ttl)
            elif op == "delete":
                expected = visible(key, cluster.clock.now) is not None
                self.assertEqual(client.delete(key), expected)
                model.pop(key, None)
            elif op == "cas":
                now0 = cluster.clock.now
                current = visible(key, now0)
                expected = current if rng.random() < 0.6 else "bogus"
                ttl = rng.choice([None, 3, 12])
                predicted = current == expected
                got = client.cas(key, expected, f"v{step_i}", ttl_ticks=ttl)
                self.assertEqual(got, predicted)
                if predicted:
                    model[key] = (
                        f"v{step_i}",
                        now0 + ttl if ttl is not None else None,
                    )
            elif op == "get":
                got = client.get(key)
                self.assertEqual(got, visible(key, cluster.clock.now))
            elif op == "scan":
                got = dict(client.scan("", limit=None))
                now = cluster.clock.now
                expected = {
                    k: visible(k, now)
                    for k in keys
                    if visible(k, now) is not None
                }
                self.assertEqual(got, expected)
            probe = rng.choice(keys)
            self.assertEqual(
                client.get(probe), visible(probe, cluster.clock.now)
            )
        now = cluster.clock.now
        self.assertEqual(
            dict(client.scan("", limit=None)),
            {k: visible(k, now) for k in keys if visible(k, now) is not None},
        )


if __name__ == "__main__":
    unittest.main()
