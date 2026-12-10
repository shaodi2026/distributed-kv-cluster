import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from support import make_cluster  # noqa: E402

from dkv_cluster.state_machine import KVStateMachine  # noqa: E402


class TestWatchEvents(unittest.TestCase):
    def setUp(self):
        self.cluster = make_cluster(self)
        self.client = self.cluster.client("alice")

    def test_put_event_fields(self):
        tick = self.cluster.clock.now
        self.client.put("color", "blue")
        events, revision = self.client.poll_events(0)
        self.assertEqual(revision, 1)
        self.assertEqual(len(events), 1)
        event = events[0]
        self.assertEqual(event["revision"], 1)
        self.assertEqual(event["type"], "put")
        self.assertEqual(event["key"], "color")
        self.assertEqual(event["value"], "blue")
        self.assertEqual(event["tick"], tick)

    def test_delete_event(self):
        self.client.put("k", "v")
        self.client.delete("k")
        events, _ = self.client.poll_events(0)
        self.assertEqual(
            [(e["type"], e["key"], e["value"]) for e in events],
            [("put", "k", "v"), ("delete", "k", None)],
        )

    def test_cas_success_event_and_failed_cas_no_event(self):
        self.client.put("k", "1")
        self.assertTrue(self.client.cas("k", "1", "2"))
        self.assertFalse(self.client.cas("k", "1", "3"))
        events, revision = self.client.poll_events(0)
        self.assertEqual(
            [(e["type"], e["value"]) for e in events],
            [("put", "1"), ("cas", "2")],
        )
        self.assertEqual(revision, 2)

    def test_delete_missing_no_event(self):
        self.assertFalse(self.client.delete("ghost"))
        events, revision = self.client.poll_events(0)
        self.assertEqual(events, [])
        self.assertEqual(revision, 0)

    def test_batch_events_in_item_order(self):
        self.client.batch_put([("c", "3"), ("a", "1"), ("b", "2")])
        events, _ = self.client.poll_events(0)
        self.assertEqual(
            [(e["revision"], e["type"], e["key"]) for e in events],
            [(1, "batch_put", "c"), (2, "batch_put", "a"), (3, "batch_put", "b")],
        )

    def test_poll_events_since_revision_slices(self):
        self.client.put("a", "1")
        self.client.put("b", "2")
        self.client.put("c", "3")
        events, revision = self.client.poll_events(1)
        self.assertEqual([e["key"] for e in events], ["b", "c"])
        self.assertEqual(revision, 3)
        events, _ = self.client.poll_events(3)
        self.assertEqual(events, [])

    def test_poll_events_key_filter(self):
        self.client.put("a", "1")
        self.client.put("b", "2")
        self.client.put("a", "3")
        events, _ = self.client.poll_events(0, key="a")
        self.assertEqual([e["value"] for e in events], ["1", "3"])

    def test_poll_events_prefix_filter(self):
        self.client.batch_put({"user:1": "a", "order:1": "x", "user:2": "b"})
        events, _ = self.client.poll_events(0, prefix="user:")
        self.assertEqual([e["key"] for e in events], ["user:1", "user:2"])

    def test_poll_events_returns_current_revision(self):
        self.client.put("a", "1")
        _, revision = self.client.poll_events(0)
        leader = self.cluster.leader()
        self.assertEqual(revision, leader.state_machine.revision)
        self.assertEqual(leader.status()["revision"], revision)

    def test_negative_since_revision_rejected(self):
        with self.assertRaises(ValueError):
            self.client.poll_events(-1)


class TestWatcher(unittest.TestCase):
    def setUp(self):
        self.cluster = make_cluster(self)
        self.client = self.cluster.client("alice")

    def test_watcher_poll_advances_cursor(self):
        watcher = self.client.watcher(since_revision=0)
        self.client.put("a", "1")
        first = watcher.poll()
        self.assertEqual([e["key"] for e in first], ["a"])
        self.assertEqual(watcher.poll(), [])
        self.client.put("b", "2")
        second = watcher.poll()
        self.assertEqual([e["key"] for e in second], ["b"])
        self.assertEqual(watcher.revision, 2)

    def test_watcher_starts_at_current_revision_by_default(self):
        self.client.put("old", "1")
        watcher = self.client.watcher()
        self.assertEqual(watcher.poll(), [])
        self.client.put("new", "2")
        self.assertEqual([e["key"] for e in watcher.poll()], ["new"])

    def test_watcher_replay_from_zero(self):
        self.client.put("a", "1")
        self.client.put("b", "2")
        watcher = self.client.watcher(since_revision=0)
        self.assertEqual([e["key"] for e in watcher.poll()], ["a", "b"])

    def test_watcher_key_filter(self):
        watcher = self.client.watcher(key="watched", since_revision=0)
        self.client.put("other", "1")
        self.client.put("watched", "2")
        events = watcher.poll()
        self.assertEqual([(e["key"], e["value"]) for e in events], [("watched", "2")])

    def test_watcher_prefix_filter(self):
        watcher = self.client.watcher(prefix="user:", since_revision=0)
        self.client.batch_put({"user:1": "a", "order:1": "x"})
        self.assertEqual([e["key"] for e in watcher.poll()], ["user:1"])


class TestWatchFailoverAndSnapshots(unittest.TestCase):
    def test_watch_after_failover(self):
        cluster = make_cluster(self)
        client = cluster.client("alice")
        client.put("a", "1")
        client.put("b", "2")
        old_leader = cluster.leader()
        cluster.kill(old_leader.node_id)
        self.assertIsNotNone(cluster.wait_for_leader(500))
        client.put("c", "3")
        events, revision = client.poll_events(0)
        self.assertEqual([e["key"] for e in events], ["a", "b", "c"])
        self.assertEqual(revision, 3)

    def test_events_survive_leader_snapshot(self):
        cluster = make_cluster(self, snapshot_threshold=4)
        client = cluster.client("alice")
        for i in range(10):
            client.put(f"k{i}", str(i))
        leader = cluster.leader()
        self.assertGreater(leader.snapshot_index, 0)
        events, revision = client.poll_events(0)
        self.assertEqual(len(events), 10)
        self.assertEqual(revision, 10)

    def test_revision_persists_across_node_restart(self):
        cluster = make_cluster(self)
        client = cluster.client("alice")
        client.put("a", "1")
        client.put("b", "2")
        leader = cluster.leader()
        follower = next(
            n for n in cluster.nodes.values() if n.node_id != leader.node_id
        )
        self.assertTrue(cluster.run_until_converged(500))
        restarted = cluster.restart(follower.node_id)
        self.assertEqual(restarted.state_machine.revision, 2)


class TestWatchReferenceStream(unittest.TestCase):
    """The full event stream must equal an independently built reference."""

    def test_event_stream_equals_committed_op_reference(self):
        cluster = make_cluster(self)
        client = cluster.client("alice")
        expected: list[tuple] = []
        revision = 0

        def expect(event_type, key, value, tick):
            nonlocal revision
            revision += 1
            expected.append((revision, event_type, key, value, tick))

        tick = cluster.clock.now
        client.put("a", "1")
        expect("put", "a", "1", tick)

        tick = cluster.clock.now
        client.put("b", "2")
        expect("put", "b", "2", tick)

        tick = cluster.clock.now
        self.assertTrue(client.cas("a", "1", "9"))
        expect("cas", "a", "9", tick)

        self.assertFalse(client.cas("a", "1", "x"))  # failed: no event
        self.assertFalse(client.delete("ghost"))  # missing: no event

        tick = cluster.clock.now
        self.assertTrue(client.delete("b"))
        expect("delete", "b", None, tick)

        tick = cluster.clock.now
        client.batch_put([("c", "3"), ("d", "4"), ("a", "5")])
        expect("batch_put", "c", "3", tick)
        expect("batch_put", "d", "4", tick)
        expect("batch_put", "a", "5", tick)

        tick = cluster.clock.now
        client.put("e", "6", ttl_ticks=6)
        expect("put", "e", "6", tick)
        expire_at = tick + 6

        # The leader stamps the expire entry at the first tick at or
        # after the deadline once the lease is applied.
        leader = cluster.leader()
        gen_tick = None
        for _ in range(60):
            cluster.step(1)
            if gen_tick is None and cluster.clock.now >= expire_at:
                gen_tick = cluster.clock.now
            events, _ = leader.state_machine.events_since(revision)
            if events:
                break
        self.assertIsNotNone(gen_tick)
        expect("expire", "e", None, gen_tick)

        events, current = client.poll_events(0)
        self.assertEqual(current, revision)
        got = [
            (e["revision"], e["type"], e["key"], e["value"], e["tick"])
            for e in events
        ]
        self.assertEqual(got, expected)


class TestWatchStateMachineUnits(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.sm = KVStateMachine(self.tmp.name)

    def test_dedup_replay_produces_no_event(self):
        cmd = {
            "type": "put",
            "key": "k",
            "value": "v",
            "client_id": "unit",
            "seq": 3,
            "tick": 0,
        }
        self.sm.apply(cmd)
        self.sm.apply(cmd)
        events, revision = self.sm.events_since(0)
        self.assertEqual(len(events), 1)
        self.assertEqual(revision, 1)

    def test_install_snapshot_clears_events_keeps_revision(self):
        self.sm.apply(
            {
                "type": "put",
                "key": "k",
                "value": "v",
                "client_id": "unit",
                "seq": 1,
                "tick": 0,
            }
        )
        snapshot = self.sm.snapshot()
        other_dir = tempfile.TemporaryDirectory()
        self.addCleanup(other_dir.cleanup)
        other = KVStateMachine(other_dir.name)
        other.install_snapshot(snapshot)
        self.assertEqual(other.revision, 1)
        self.assertEqual(other.events_since(0), ([], 1))
        self.assertEqual(other.get("k"), "v")


if __name__ == "__main__":
    unittest.main()
