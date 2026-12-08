import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dkv_cluster.lsm import LSMStore, frame_record  # noqa: E402


class TestLSMStore(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = self.tmp.name

    def test_put_get_delete(self):
        store = LSMStore(self.dir)
        self.assertIsNone(store.get("missing"))
        store.put("a", "1")
        store.put("b", "2")
        self.assertEqual(store.get("a"), "1")
        store.put("a", "3")
        self.assertEqual(store.get("a"), "3")
        store.delete("a")
        self.assertIsNone(store.get("a"))
        self.assertEqual(store.items(), {"b": "2"})

    def test_flush_to_sstable_and_read_through(self):
        store = LSMStore(self.dir, memtable_threshold=3)
        store.put("k1", "v1")
        store.put("k2", "v2")
        store.put("k3", "v3")  # triggers flush
        self.assertEqual(store.sstable_count, 1)
        self.assertEqual(store.memtable_size, 0)
        self.assertEqual(store.get("k2"), "v2")
        store.put("k2", "v2-new")  # MemTable shadows SSTable
        self.assertEqual(store.get("k2"), "v2-new")

    def test_compaction_purges_tombstones(self):
        store = LSMStore(self.dir, memtable_threshold=2)
        store.put("keep", "yes")
        store.put("drop", "x")
        store.delete("drop")
        store.put("other", "y")
        store.compact()
        self.assertEqual(store.sstable_count, 1)
        entries = store.sstable_entries()[0]
        self.assertNotIn(("drop", None), entries)
        self.assertEqual(dict(entries), {"keep": "yes", "other": "y"})
        self.assertIsNone(store.get("drop"))

    def test_crash_recovery_replays_wal_and_sstables(self):
        store = LSMStore(self.dir, memtable_threshold=3)
        store.put("s1", "in-sstable")
        store.put("s2", "also")
        store.put("s3", "flushed")  # flush happens here
        store.put("w1", "only-in-wal")
        store.delete("s1")
        del store  # simulate crash: no clean shutdown

        recovered = LSMStore(self.dir, memtable_threshold=3)
        self.assertEqual(recovered.get("s2"), "also")
        self.assertEqual(recovered.get("w1"), "only-in-wal")
        self.assertIsNone(recovered.get("s1"))
        self.assertGreaterEqual(recovered.stats["wal_replayed"], 2)

    def test_torn_wal_tail_is_ignored(self):
        store = LSMStore(self.dir)
        store.put("good", "1")
        wal = os.path.join(self.dir, "wal.log")
        with open(wal, "ab") as fh:
            fh.write(b"deadbeef {not-json\n")
            fh.write(frame_record({"op": "put", "key": "after", "value": "x"}))
        recovered = LSMStore(self.dir)
        self.assertEqual(recovered.get("good"), "1")
        self.assertIsNone(recovered.get("after"))

    def test_install_snapshot_replaces_contents(self):
        store = LSMStore(self.dir, memtable_threshold=2)
        store.put("old", "data")
        store.put("older", "data")
        store.install_snapshot({"fresh": "snapshot"})
        self.assertIsNone(store.get("old"))
        self.assertEqual(store.get("fresh"), "snapshot")
        recovered = LSMStore(self.dir)
        self.assertEqual(recovered.items(), {"fresh": "snapshot"})


if __name__ == "__main__":
    unittest.main()
