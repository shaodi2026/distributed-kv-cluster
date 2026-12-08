"""A small LSM-tree storage engine.

Layout inside a node's data directory::

    wal.log          CRC-framed write-ahead log (one JSON record per line)
    sst-000001.json  immutable sorted string tables (newest first)
    manifest.json    which SSTables are live, in newest-first order

Writes land in the WAL (flushed + fsynced) and in the in-memory
MemTable.  When the MemTable reaches a size threshold it is flushed to
a new SSTable and the WAL is truncated.  Compaction merges every
SSTable into one and physically drops tombstones, which is safe
because the merge covers the whole key space (bottommost level).
Crash recovery reloads the SSTables from the manifest and replays the
WAL, stopping at the first record whose CRC does not verify (a torn
tail write).
"""

from __future__ import annotations

import json
import os
import zlib
from pathlib import Path
from typing import Any


def _crc(payload: bytes) -> str:
    return format(zlib.crc32(payload) & 0xFFFFFFFF, "08x")


def frame_record(record: dict[str, Any]) -> bytes:
    payload = json.dumps(record, sort_keys=True, separators=(",", ":")).encode()
    return _crc(payload).encode() + b" " + payload + b"\n"


def parse_record(line: bytes) -> dict[str, Any] | None:
    """Return the record if its CRC verifies, else ``None``."""
    line = line.strip()
    if not line:
        return None
    try:
        crc_hex, payload = line.split(b" ", 1)
    except ValueError:
        return None
    if _crc(payload) != crc_hex.decode("ascii", "replace"):
        return None
    try:
        return json.loads(payload)
    except (ValueError, UnicodeDecodeError):
        return None


class LSMStore:
    """MemTable + WAL + SSTables with compaction and recovery."""

    def __init__(self, data_dir: str | Path, memtable_threshold: int = 16) -> None:
        self.dir = Path(data_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.memtable_threshold = memtable_threshold
        self._wal_path = self.dir / "wal.log"
        self._manifest_path = self.dir / "manifest.json"
        self._memtable: dict[str, str | None] = {}
        # SSTable contents cached in memory, newest first.  Each entry is
        # a dict of key -> value (None = tombstone).
        self._sstables: list[tuple[str, dict[str, str | None]]] = []
        self._next_sst_id = 1
        self.stats = {"flushes": 0, "compactions": 0, "wal_replayed": 0}
        self._recover()

    # -- recovery -----------------------------------------------------------
    def _recover(self) -> None:
        if self._manifest_path.exists():
            manifest = json.loads(self._manifest_path.read_text())
            self._next_sst_id = manifest.get("next_sst_id", 1)
            for name in manifest.get("sstables", []):
                path = self.dir / name
                if not path.exists():
                    continue
                entries = json.loads(path.read_text())["entries"]
                self._sstables.append((name, {k: v for k, v in entries}))
        if self._wal_path.exists():
            for line in self._wal_path.read_bytes().splitlines():
                record = parse_record(line)
                if record is None:
                    break  # torn tail: stop replay here
                self._apply_to_memtable(record)
                self.stats["wal_replayed"] += 1

    def _apply_to_memtable(self, record: dict[str, Any]) -> None:
        if record["op"] == "put":
            self._memtable[record["key"]] = record["value"]
        elif record["op"] == "delete":
            self._memtable[record["key"]] = None

    # -- writes ---------------------------------------------------------------
    def put(self, key: str, value: str) -> None:
        self._append_wal({"op": "put", "key": key, "value": value})
        self._memtable[key] = value
        if len(self._memtable) >= self.memtable_threshold:
            self.flush()

    def delete(self, key: str) -> None:
        self._append_wal({"op": "delete", "key": key})
        self._memtable[key] = None
        if len(self._memtable) >= self.memtable_threshold:
            self.flush()

    def _append_wal(self, record: dict[str, Any]) -> None:
        with open(self._wal_path, "ab") as fh:
            fh.write(frame_record(record))
            fh.flush()
            os.fsync(fh.fileno())

    def _truncate_wal(self) -> None:
        with open(self._wal_path, "wb") as fh:
            fh.flush()
            os.fsync(fh.fileno())

    # -- reads ------------------------------------------------------------------
    def get(self, key: str) -> str | None:
        if key in self._memtable:
            return self._memtable[key]
        for _, table in self._sstables:  # newest first
            if key in table:
                return table[key]
        return None

    def items(self) -> dict[str, str]:
        """Merged live view: oldest SSTable first, MemTable last."""
        merged: dict[str, str | None] = {}
        for _, table in reversed(self._sstables):
            merged.update(table)
        merged.update(self._memtable)
        return {k: v for k, v in merged.items() if v is not None}

    def __len__(self) -> int:
        return len(self.items())

    # -- flush / compaction -------------------------------------------------------
    def flush(self) -> None:
        if not self._memtable:
            return
        entries = sorted(self._memtable.items())
        name = self._write_sstable(entries)
        self._sstables.insert(0, (name, dict(entries)))
        self._memtable = {}
        self._truncate_wal()
        self._write_manifest()
        self.stats["flushes"] += 1

    def compact(self) -> None:
        """Merge all SSTables into one, dropping tombstones for good."""
        self.flush()
        if not self._sstables:
            return
        merged: dict[str, str | None] = {}
        for _, table in reversed(self._sstables):  # oldest first
            merged.update(table)
        live = sorted((k, v) for k, v in merged.items() if v is not None)
        old_names = [name for name, _ in self._sstables]
        self._sstables = []
        if live:
            name = self._write_sstable(live)
            self._sstables = [(name, dict(live))]
        for name in old_names:
            (self.dir / name).unlink(missing_ok=True)
        self._write_manifest()
        self.stats["compactions"] += 1

    def _write_sstable(self, entries: list[tuple[str, str | None]]) -> str:
        name = f"sst-{self._next_sst_id:06d}.json"
        self._next_sst_id += 1
        tmp = self.dir / (name + ".tmp")
        tmp.write_text(json.dumps({"entries": entries}))
        tmp.replace(self.dir / name)
        return name

    def _write_manifest(self) -> None:
        tmp = self.dir / "manifest.json.tmp"
        tmp.write_text(
            json.dumps(
                {
                    "next_sst_id": self._next_sst_id,
                    "sstables": [name for name, _ in self._sstables],
                }
            )
        )
        tmp.replace(self._manifest_path)

    # -- snapshots ------------------------------------------------------------------
    def snapshot_data(self) -> dict[str, str]:
        return self.items()

    def install_snapshot(self, data: dict[str, str]) -> None:
        old_names = [name for name, _ in self._sstables]
        self._sstables = []
        self._memtable = {}
        if data:
            entries = sorted(data.items())
            name = self._write_sstable(entries)
            self._sstables = [(name, dict(entries))]
        for name in old_names:
            (self.dir / name).unlink(missing_ok=True)
        self._truncate_wal()
        self._write_manifest()

    # -- introspection ----------------------------------------------------------------
    @property
    def sstable_count(self) -> int:
        return len(self._sstables)

    @property
    def memtable_size(self) -> int:
        return len(self._memtable)

    def sstable_entries(self) -> list[list[tuple[str, str | None]]]:
        """Raw SSTable contents (newest first), tombstones included."""
        return [sorted(table.items()) for _, table in self._sstables]
