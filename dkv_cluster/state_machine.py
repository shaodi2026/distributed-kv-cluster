"""The replicated key-value state machine.

Every Raft log entry that carries a client command is applied here, in
log order, on every node.  Exactly-once semantics come from a client
session table: each client numbers its requests with a monotonically
increasing ``seq`` and the state machine records the result of the
last applied ``seq`` per client.  A retried request (same
``(client_id, seq)``) returns the recorded result without applying the
command twice -- this is what makes a retried CAS safe.

The session table lives inside the LSM under ``__dedup__:`` keys, so
it is covered by WAL replay, SSTable flushes and Raft snapshots for
free.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .lsm import LSMStore

DEDUP_PREFIX = "__dedup__:"


class KVStateMachine:
    def __init__(self, data_dir: str | Path, memtable_threshold: int = 16) -> None:
        self.lsm = LSMStore(data_dir, memtable_threshold=memtable_threshold)

    # -- command application --------------------------------------------------
    def apply(self, command: dict[str, Any]) -> dict[str, Any]:
        ctype = command.get("type")
        if ctype in ("noop", "config_joint", "config_final"):
            return {"ok": True}
        client_id = command["client_id"]
        seq = command["seq"]
        cached = self.cached_result(client_id, seq)
        if cached is not None:
            return cached
        if ctype == "put":
            self.lsm.put(command["key"], command["value"])
            result: dict[str, Any] = {"ok": True}
        elif ctype == "delete":
            existed = self.lsm.get(command["key"]) is not None
            self.lsm.delete(command["key"])
            result = {"ok": True, "existed": existed}
        elif ctype == "cas":
            current = self.lsm.get(command["key"])
            if current == command.get("expected"):
                self.lsm.put(command["key"], command["value"])
                result = {"ok": True, "swapped": True}
            else:
                result = {"ok": True, "swapped": False}
        else:
            raise ValueError(f"unknown command type: {ctype!r}")
        self.lsm.put(DEDUP_PREFIX + client_id, json.dumps([seq, result]))
        return result

    def cached_result(self, client_id: str, seq: int) -> dict[str, Any] | None:
        raw = self.lsm.get(DEDUP_PREFIX + client_id)
        if raw is None:
            return None
        last_seq, result = json.loads(raw)
        if seq <= last_seq:
            return result
        return None

    # -- reads ------------------------------------------------------------------
    def get(self, key: str) -> str | None:
        return self.lsm.get(key)

    def kv_items(self) -> dict[str, str]:
        return {
            k: v
            for k, v in self.lsm.items().items()
            if not k.startswith(DEDUP_PREFIX)
        }

    # -- snapshots ------------------------------------------------------------------
    def snapshot(self) -> dict[str, str]:
        return self.lsm.snapshot_data()

    def install_snapshot(self, data: dict[str, str]) -> None:
        self.lsm.install_snapshot(data)
