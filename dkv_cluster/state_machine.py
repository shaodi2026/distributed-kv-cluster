"""The replicated key-value state machine.

Every Raft log entry that carries a client command is applied here, in
log order, on every node.  Exactly-once semantics come from a client
session table: each client numbers its requests with a monotonically
increasing ``seq`` and the state machine records the result of the
last applied ``seq`` per client.  A retried request (same
``(client_id, seq)``) returns the recorded result without applying the
command twice -- this is what makes a retried CAS safe.

Internal bookkeeping lives inside the LSM under reserved prefixes, so
it is covered by WAL replay, SSTable flushes and Raft snapshots:

* ``__dedup__:<client_id>`` -- ``[seq, result]`` session table;
* ``__ttl__:<key>`` -- absolute tick at which ``<key>`` expires;
* ``__meta__:revision`` -- the change-feed revision counter.

TTL leases are absolute tick deadlines stamped into the command by
the client (``expire_at = clock.now + ttl_ticks``), so every node
applies the identical lease.  A key whose lease deadline has passed
is invisible to reads even before the leader's replicated ``expire``
entry lands; the expire entry then physically removes it.  Apply-time
visibility decisions (CAS comparison, delete's ``existed`` flag) use
the command's stamped ``tick`` -- never a node's local clock -- so
all replicas reach the same result regardless of when they apply.

The change feed keeps an in-memory list of events, one per affected
key, each stamped with a monotonically increasing revision.  The
revision counter is persisted in the LSM (and therefore in
snapshots); the event list itself is rebuilt from applied entries
after a restart and cleared when a snapshot or backup is installed.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .lsm import LSMStore
from .metrics import Metrics

DEDUP_PREFIX = "__dedup__:"
TTL_PREFIX = "__ttl__:"
META_PREFIX = "__meta__:"
REVISION_KEY = META_PREFIX + "revision"
RESERVED_PREFIXES = (DEDUP_PREFIX, TTL_PREFIX, META_PREFIX)


def key_error(key: Any) -> str | None:
    """Return an error string if ``key`` is not a writable user key."""
    if not isinstance(key, str) or not key:
        return "key must be a non-empty string"
    if key.startswith(RESERVED_PREFIXES):
        return f"key {key!r} uses a reserved prefix"
    return None


def validate_batch_items(items: Any) -> str | None:
    """Validate normalized batch items; return an error or ``None``.

    Shared by the client (fail fast with ``ValueError``) and the state
    machine (reject the whole batch, applying nothing).
    """
    if not isinstance(items, list) or not items:
        return "batch must be a non-empty list of items"
    seen: set[str] = set()
    for item in items:
        if not isinstance(item, dict):
            return "batch items must be objects with key/value"
        err = key_error(item.get("key"))
        if err is not None:
            return err
        if not isinstance(item.get("value"), str):
            return "batch values must be strings"
        expire_at = item.get("expire_at")
        if expire_at is not None and (
            not isinstance(expire_at, int)
            or isinstance(expire_at, bool)
            or expire_at < 0
        ):
            return "expire_at must be a non-negative integer tick"
        if item["key"] in seen:
            return f"duplicate key in batch: {item['key']!r}"
        seen.add(item["key"])
    return None


class KVStateMachine:
    def __init__(
        self,
        data_dir: str | Path,
        memtable_threshold: int = 16,
        metrics: Metrics | None = None,
    ) -> None:
        self.lsm = LSMStore(data_dir, memtable_threshold=memtable_threshold)
        self.metrics = metrics if metrics is not None else Metrics()
        self._events: list[dict[str, Any]] = []
        self._revision = self._load_revision()

    # -- revision / change feed -------------------------------------------------
    @property
    def revision(self) -> int:
        return self._revision

    def _load_revision(self) -> int:
        raw = self.lsm.get(REVISION_KEY)
        if raw is None:
            return 0
        try:
            return int(raw)
        except ValueError:
            return 0

    def _record_event(
        self, event_type: str, key: str, value: str | None, tick: Any
    ) -> None:
        self._revision += 1
        self.lsm.put(REVISION_KEY, str(self._revision))
        self._events.append(
            {
                "revision": self._revision,
                "type": event_type,
                "key": key,
                "value": value,
                "tick": tick,
            }
        )

    def events_since(
        self,
        revision: int,
        key: str | None = None,
        prefix: str | None = None,
    ) -> tuple[list[dict[str, Any]], int]:
        """Events with revision greater than ``revision``, plus current."""
        events = []
        for event in self._events:
            if event["revision"] <= revision:
                continue
            if key is not None and event["key"] != key:
                continue
            if prefix is not None and not event["key"].startswith(prefix):
                continue
            events.append(dict(event))
        return events, self._revision

    # -- TTL leases ---------------------------------------------------------------
    def lease_for(self, key: str) -> int | None:
        raw = self.lsm.get(TTL_PREFIX + key)
        if raw is None:
            return None
        try:
            return int(raw)
        except ValueError:
            return None

    def leases(self) -> dict[str, int]:
        """All live leases as ``{key: expire_at}``."""
        result: dict[str, int] = {}
        for raw_key, raw_value in self.lsm.items().items():
            if raw_key.startswith(TTL_PREFIX):
                try:
                    result[raw_key[len(TTL_PREFIX):]] = int(raw_value)
                except ValueError:
                    continue
        return result

    def _set_lease(self, key: str, expire_at: Any) -> None:
        if expire_at is None:
            if self.lsm.get(TTL_PREFIX + key) is not None:
                self.lsm.delete(TTL_PREFIX + key)
        else:
            self.lsm.put(TTL_PREFIX + key, str(int(expire_at)))

    def _is_visible(self, key: str, now: int | None) -> bool:
        if self.lsm.get(key) is None:
            return False
        if now is None:
            return True
        lease = self.lease_for(key)
        return lease is None or lease > now

    # -- command application --------------------------------------------------
    def apply(self, command: dict[str, Any]) -> dict[str, Any]:
        ctype = command.get("type")
        if ctype in ("noop", "config_joint", "config_final"):
            return {"ok": True}
        if ctype == "expire":
            return self._apply_expire(command)
        if ctype == "restore":
            return self._apply_restore(command)
        client_id = command["client_id"]
        seq = command["seq"]
        cached = self.cached_result(client_id, seq)
        if cached is not None:
            return cached
        if ctype == "put":
            result = self._apply_put(command, event_type="put")
        elif ctype == "delete":
            result = self._apply_delete(command)
        elif ctype == "cas":
            result = self._apply_cas(command)
        elif ctype == "batch_put":
            result = self._apply_batch_put(command)
        else:
            raise ValueError(f"unknown command type: {ctype!r}")
        self.lsm.put(DEDUP_PREFIX + client_id, json.dumps([seq, result]))
        return result

    def _apply_put(
        self, command: dict[str, Any], event_type: str
    ) -> dict[str, Any]:
        key = command.get("key")
        err = key_error(key)
        if err is not None:
            return {"ok": False, "error": err}
        if not isinstance(command.get("value"), str):
            return {"ok": False, "error": "value must be a string"}
        self._write_key(
            key,
            command["value"],
            command.get("expire_at"),
            event_type,
            command.get("tick"),
        )
        return {"ok": True}

    def _write_key(
        self,
        key: str,
        value: str,
        expire_at: Any,
        event_type: str,
        tick: Any,
        count_put: bool = True,
    ) -> None:
        self.lsm.put(key, value)
        self._set_lease(key, expire_at)
        if count_put:
            self.metrics.inc("puts")
        self._record_event(event_type, key, value, tick)

    def _apply_delete(self, command: dict[str, Any]) -> dict[str, Any]:
        key = command.get("key")
        err = key_error(key)
        if err is not None:
            return {"ok": False, "error": err}
        existed = self._is_visible(key, command.get("tick"))
        self.lsm.delete(key)
        self._set_lease(key, None)
        self.metrics.inc("deletes")
        if existed:
            self._record_event("delete", key, None, command.get("tick"))
        return {"ok": True, "existed": existed}

    def _apply_cas(self, command: dict[str, Any]) -> dict[str, Any]:
        key = command.get("key")
        err = key_error(key)
        if err is not None:
            return {"ok": False, "error": err}
        if not isinstance(command.get("value"), str):
            return {"ok": False, "error": "value must be a string"}
        tick = command.get("tick")
        current = self.get(key, now=tick)
        if current == command.get("expected"):
            self._write_key(
                key,
                command["value"],
                command.get("expire_at"),
                "cas",
                tick,
                count_put=False,
            )
            self.metrics.inc("cas_success")
            return {"ok": True, "swapped": True}
        self.metrics.inc("cas_fail")
        return {"ok": True, "swapped": False}

    def _apply_batch_put(self, command: dict[str, Any]) -> dict[str, Any]:
        items = command.get("items")
        err = validate_batch_items(items)
        if err is not None:
            return {"ok": False, "error": err}
        tick = command.get("tick")
        for item in items:
            self._write_key(
                item["key"],
                item["value"],
                item.get("expire_at"),
                "batch_put",
                tick,
            )
        self.metrics.inc("batches")
        return {"ok": True, "applied": len(items)}

    def _apply_expire(self, command: dict[str, Any]) -> dict[str, Any]:
        key = command.get("key")
        expire_at = command.get("expire_at")
        lease = self.lease_for(key) if isinstance(key, str) else None
        if lease is None or lease != expire_at:
            # A newer write replaced (or cleared) the lease after this
            # expire entry was appended: it must not delete fresh data.
            return {"ok": True, "expired": False}
        self.lsm.delete(key)
        self.lsm.delete(TTL_PREFIX + key)
        self.metrics.inc("expirations")
        self._record_event("expire", key, None, command.get("tick"))
        return {"ok": True, "expired": True}

    def _apply_restore(self, command: dict[str, Any]) -> dict[str, Any]:
        data = command.get("data")
        if not isinstance(data, dict):
            return {"ok": False, "error": "restore data must be an object"}
        self.lsm.install_snapshot({str(k): str(v) for k, v in data.items()})
        self._revision = self._load_revision()
        self._events.clear()
        return {"ok": True, "revision": self._revision}

    def cached_result(self, client_id: str, seq: int) -> dict[str, Any] | None:
        raw = self.lsm.get(DEDUP_PREFIX + client_id)
        if raw is None:
            return None
        last_seq, result = json.loads(raw)
        if seq <= last_seq:
            return result
        return None

    # -- reads ------------------------------------------------------------------
    def get(self, key: str, now: int | None = None) -> str | None:
        value = self.lsm.get(key)
        if value is None:
            return None
        if now is not None:
            lease = self.lease_for(key)
            if lease is not None and lease <= now:
                return None
        return value

    def kv_items(self, now: int | None = None) -> dict[str, str]:
        items: dict[str, str] = {}
        for key, value in self.lsm.items().items():
            if key.startswith(RESERVED_PREFIXES):
                continue
            if now is not None:
                lease = self.lease_for(key)
                if lease is not None and lease <= now:
                    continue
            items[key] = value
        return items

    def scan(
        self,
        prefix: str = "",
        limit: int | None = None,
        now: int | None = None,
    ) -> list[tuple[str, str]]:
        """Sorted ``(key, value)`` pairs whose key starts with ``prefix``."""
        items = sorted(self.kv_items(now=now).items())
        result = [(k, v) for k, v in items if k.startswith(prefix)]
        if limit is not None:
            result = result[:limit]
        return result

    # -- snapshots ------------------------------------------------------------------
    def snapshot(self) -> dict[str, str]:
        return self.lsm.snapshot_data()

    def install_snapshot(self, data: dict[str, str]) -> None:
        self.lsm.install_snapshot(data)
        self._revision = self._load_revision()
        self._events.clear()
