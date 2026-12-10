"""Linearizable client with leader redirect and exactly-once retries.

Each client owns a ``client_id`` and numbers its write requests with a
monotonic ``seq``.  A request that times out (leader crashed, network
partition, ...) is retried against the new leader with the *same*
``(client_id, seq)``; the state machine deduplicates it, so a CAS is
never applied twice.  Reads use the read-index protocol: the leader
records its commit index, confirms it still holds leadership with a
heartbeat round, waits until its state machine has applied up to that
index, and only then answers.  Single-key gets, multi-key gets,
prefix scans and watch polls all share that protocol.

Writes may carry a TTL in ticks.  The client stamps the absolute
deadline (``expire_at = cluster.clock.now + ttl_ticks``) and the
submit tick into the command before sending it, so every replica
applies the identical lease and the identical visibility decisions.

Because the cluster runs on a simulated clock, every operation here
advances the cluster tick by tick until it completes or exhausts its
step budget, in which case :class:`UnavailableError` is raised.  A
client may be restricted to a subset of contact nodes to model a
client sitting on the wrong side of a partition.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Callable

from .state_machine import key_error, validate_batch_items

if TYPE_CHECKING:
    from .cluster import Cluster
    from .raft import RaftNode


class UnavailableError(Exception):
    """The operation could not complete within its step budget."""


def _check_ttl(ttl_ticks: int | None) -> None:
    if ttl_ticks is None:
        return
    if not isinstance(ttl_ticks, int) or isinstance(ttl_ticks, bool):
        raise ValueError("ttl_ticks must be an integer number of ticks")
    if ttl_ticks < 0:
        raise ValueError("ttl_ticks must be >= 0")


def _check_write_key(key: Any) -> None:
    err = key_error(key)
    if err is not None:
        raise ValueError(err)


class ClusterClient:
    def __init__(
        self,
        cluster: "Cluster",
        client_id: str,
        contact_nodes: list[str] | None = None,
        timeout_steps: int = 400,
        segment_steps: int = 50,
    ) -> None:
        self.cluster = cluster
        self.client_id = client_id
        self.contact_nodes = contact_nodes
        self.timeout_steps = timeout_steps
        self.segment_steps = segment_steps
        self._seq = 0

    # -- leader discovery -----------------------------------------------------
    def _contacts(self) -> list["RaftNode"]:
        ids = self.contact_nodes or list(self.cluster.nodes)
        return [
            self.cluster.nodes[i]
            for i in ids
            if i in self.cluster.nodes and self.cluster.nodes[i].alive
            and not self.cluster.nodes[i].decommissioned
        ]

    def _find_leader(self) -> "RaftNode | None":
        leaders = [n for n in self._contacts() if n.role == "leader"]
        if not leaders:
            return None
        return max(leaders, key=lambda n: (n.current_term, n.node_id))

    # -- writes -----------------------------------------------------------------
    def _write(self, command: dict[str, Any]) -> dict[str, Any]:
        self._seq += 1
        seq = self._seq
        command = {
            **command,
            "client_id": self.client_id,
            "seq": seq,
            "tick": self.cluster.clock.now,
        }
        steps_left = self.timeout_steps
        submitted_to: tuple[str, int] | None = None
        while steps_left > 0:
            leader = self._find_leader()
            if leader is None:
                self.cluster.step(1)
                steps_left -= 1
                continue
            cached = leader.cached_result(self.client_id, seq)
            if cached is not None:
                return cached
            if submitted_to != (leader.node_id, leader.current_term):
                leader.submit_client(command)
                submitted_to = (leader.node_id, leader.current_term)
            segment = min(self.segment_steps, steps_left)
            for _ in range(segment):
                self.cluster.step(1)
                steps_left -= 1
                cached = leader.cached_result(self.client_id, seq)
                if cached is not None:
                    return cached
                if leader.role != "leader":
                    break
        raise UnavailableError(
            f"write {command['type']}({command.get('key')!r}) did not commit "
            f"within {self.timeout_steps} steps"
        )

    def _expire_at(self, ttl_ticks: int | None) -> int | None:
        _check_ttl(ttl_ticks)
        if ttl_ticks is None:
            return None
        return self.cluster.clock.now + ttl_ticks

    def put(self, key: str, value: str, ttl_ticks: int | None = None) -> None:
        _check_write_key(key)
        if not isinstance(value, str):
            raise ValueError("value must be a string")
        command: dict[str, Any] = {"type": "put", "key": key, "value": value}
        expire_at = self._expire_at(ttl_ticks)
        if expire_at is not None:
            command["expire_at"] = expire_at
        self._write(command)

    def delete(self, key: str) -> bool:
        _check_write_key(key)
        result = self._write({"type": "delete", "key": key})
        return bool(result.get("existed"))

    def cas(
        self,
        key: str,
        expected: str | None,
        value: str,
        ttl_ticks: int | None = None,
    ) -> bool:
        """Compare-and-swap.  ``expected=None`` means "key must be absent"."""
        _check_write_key(key)
        if not isinstance(value, str):
            raise ValueError("value must be a string")
        command: dict[str, Any] = {
            "type": "cas",
            "key": key,
            "expected": expected,
            "value": value,
        }
        expire_at = self._expire_at(ttl_ticks)
        if expire_at is not None:
            command["expire_at"] = expire_at
        result = self._write(command)
        return bool(result.get("swapped"))

    # -- batches ------------------------------------------------------------------
    def _normalize_batch(self, items: Any) -> list[dict[str, Any]]:
        """Normalize the accepted batch shapes into command items.

        Accepted: a ``{key: value}`` dict, or a list of ``(key,
        value)`` / ``(key, value, ttl_ticks)`` tuples (lists and
        ``{"key":..., "value":..., "ttl_ticks":...}`` dicts work
        too).  Raises ``ValueError`` on anything invalid, before any
        log entry is written.
        """
        now = self.cluster.clock.now
        normalized: list[dict[str, Any]] = []
        if isinstance(items, dict):
            pairs = [(k, v, None) for k, v in items.items()]
        elif isinstance(items, (list, tuple)):
            pairs = []
            for entry in items:
                if isinstance(entry, dict):
                    pairs.append(
                        (entry.get("key"), entry.get("value"), entry.get("ttl_ticks"))
                    )
                elif isinstance(entry, (list, tuple)) and len(entry) == 2:
                    pairs.append((entry[0], entry[1], None))
                elif isinstance(entry, (list, tuple)) and len(entry) == 3:
                    pairs.append((entry[0], entry[1], entry[2]))
                else:
                    raise ValueError(
                        "batch items must be (key, value) or "
                        "(key, value, ttl_ticks) pairs"
                    )
        else:
            raise ValueError("batch items must be a dict or a list of pairs")
        for key, value, ttl_ticks in pairs:
            _check_ttl(ttl_ticks)
            item: dict[str, Any] = {"key": key, "value": value}
            if ttl_ticks is not None:
                item["expire_at"] = now + ttl_ticks
            normalized.append(item)
        err = validate_batch_items(normalized)
        if err is not None:
            raise ValueError(err)
        return normalized

    def batch_put(self, items: Any) -> None:
        """Atomically write many keys as a single log entry.

        Either every item is applied or none is: validation runs on
        the client (raising ``ValueError``) and again in the state
        machine, so even a raw log submission cannot half-apply.
        """
        normalized = self._normalize_batch(items)
        result = self._write({"type": "batch_put", "items": normalized})
        if not result.get("ok"):
            raise ValueError(result.get("error", "batch rejected"))

    def batch_get(self, keys: list[str]) -> dict[str, str | None]:
        """Linearizable multi-key read: ``{key: value or None}``."""
        if not isinstance(keys, (list, tuple)):
            raise ValueError("keys must be a list of strings")
        key_list = list(keys)
        for key in key_list:
            if not isinstance(key, str):
                raise ValueError("keys must be strings")
        if not key_list:
            return {}
        return self._linearizable_read(
            lambda leader: leader.start_read_multi(key_list), "batch_get"
        )

    # -- linearizable reads ---------------------------------------------------------
    def _linearizable_read(
        self, starter: Callable[["RaftNode"], int], label: str
    ) -> Any:
        steps_left = self.timeout_steps
        read_on: tuple[str, int, int] | None = None  # (node, term, read_id)
        while steps_left > 0:
            leader = self._find_leader()
            if leader is None:
                self.cluster.step(1)
                steps_left -= 1
                continue
            if read_on is None or read_on[0] != leader.node_id or read_on[1] != leader.current_term:
                read_id = starter(leader)
                read_on = (leader.node_id, leader.current_term, read_id)
            segment = min(self.segment_steps, steps_left)
            for _ in range(segment):
                state, value = leader.read_result(read_on[2])
                if state == "done":
                    return value
                if state == "failed" or leader.role != "leader":
                    read_on = None
                    break
                self.cluster.step(1)
                steps_left -= 1
        raise UnavailableError(
            f"linearizable {label} did not complete within "
            f"{self.timeout_steps} steps"
        )

    def get(self, key: str) -> str | None:
        return self._linearizable_read(
            lambda leader: leader.start_read(key), f"get({key!r})"
        )

    def scan(
        self, prefix: str = "", limit: int | None = 100
    ) -> list[tuple[str, str]]:
        """Linearizable prefix scan, sorted by key.

        ``limit=None`` returns every matching key; expired and
        internal keys are excluded.
        """
        if not isinstance(prefix, str):
            raise ValueError("prefix must be a string")
        if limit is not None and (
            not isinstance(limit, int) or isinstance(limit, bool) or limit <= 0
        ):
            raise ValueError("limit must be a positive integer or None")
        return self._linearizable_read(
            lambda leader: leader.start_scan_read(prefix, limit),
            f"scan({prefix!r})",
        )

    # -- change feed ------------------------------------------------------------------
    def poll_events(
        self,
        since_revision: int = 0,
        key: str | None = None,
        prefix: str | None = None,
    ) -> tuple[list[dict[str, Any]], int]:
        """Return ``(events, current_revision)`` linearizably.

        Events are those with revision greater than
        ``since_revision``, optionally filtered to one key or a key
        prefix, in revision order.
        """
        if (
            not isinstance(since_revision, int)
            or isinstance(since_revision, bool)
            or since_revision < 0
        ):
            raise ValueError("since_revision must be a non-negative integer")
        return self._linearizable_read(
            lambda leader: leader.start_watch_read(since_revision, key, prefix),
            "poll_events",
        )

    def watcher(
        self,
        key: str | None = None,
        prefix: str | None = None,
        since_revision: int | None = None,
    ) -> "Watcher":
        """Create a :class:`Watcher` over this client's change feed.

        By default the watcher starts at the current revision and
        only reports future changes; pass ``since_revision=0`` to
        replay the feed from the beginning.
        """
        return Watcher(self, key=key, prefix=prefix, since_revision=since_revision)


class Watcher:
    """A cursor over the cluster change feed.

    ``poll()`` returns the events since the watcher's cursor and
    advances the cursor to the current revision.  If a backup
    restore moved the revision backwards, the cursor follows it down
    so post-restore events are not missed.
    """

    def __init__(
        self,
        client: ClusterClient,
        key: str | None = None,
        prefix: str | None = None,
        since_revision: int | None = None,
    ) -> None:
        self._client = client
        self.key = key
        self.prefix = prefix
        if since_revision is None:
            _, current = client.poll_events(0, key=key, prefix=prefix)
            self._cursor = current
        else:
            if (
                not isinstance(since_revision, int)
                or isinstance(since_revision, bool)
                or since_revision < 0
            ):
                raise ValueError("since_revision must be a non-negative integer")
            self._cursor = since_revision

    @property
    def revision(self) -> int:
        """The revision this watcher has consumed up to."""
        return self._cursor

    def poll(self) -> list[dict[str, Any]]:
        events, current = self._client.poll_events(
            self._cursor, key=self.key, prefix=self.prefix
        )
        self._cursor = current
        return events
