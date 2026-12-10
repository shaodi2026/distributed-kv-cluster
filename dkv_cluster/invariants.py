"""Safety invariant checking for a running cluster.

:class:`InvariantChecker` verifies the properties Raft is supposed
to guarantee, from the outside:

* **single leader per term** -- no term ever has two leaders, in the
  current state or in the history recorded by :meth:`observe`;
* **log matching** -- wherever two nodes' retained logs overlap, the
  entries at each index agree on term and command;
* **commit monotonicity and bounds** -- a node's commit index never
  decreases, never passes its last log index, and its applied index
  never passes its commit index;
* **applied state equals replay** -- each node's visible key-value
  state and revision equal an independent model that replays the
  node's snapshot base plus its applied log entries.  The model in
  this module re-implements the state-machine semantics (put /
  delete / CAS / batch / expire / restore, client dedup, TTL
  visibility at the cluster's current tick) from scratch, so a bug
  shared by the real state machine and the model is unlikely.

Call :meth:`InvariantChecker.observe` once per tick (the chaos
runner does) so leader-per-term history and commit monotonicity are
checked across time, not just at the instant of the final check.
"""

from __future__ import annotations

import json
from typing import Any

from .state_machine import DEDUP_PREFIX, META_PREFIX, REVISION_KEY, TTL_PREFIX

_RESERVED = (DEDUP_PREFIX, TTL_PREFIX, META_PREFIX)


def _key_ok(key: Any) -> bool:
    return (
        isinstance(key, str)
        and bool(key)
        and not key.startswith(_RESERVED)
    )


class _ModelState:
    """An independent re-implementation of the state-machine semantics."""

    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.leases: dict[str, int] = {}
        self.dedup: dict[str, tuple[int, dict[str, Any]]] = {}
        self.revision = 0

    # -- snapshot base ---------------------------------------------------------
    def load_snapshot(self, data: dict[str, str]) -> None:
        self.kv = {}
        self.leases = {}
        self.dedup = {}
        self.revision = 0
        for key, value in data.items():
            if key.startswith(DEDUP_PREFIX):
                try:
                    seq, result = json.loads(value)
                    self.dedup[key[len(DEDUP_PREFIX):]] = (int(seq), result)
                except (ValueError, TypeError):
                    continue
            elif key.startswith(TTL_PREFIX):
                try:
                    self.leases[key[len(TTL_PREFIX):]] = int(value)
                except ValueError:
                    continue
            elif key == REVISION_KEY:
                try:
                    self.revision = int(value)
                except ValueError:
                    self.revision = 0
            elif key.startswith(META_PREFIX):
                continue
            else:
                self.kv[key] = value

    # -- visibility --------------------------------------------------------------
    def _visible_value(self, key: str, now: int | None) -> str | None:
        value = self.kv.get(key)
        if value is None:
            return None
        if now is not None:
            lease = self.leases.get(key)
            if lease is not None and lease <= now:
                return None
        return value

    def visible(self, now: int | None) -> dict[str, str]:
        return {
            k: v
            for k, v in self.kv.items()
            if self._visible_value(k, now) is not None
        }

    # -- command application --------------------------------------------------------
    def _write(self, key: str, value: str, expire_at: Any) -> None:
        self.kv[key] = value
        if expire_at is None:
            self.leases.pop(key, None)
        else:
            self.leases[key] = int(expire_at)
        self.revision += 1

    def _batch_error(self, items: Any) -> str | None:
        if not isinstance(items, list) or not items:
            return "empty batch"
        seen: set[str] = set()
        for item in items:
            if not isinstance(item, dict):
                return "item not an object"
            if not _key_ok(item.get("key")):
                return "bad key"
            if not isinstance(item.get("value"), str):
                return "bad value"
            expire_at = item.get("expire_at")
            if expire_at is not None and (
                not isinstance(expire_at, int)
                or isinstance(expire_at, bool)
                or expire_at < 0
            ):
                return "bad expire_at"
            if item["key"] in seen:
                return "duplicate key"
            seen.add(item["key"])
        return None

    def apply(self, command: dict[str, Any]) -> None:
        ctype = command.get("type")
        if ctype in ("noop", "config_joint", "config_final"):
            return
        if ctype == "expire":
            key = command.get("key")
            if isinstance(key, str) and self.leases.get(key) == command.get(
                "expire_at"
            ):
                self.kv.pop(key, None)
                self.leases.pop(key, None)
                self.revision += 1
            return
        if ctype == "restore":
            data = command.get("data")
            if isinstance(data, dict):
                self.load_snapshot({str(k): str(v) for k, v in data.items()})
            return
        client_id = command.get("client_id")
        seq = command.get("seq")
        if client_id is not None and seq is not None:
            last = self.dedup.get(client_id)
            if last is not None and seq <= last[0]:
                return  # dedup replay: no state change
        tick = command.get("tick")
        result: dict[str, Any] = {"ok": True}
        if ctype == "put":
            key = command.get("key")
            if _key_ok(key) and isinstance(command.get("value"), str):
                self._write(key, command["value"], command.get("expire_at"))
            else:
                result = {"ok": False, "error": "invalid put"}
        elif ctype == "delete":
            key = command.get("key")
            if _key_ok(key):
                existed = self._visible_value(key, tick) is not None
                self.kv.pop(key, None)
                self.leases.pop(key, None)
                if existed:
                    self.revision += 1
                result = {"ok": True, "existed": existed}
            else:
                result = {"ok": False, "error": "invalid delete"}
        elif ctype == "cas":
            key = command.get("key")
            if _key_ok(key) and isinstance(command.get("value"), str):
                if self._visible_value(key, tick) == command.get("expected"):
                    self._write(key, command["value"], command.get("expire_at"))
                    result = {"ok": True, "swapped": True}
                else:
                    result = {"ok": True, "swapped": False}
            else:
                result = {"ok": False, "error": "invalid cas"}
        elif ctype == "batch_put":
            items = command.get("items")
            if self._batch_error(items) is None:
                for item in items:
                    self._write(item["key"], item["value"], item.get("expire_at"))
                result = {"ok": True, "applied": len(items)}
            else:
                result = {"ok": False, "error": "invalid batch"}
        if client_id is not None and seq is not None:
            self.dedup[client_id] = (seq, result)


class InvariantChecker:
    """Records per-tick observations and verifies Raft invariants."""

    def __init__(self) -> None:
        self._leaders_by_term: dict[int, set[str]] = {}
        self._max_commit: dict[str, int] = {}
        self._commit_violations: list[str] = []
        self.observations = 0

    # -- observation ---------------------------------------------------------------
    def observe(self, cluster: Any) -> None:
        """Record leader-per-term and commit watermarks for this tick."""
        self.observations += 1
        for node in cluster.nodes.values():
            if node.alive and not node.decommissioned and node.role == "leader":
                self._leaders_by_term.setdefault(node.current_term, set()).add(
                    node.node_id
                )
            previous = self._max_commit.get(node.node_id)
            if previous is not None and node.commit_index < previous:
                message = (
                    f"node {node.node_id} commit_index decreased "
                    f"{previous} -> {node.commit_index}"
                )
                if message not in self._commit_violations:
                    self._commit_violations.append(message)
            self._max_commit[node.node_id] = max(
                node.commit_index, previous or 0
            )

    # -- checks ----------------------------------------------------------------------
    def check(self, cluster: Any) -> dict[str, Any]:
        """Verify all invariants; return ``{ok, violations, checks}``."""
        self.observe(cluster)
        violations: list[str] = []
        checks: dict[str, bool] = {}

        checks["single_leader_per_term"] = self._check_leaders(violations)
        checks["log_matching"] = self._check_log_matching(cluster, violations)
        checks["commit_monotonic"] = self._check_commit_monotonic(violations)
        checks["commit_bounds"] = self._check_commit_bounds(cluster, violations)
        checks["applied_state_equals_replay"] = self._check_replay(
            cluster, violations
        )
        return {
            "ok": all(checks.values()) and not violations,
            "violations": violations,
            "checks": checks,
        }

    def _check_leaders(self, violations: list[str]) -> bool:
        ok = True
        for term in sorted(self._leaders_by_term):
            leaders = self._leaders_by_term[term]
            if len(leaders) > 1:
                ok = False
                violations.append(
                    f"term {term} had multiple leaders: {sorted(leaders)}"
                )
        return ok

    def _check_log_matching(self, cluster: Any, violations: list[str]) -> bool:
        ok = True
        nodes = [cluster.nodes[nid] for nid in sorted(cluster.nodes)]
        for i, a in enumerate(nodes):
            for b in nodes[i + 1:]:
                start = max(a.snapshot_index, b.snapshot_index) + 1
                end = min(a.last_log_index, b.last_log_index)
                for index in range(start, end + 1):
                    entry_a = a.entry_at(index)
                    entry_b = b.entry_at(index)
                    if entry_a is None or entry_b is None:
                        continue
                    if entry_a.term != entry_b.term or (
                        entry_a.command != entry_b.command
                    ):
                        ok = False
                        violations.append(
                            f"log mismatch at index {index}: "
                            f"{a.node_id} has term {entry_a.term} "
                            f"{entry_a.command!r}, {b.node_id} has term "
                            f"{entry_b.term} {entry_b.command!r}"
                        )
                        break
                # Snapshot points inside the other node's retained
                # range must agree on term.
                for snap_node, other in ((a, b), (b, a)):
                    idx = snap_node.snapshot_index
                    if idx > other.snapshot_index and idx <= other.last_log_index:
                        if other.term_at(idx) != snap_node.snapshot_term:
                            ok = False
                            violations.append(
                                f"snapshot term mismatch at index {idx}: "
                                f"{snap_node.node_id} snapshot_term "
                                f"{snap_node.snapshot_term} vs {other.node_id} "
                                f"log term {other.term_at(idx)}"
                            )
        return ok

    def _check_commit_monotonic(self, violations: list[str]) -> bool:
        violations.extend(self._commit_violations)
        return not self._commit_violations

    def _check_commit_bounds(self, cluster: Any, violations: list[str]) -> bool:
        ok = True
        for node in cluster.nodes.values():
            if node.commit_index > node.last_log_index:
                ok = False
                violations.append(
                    f"node {node.node_id} commit_index {node.commit_index} "
                    f"> last_log_index {node.last_log_index}"
                )
            if node.last_applied > node.commit_index:
                ok = False
                violations.append(
                    f"node {node.node_id} last_applied {node.last_applied} "
                    f"> commit_index {node.commit_index}"
                )
            if node.snapshot_index > node.last_applied:
                ok = False
                violations.append(
                    f"node {node.node_id} snapshot_index {node.snapshot_index} "
                    f"> last_applied {node.last_applied}"
                )
        return ok

    def _check_replay(self, cluster: Any, violations: list[str]) -> bool:
        ok = True
        now = cluster.clock.now
        for node in cluster.nodes.values():
            model = _ModelState()
            model.load_snapshot(dict(node._snapshot_data))
            for index in range(node.snapshot_index + 1, node.last_applied + 1):
                entry = node.entry_at(index)
                if entry is None:
                    ok = False
                    violations.append(
                        f"node {node.node_id} applied index {index} "
                        "missing from retained log"
                    )
                    break
                model.apply(entry.command)
            expected = model.visible(now)
            actual = node.state_machine.kv_items(now=now)
            if expected != actual:
                ok = False
                only_model = sorted(set(expected) - set(actual))[:5]
                only_actual = sorted(set(actual) - set(expected))[:5]
                differing = sorted(
                    k
                    for k in set(expected) & set(actual)
                    if expected[k] != actual[k]
                )[:5]
                violations.append(
                    f"node {node.node_id} applied state != replay: "
                    f"missing={only_model} extra={only_actual} "
                    f"differing={differing}"
                )
            if model.revision != node.state_machine.revision:
                ok = False
                violations.append(
                    f"node {node.node_id} revision "
                    f"{node.state_machine.revision} != replay revision "
                    f"{model.revision}"
                )
        return ok


def check_invariants(
    cluster: Any, checker: InvariantChecker | None = None
) -> dict[str, Any]:
    """Convenience: observe once and run all invariant checks."""
    active = checker if checker is not None else InvariantChecker()
    return active.check(cluster)
