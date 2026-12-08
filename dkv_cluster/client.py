"""Linearizable client with leader redirect and exactly-once retries.

Each client owns a ``client_id`` and numbers its write requests with a
monotonic ``seq``.  A request that times out (leader crashed, network
partition, ...) is retried against the new leader with the *same*
``(client_id, seq)``; the state machine deduplicates it, so a CAS is
never applied twice.  Reads use the read-index protocol: the leader
records its commit index, confirms it still holds leadership with a
heartbeat round, waits until its state machine has applied up to that
index, and only then answers.

Because the cluster runs on a simulated clock, every operation here
advances the cluster tick by tick until it completes or exhausts its
step budget, in which case :class:`UnavailableError` is raised.  A
client may be restricted to a subset of contact nodes to model a
client sitting on the wrong side of a partition.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .cluster import Cluster
    from .raft import RaftNode


class UnavailableError(Exception):
    """The operation could not complete within its step budget."""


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
        command = {**command, "client_id": self.client_id, "seq": seq}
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

    def put(self, key: str, value: str) -> None:
        self._write({"type": "put", "key": key, "value": value})

    def delete(self, key: str) -> bool:
        result = self._write({"type": "delete", "key": key})
        return bool(result.get("existed"))

    def cas(self, key: str, expected: str | None, value: str) -> bool:
        """Compare-and-swap.  ``expected=None`` means "key must be absent"."""
        result = self._write(
            {"type": "cas", "key": key, "expected": expected, "value": value}
        )
        return bool(result.get("swapped"))

    # -- linearizable reads ---------------------------------------------------------
    def get(self, key: str) -> str | None:
        steps_left = self.timeout_steps
        read_on: tuple[str, int, int] | None = None  # (node, term, read_id)
        while steps_left > 0:
            leader = self._find_leader()
            if leader is None:
                self.cluster.step(1)
                steps_left -= 1
                continue
            if read_on is None or read_on[0] != leader.node_id or read_on[1] != leader.current_term:
                read_id = leader.start_read(key)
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
            f"linearizable get({key!r}) did not complete within "
            f"{self.timeout_steps} steps"
        )
