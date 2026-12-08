"""Deterministic simulated network.

Messages are scheduled on the simulated clock with a seeded RNG, so a
given seed reproduces the exact same interleaving every run.  The
network supports three fault knobs used throughout the test-suite:

* message delay   -- ``base_delay`` plus a uniform ``0..extra_delay``
* packet loss     -- ``drop_rate`` in ``[0.0, 1.0]``
* partitions      -- nodes in different groups cannot exchange messages

There are no sockets and no real time anywhere in this module.
"""

from __future__ import annotations

import heapq
import random
from typing import Any


class SimulatedNetwork:
    def __init__(
        self,
        seed: int = 1,
        base_delay: int = 1,
        extra_delay: int = 0,
        drop_rate: float = 0.0,
    ) -> None:
        if base_delay < 1:
            raise ValueError("base_delay must be >= 1 tick")
        if not 0.0 <= drop_rate <= 1.0:
            raise ValueError("drop_rate must be within [0.0, 1.0]")
        self._rng = random.Random(seed)
        self.base_delay = base_delay
        self.extra_delay = extra_delay
        self.drop_rate = drop_rate
        self._queue: list[tuple[int, int, dict[str, Any]]] = []
        self._seq = 0
        self._nodes: dict[str, Any] = {}
        self._groups: list[set[str]] | None = None
        self.stats = {
            "sent": 0,
            "delivered": 0,
            "dropped_loss": 0,
            "dropped_partition": 0,
            "dropped_dead": 0,
        }

    # -- topology ---------------------------------------------------------
    def register(self, node: Any) -> None:
        self._nodes[node.node_id] = node

    def partition(self, groups: list[set[str]]) -> None:
        """Split the cluster: only nodes sharing a group can talk."""
        self._groups = [set(g) for g in groups]

    def isolate(self, node_id: str) -> None:
        rest = set(self._nodes) - {node_id}
        self.partition([{node_id}, rest])

    def heal(self) -> None:
        self._groups = None

    @property
    def partitioned(self) -> bool:
        return self._groups is not None

    def _reachable(self, sender: str, recipient: str) -> bool:
        if self._groups is None:
            return True
        for group in self._groups:
            if sender in group:
                return recipient in group
        return False

    # -- fault knobs --------------------------------------------------------
    def set_drop_rate(self, drop_rate: float) -> None:
        if not 0.0 <= drop_rate <= 1.0:
            raise ValueError("drop_rate must be within [0.0, 1.0]")
        self.drop_rate = drop_rate

    def set_delay(self, base_delay: int, extra_delay: int = 0) -> None:
        if base_delay < 1:
            raise ValueError("base_delay must be >= 1 tick")
        self.base_delay = base_delay
        self.extra_delay = extra_delay

    # -- transport ----------------------------------------------------------
    def enqueue(
        self,
        sender: str,
        recipient: str,
        msg_type: str,
        payload: dict[str, Any],
        now: int,
    ) -> None:
        self.stats["sent"] += 1
        if self.drop_rate > 0.0 and self._rng.random() < self.drop_rate:
            self.stats["dropped_loss"] += 1
            return
        delay = self.base_delay
        if self.extra_delay > 0:
            delay += self._rng.randint(0, self.extra_delay)
        self._seq += 1
        msg = {
            "sender": sender,
            "recipient": recipient,
            "type": msg_type,
            "payload": payload,
        }
        heapq.heappush(self._queue, (now + delay, self._seq, msg))

    def deliver_due(self, now: int) -> int:
        delivered = 0
        while self._queue and self._queue[0][0] <= now:
            _, _, msg = heapq.heappop(self._queue)
            if not self._reachable(msg["sender"], msg["recipient"]):
                self.stats["dropped_partition"] += 1
                continue
            node = self._nodes.get(msg["recipient"])
            if node is None or not node.alive:
                self.stats["dropped_dead"] += 1
                continue
            self.stats["delivered"] += 1
            delivered += 1
            node.receive(msg)
        return delivered

    @property
    def in_flight(self) -> int:
        return len(self._queue)
