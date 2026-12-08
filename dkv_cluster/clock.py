"""Deterministic simulated clock.

The whole cluster advances in discrete ticks.  Nothing in this package
reads the wall clock for protocol decisions and nothing ever sleeps:
tests and demos drive time explicitly through ``Cluster.step()``.
"""

from __future__ import annotations


class SimClock:
    """A monotonically increasing tick counter shared by a cluster."""

    def __init__(self) -> None:
        self.now = 0

    def advance(self, ticks: int = 1) -> int:
        if ticks < 0:
            raise ValueError("clock cannot move backwards")
        self.now += ticks
        return self.now
