"""Per-node operation counters.

A :class:`Metrics` instance is shared between a node's Raft layer and
its state machine, so ``RaftNode.metrics()`` can report one flat dict:

* state-machine counters (``puts``, ``deletes``, ``cas_success``,
  ``cas_fail``, ``batches``, ``expirations``) increment only when a
  command is really applied -- a deduplicated retry that returns the
  cached result counts nothing;
* Raft counters (``elections_started``, ``elections_won``,
  ``snapshots_taken``, ``snapshots_installed``,
  ``entries_replicated``, ``bytes_replicated``) increment where the
  protocol does the work;
* read counters increment when a read-index read completes:
  ``reads_served`` for single-key and multi-key gets, ``gets`` per
  key returned by those reads, ``scans_served`` for prefix scans and
  ``watch_polls`` for watch polls.

Counters are plain integers in memory; they are observability, not
durable state, and reset when a node process restarts.
"""

from __future__ import annotations

COUNTER_NAMES: tuple[str, ...] = (
    "puts",
    "gets",
    "deletes",
    "cas_success",
    "cas_fail",
    "batches",
    "expirations",
    "elections_started",
    "elections_won",
    "snapshots_taken",
    "snapshots_installed",
    "entries_replicated",
    "bytes_replicated",
    "reads_served",
    "scans_served",
    "watch_polls",
)


class Metrics:
    """A fixed-schema bag of integer counters."""

    def __init__(self) -> None:
        self._counters: dict[str, int] = {name: 0 for name in COUNTER_NAMES}

    def inc(self, name: str, amount: int = 1) -> int:
        """Increment counter ``name`` by ``amount`` and return its value."""
        if name not in self._counters:
            raise KeyError(f"unknown metric counter: {name!r}")
        if amount < 0:
            raise ValueError("metric counters only increase")
        self._counters[name] += amount
        return self._counters[name]

    def get(self, name: str) -> int:
        if name not in self._counters:
            raise KeyError(f"unknown metric counter: {name!r}")
        return self._counters[name]

    def __getitem__(self, name: str) -> int:
        return self.get(name)

    def as_dict(self) -> dict[str, int]:
        """Return a copy of all counters, in schema order."""
        return dict(self._counters)

    def reset(self) -> None:
        for name in self._counters:
            self._counters[name] = 0

    @staticmethod
    def totals(
        reports: dict[str, dict[str, int]] | list[dict[str, int]],
    ) -> dict[str, int]:
        """Sum per-node counter dicts into one totals dict."""
        summed = {name: 0 for name in COUNTER_NAMES}
        values = reports.values() if isinstance(reports, dict) else reports
        for counters in values:
            for name in COUNTER_NAMES:
                summed[name] += counters.get(name, 0)
        return summed

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        body = ", ".join(f"{k}={v}" for k, v in self._counters.items())
        return f"Metrics({body})"


# The counters class under its descriptive alias.
Counters = Metrics
