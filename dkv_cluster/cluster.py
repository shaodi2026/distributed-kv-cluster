"""Cluster harness: node lifecycle, fault injection, observability.

A :class:`Cluster` owns the simulated clock, the simulated network and
one :class:`~dkv_cluster.raft.RaftNode` per member, each with its own
on-disk data directory.  ``step()`` advances simulated time by one
tick: due messages are delivered, then every live node ticks.
``kill()``/``restart()`` model crash faults -- a restarted node is a
brand-new process object that recovers purely from its data directory.
"""

from __future__ import annotations

import random
from pathlib import Path
from typing import Any, Callable

from .client import ClusterClient
from .clock import SimClock
from .network import SimulatedNetwork
from .raft import Config, RaftNode


class Cluster:
    def __init__(
        self,
        node_ids: list[str],
        data_dir: str | Path,
        seed: int = 1,
        snapshot_threshold: int = 50,
        memtable_threshold: int = 16,
        base_delay: int = 1,
        extra_delay: int = 0,
        drop_rate: float = 0.0,
        heartbeat_interval: int = 3,
        election_timeout: tuple[int, int] = (10, 20),
    ) -> None:
        if not node_ids:
            raise ValueError("a cluster needs at least one node")
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.seed = seed
        self.snapshot_threshold = snapshot_threshold
        self.memtable_threshold = memtable_threshold
        self.heartbeat_interval = heartbeat_interval
        self.election_timeout = election_timeout
        self.clock = SimClock()
        self.network = SimulatedNetwork(
            seed=seed,
            base_delay=base_delay,
            extra_delay=extra_delay,
            drop_rate=drop_rate,
        )
        self.nodes: dict[str, RaftNode] = {}
        self._node_counter = 0
        self._tick_observers: list[Callable[["Cluster"], None]] = []
        initial = Config(old=None, new=frozenset(node_ids))
        for node_id in node_ids:
            self.nodes[node_id] = self._make_node(node_id, initial)

    def _make_node(self, node_id: str, config: Config) -> RaftNode:
        self._node_counter += 1
        rng = random.Random(self.seed * 100003 + self._node_counter * 7919)
        return RaftNode(
            node_id=node_id,
            data_dir=self.data_dir / node_id,
            network=self.network,
            clock=self.clock,
            rng=rng,
            initial_config=config,
            snapshot_threshold=self.snapshot_threshold,
            memtable_threshold=self.memtable_threshold,
            heartbeat_interval=self.heartbeat_interval,
            election_timeout=self.election_timeout,
        )

    # -- time -----------------------------------------------------------------
    def add_tick_observer(self, observer: Callable[["Cluster"], None]) -> None:
        """Register a callback invoked after every tick.

        Observers run after message delivery and node ticks for that
        tick, in registration order.  The chaos runner uses one to
        apply scheduled faults and record invariant observations even
        while a client operation is driving the clock.
        """
        self._tick_observers.append(observer)

    def remove_tick_observer(self, observer: Callable[["Cluster"], None]) -> None:
        if observer in self._tick_observers:
            self._tick_observers.remove(observer)

    def step(self, ticks: int = 1) -> None:
        for _ in range(ticks):
            self.clock.advance(1)
            self.network.deliver_due(self.clock.now)
            for node_id in sorted(self.nodes):
                node = self.nodes[node_id]
                if node.alive and not node.decommissioned:
                    node.tick(self.clock.now)
            for observer in list(self._tick_observers):
                observer(self)

    def run_until(
        self, predicate: Callable[["Cluster"], bool], max_steps: int = 1000
    ) -> bool:
        for _ in range(max_steps):
            if predicate(self):
                return True
            self.step(1)
        return predicate(self)

    # -- leadership --------------------------------------------------------------
    def leader(self) -> RaftNode | None:
        leaders = [
            n
            for n in self.nodes.values()
            if n.alive and not n.decommissioned and n.role == "leader"
        ]
        if not leaders:
            return None
        return max(leaders, key=lambda n: (n.current_term, n.node_id))

    def wait_for_leader(self, max_steps: int = 500) -> RaftNode | None:
        self.run_until(lambda c: c.leader() is not None, max_steps)
        return self.leader()

    def client(
        self,
        client_id: str = "client-1",
        contact_nodes: list[str] | None = None,
        timeout_steps: int = 400,
    ) -> ClusterClient:
        return ClusterClient(
            self,
            client_id=client_id,
            contact_nodes=contact_nodes,
            timeout_steps=timeout_steps,
        )

    # -- faults ---------------------------------------------------------------------
    def kill(self, node_id: str) -> None:
        self.nodes[node_id].alive = False

    def restart(self, node_id: str) -> RaftNode:
        old = self.nodes[node_id]
        node = self._make_node(node_id, old.config)
        self.nodes[node_id] = node
        return node

    def restart_all(self) -> None:
        for node_id in list(self.nodes):
            if not self.nodes[node_id].decommissioned:
                self.restart(node_id)

    def partition(self, groups: list[set[str]]) -> None:
        self.network.partition(groups)

    def isolate(self, node_id: str) -> None:
        self.network.isolate(node_id)

    def heal(self) -> None:
        self.network.heal()

    def set_drop_rate(self, drop_rate: float) -> None:
        self.network.set_drop_rate(drop_rate)

    def set_delay(self, base_delay: int, extra_delay: int = 0) -> None:
        self.network.set_delay(base_delay, extra_delay)

    # -- membership ---------------------------------------------------------------------
    def members(self) -> set[str]:
        leader = self.leader()
        if leader is not None:
            return set(leader.config.new)
        any_node = next(iter(self.nodes.values()))
        return set(any_node.config.new)

    def add_member(self, node_id: str, max_steps: int = 3000) -> RaftNode:
        """Add one server: catch it up as a learner, then joint consensus."""
        leader = self.wait_for_leader(max_steps)
        if leader is None:
            raise RuntimeError("no leader available for membership change")
        if node_id in leader.config.union:
            raise ValueError(f"{node_id} is already a member")
        if node_id in self.nodes and not self.nodes[node_id].decommissioned:
            node = self.nodes[node_id]
        else:
            node = self._make_node(node_id, leader.config)
            self.nodes[node_id] = node
        leader.add_learner(node_id)
        caught_up = self.run_until(
            lambda c: leader.match_index.get(node_id, 0) >= leader.last_log_index
            and leader.role == "leader",
            max_steps,
        )
        if not caught_up:
            raise RuntimeError(f"learner {node_id} did not catch up")
        leader.propose_membership(set(leader.config.new) | {node_id})
        done = self.run_until(
            lambda c: self._membership_settled(node_id, present=True), max_steps
        )
        if not done:
            raise RuntimeError(f"adding {node_id} did not settle")
        return node

    def remove_member(self, node_id: str, max_steps: int = 3000) -> None:
        """Remove one server via joint consensus, then decommission it."""
        leader = self.wait_for_leader(max_steps)
        if leader is None:
            raise RuntimeError("no leader available for membership change")
        if node_id not in leader.config.new:
            raise ValueError(f"{node_id} is not a member")
        leader.propose_membership(set(leader.config.new) - {node_id})
        done = self.run_until(
            lambda c: self._membership_settled(node_id, present=False), max_steps
        )
        if not done:
            raise RuntimeError(f"removing {node_id} did not settle")
        self.nodes[node_id].decommissioned = True

    def _membership_settled(self, node_id: str, present: bool) -> bool:
        leader = self.leader()
        if leader is None or leader.config.is_joint:
            return False
        if leader.config_index > leader.commit_index:
            return False
        if present:
            node = self.nodes[node_id]
            return (
                node_id in leader.config.new
                and node.commit_index >= leader.commit_index
            )
        return node_id not in leader.config.new

    # -- convergence / observability -------------------------------------------------
    def converged(self) -> bool:
        leader = self.leader()
        if leader is None:
            return False
        now = self.clock.now
        reference = leader.state_machine.kv_items(now=now)
        for node in self.nodes.values():
            if not node.alive or node.decommissioned:
                continue
            if node.node_id not in leader.config.union:
                continue
            if node.last_applied < leader.commit_index:
                return False
            if node.state_machine.kv_items(now=now) != reference:
                return False
        return True

    def run_until_converged(self, max_steps: int = 3000) -> bool:
        return self.run_until(lambda c: c.converged(), max_steps)

    # -- v2 observability / safety -------------------------------------------------
    def metrics_report(self) -> dict[str, Any]:
        """Per-node counters, cluster totals and network stats."""
        from .metrics import Metrics

        per_node = {
            nid: node.metrics() for nid, node in sorted(self.nodes.items())
        }
        return {
            "tick": self.clock.now,
            "nodes": per_node,
            "totals": Metrics.totals(per_node),
            "network": dict(self.network.stats),
        }

    def check_invariants(self, checker: Any = None) -> dict[str, Any]:
        """Run the Raft invariant checker against the current state."""
        from .invariants import check_invariants

        return check_invariants(self, checker=checker)

    def run_chaos(self, plan: Any, workload: Any = None, **kwargs: Any) -> dict[str, Any]:
        """Run a declarative fault plan; see :mod:`dkv_cluster.chaos`."""
        from .chaos import run_chaos

        return run_chaos(self, plan, workload=workload, **kwargs)

    def export_backup(self, path: str | Path) -> dict[str, Any]:
        """Write a JSON backup of the leader's state to ``path``."""
        from .backup import export_backup

        return export_backup(self, path)

    def restore_from(self, path: str | Path) -> "Cluster":
        """Restore a backup into this cluster via a replicated entry."""
        from .backup import restore_into

        return restore_into(self, path)

    def status(self) -> dict[str, dict[str, Any]]:
        return {nid: node.status() for nid, node in sorted(self.nodes.items())}

    def health_report(self) -> dict[str, Any]:
        leader = self.leader()
        statuses = self.status()
        alive_members = [
            nid
            for nid, s in statuses.items()
            if s["alive"] and leader is not None and nid in leader.config.union
        ]
        commit_lag = {}
        if leader is not None:
            for nid, s in statuses.items():
                if s["alive"]:
                    commit_lag[nid] = leader.commit_index - s["commit_index"]
        healthy = (
            leader is not None
            and leader.config.has_majority(set(alive_members))
            and all(lag == 0 for lag in commit_lag.values())
        )
        return {
            "tick": self.clock.now,
            "leader": leader.node_id if leader else None,
            "term": leader.current_term if leader else None,
            "members": sorted(leader.config.new) if leader else [],
            "joint_consensus": leader.config.is_joint if leader else False,
            "alive_nodes": [nid for nid, s in statuses.items() if s["alive"]],
            "dead_nodes": [nid for nid, s in statuses.items() if not s["alive"]],
            "commit_lag": commit_lag,
            "partitioned": self.network.partitioned,
            "network": dict(self.network.stats),
            "nodes": statuses,
            "healthy": healthy,
        }
