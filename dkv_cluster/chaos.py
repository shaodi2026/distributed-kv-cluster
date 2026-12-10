"""Declarative chaos testing: fault plans plus a workload, checked.

A plan is a list of scheduled actions.  Each action is either a
tuple ``(tick, action, *args)`` or a dict ``{"tick": t, "action":
name, ...}``; ticks are relative to the tick at which the run
starts.  Supported actions:

* ``kill`` / ``restart`` / ``isolate`` -- ``(tick, "kill", "n1")``
* ``partition`` -- ``(tick, "partition", [["n1"], ["n2", "n3"]])``
* ``heal`` -- ``(tick, "heal")``
* ``drop_rate`` -- ``(tick, "drop_rate", 0.1)``
* ``delay`` -- ``(tick, "delay", base_delay, extra_delay)``

A workload is a list of ``(tick, op)`` pairs executed through a
real client, where ``op`` is ``("put", k, v)``, ``("put_ttl", k, v,
ttl)``, ``("get", k)``, ``("delete", k)`` or ``("cas", k, expected,
v)``.  An op that cannot complete (for example during a partition)
is recorded as failed, never fatal.

Actions are applied from a tick observer, so they land on schedule
even while a client operation is driving the clock -- killing the
leader in the middle of a write is exactly the point.  An
:class:`~dkv_cluster.invariants.InvariantChecker` observes every
tick.  After the plan and workload finish, the runner heals the
network, restarts dead nodes and settles until the cluster
converges or the settle budget runs out, then reports.
"""

from __future__ import annotations

import random
from typing import Any

from .client import UnavailableError
from .invariants import InvariantChecker

_ACTIONS = ("kill", "restart", "partition", "isolate", "heal", "drop_rate", "delay")


def _normalize_action(entry: Any) -> tuple[int, str, tuple[Any, ...]]:
    if isinstance(entry, dict):
        tick = entry["tick"]
        action = entry["action"]
        if action in ("kill", "restart", "isolate"):
            args = (entry["node"],)
        elif action == "partition":
            args = (entry["groups"],)
        elif action == "drop_rate":
            args = (entry["rate"],)
        elif action == "delay":
            args = (entry.get("base_delay", 1), entry.get("extra_delay", 0))
        elif action == "heal":
            args = ()
        else:
            raise ValueError(f"unknown chaos action: {action!r}")
        return int(tick), str(action), args
    if isinstance(entry, (list, tuple)) and len(entry) >= 2:
        tick, action, args = entry[0], entry[1], tuple(entry[2:])
        if action not in _ACTIONS:
            raise ValueError(f"unknown chaos action: {action!r}")
        return int(tick), str(action), args
    raise ValueError(f"invalid chaos plan entry: {entry!r}")


def _apply_action(cluster: Any, action: str, args: tuple[Any, ...]) -> None:
    if action == "kill":
        cluster.kill(args[0])
    elif action == "restart":
        cluster.restart(args[0])
    elif action == "isolate":
        cluster.isolate(args[0])
    elif action == "partition":
        cluster.partition([set(g) for g in args[0]])
    elif action == "heal":
        cluster.heal()
    elif action == "drop_rate":
        cluster.set_drop_rate(float(args[0]))
    elif action == "delay":
        cluster.set_delay(int(args[0]), int(args[1]) if len(args) > 1 else 0)
    else:  # pragma: no cover - guarded by _normalize_action
        raise ValueError(f"unknown chaos action: {action!r}")


def _execute_op(client: Any, op: tuple[Any, ...]) -> Any:
    kind = op[0]
    if kind == "put":
        client.put(op[1], op[2])
        return True
    if kind == "put_ttl":
        client.put(op[1], op[2], ttl_ticks=op[3])
        return True
    if kind == "get":
        return client.get(op[1])
    if kind == "delete":
        return client.delete(op[1])
    if kind == "cas":
        return client.cas(op[1], op[2], op[3])
    if kind == "batch_put":
        client.batch_put(op[1])
        return True
    raise ValueError(f"unknown workload op: {op!r}")


def run_chaos(
    cluster: Any,
    plan: Any,
    workload: Any = None,
    max_ticks: int = 2000,
    settle_ticks: int = 600,
    checker: InvariantChecker | None = None,
    client_timeout_steps: int = 200,
) -> dict[str, Any]:
    """Run ``plan`` + ``workload`` against ``cluster`` and report.

    Returns a dict with ``ticks_run``, ``actions_applied``,
    ``ops_succeeded``, ``ops_failed``, ``op_results``,
    ``invariants_ok``, ``violations``, ``converged``, ``final_kv``
    (the leader's visible key-value state) and ``metrics`` (cluster
    totals).  The cluster is left healed and settled.
    """
    actions = sorted((_normalize_action(e) for e in (plan or [])), key=lambda a: a[0])
    ops = sorted(((int(t), tuple(op)) for t, op in (workload or [])), key=lambda o: o[0])
    active_checker = checker if checker is not None else InvariantChecker()
    start_tick = cluster.clock.now
    state: dict[str, Any] = {
        "actions_applied": 0,
        "next_action": 0,
        "op_results": [],
    }

    def observer(c: Any) -> None:
        elapsed = c.clock.now - start_tick
        while state["next_action"] < len(actions):
            tick, action, args = actions[state["next_action"]]
            if tick > elapsed:
                break
            _apply_action(c, action, args)
            state["actions_applied"] += 1
            state["next_action"] += 1
        active_checker.observe(c)

    cluster.add_tick_observer(observer)
    try:
        # Actions scheduled at tick 0 land before the first step.
        observer(cluster)
        client = cluster.client(
            "chaos-client", timeout_steps=client_timeout_steps
        )
        for tick, op in ops:
            while (
                cluster.clock.now - start_tick < tick
                and cluster.clock.now - start_tick < max_ticks
            ):
                cluster.step(1)
            if cluster.clock.now - start_tick >= max_ticks:
                state["op_results"].append(
                    {"tick": tick, "op": op, "ok": False, "result": "budget"}
                )
                continue
            try:
                result = _execute_op(client, op)
                state["op_results"].append(
                    {"tick": tick, "op": op, "ok": True, "result": result}
                )
            except UnavailableError:
                state["op_results"].append(
                    {"tick": tick, "op": op, "ok": False, "result": None}
                )
        last_tick = 0
        if actions:
            last_tick = max(last_tick, actions[-1][0])
        if ops:
            last_tick = max(last_tick, ops[-1][0])
        while (
            cluster.clock.now - start_tick < last_tick
            and cluster.clock.now - start_tick < max_ticks
        ):
            cluster.step(1)
        # Settle: heal everything, restart the dead, converge.
        cluster.heal()
        cluster.set_drop_rate(0.0)
        cluster.set_delay(1, 0)
        for node_id in sorted(cluster.nodes):
            node = cluster.nodes[node_id]
            if not node.alive and not node.decommissioned:
                cluster.restart(node_id)
        converged = False
        for _ in range(settle_ticks):
            if cluster.converged():
                converged = True
                break
            cluster.step(1)
        converged = converged or cluster.converged()
    finally:
        cluster.remove_tick_observer(observer)

    report = active_checker.check(cluster)
    leader = cluster.leader()
    final_kv = (
        leader.state_machine.kv_items(now=cluster.clock.now)
        if leader is not None
        else {}
    )
    ops_succeeded = sum(1 for r in state["op_results"] if r["ok"])
    return {
        "ticks_run": cluster.clock.now - start_tick,
        "actions_applied": state["actions_applied"],
        "ops_succeeded": ops_succeeded,
        "ops_failed": len(state["op_results"]) - ops_succeeded,
        "op_results": state["op_results"],
        "invariants_ok": report["ok"],
        "violations": report["violations"],
        "checks": report["checks"],
        "converged": converged,
        "final_kv": final_kv,
        "metrics": cluster.metrics_report()["totals"],
    }


def random_fault_plan(
    seed: int,
    node_ids: list[str],
    ticks: int = 100,
    n_actions: int = 6,
) -> list[tuple[Any, ...]]:
    """Generate a deterministic random fault plan for ``seed``."""
    rng = random.Random(seed)
    nodes = sorted(node_ids)
    plan: list[tuple[Any, ...]] = []
    for _ in range(n_actions):
        tick = rng.randint(0, ticks)
        kind = rng.choice(
            ["kill", "restart", "isolate", "heal", "partition", "drop_rate", "delay"]
        )
        if kind in ("kill", "restart", "isolate"):
            plan.append((tick, kind, rng.choice(nodes)))
        elif kind == "partition":
            shuffled = nodes[:]
            rng.shuffle(shuffled)
            cut = rng.randint(1, len(shuffled) - 1) if len(shuffled) > 1 else 1
            plan.append(
                (tick, "partition", [sorted(shuffled[:cut]), sorted(shuffled[cut:])])
            )
        elif kind == "drop_rate":
            plan.append((tick, "drop_rate", rng.choice([0.05, 0.1, 0.2])))
        elif kind == "delay":
            plan.append((tick, "delay", rng.randint(1, 3), rng.randint(0, 2)))
        else:
            plan.append((tick, "heal"))
    plan.sort(key=lambda entry: entry[0])
    return plan
