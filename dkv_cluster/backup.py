"""JSON backup and restore of the replicated key-value state.

A backup captures the leader's full state-machine snapshot -- user
keys plus the internal dedup table, TTL leases and revision counter
-- together with the visible key-value view at export time:

.. code-block:: json

    {"format": "dkv-backup/1", "tick": 123, "term": 4,
     "members": ["n1", "n2", "n3"], "revision": 57,
     "state": {...}, "kv": {...}}

Restore is itself a replicated log entry (``{"type": "restore",
"data": state}``), so every node installs the same state in log
order and the restore survives further failovers.  The entry is a
system entry without client dedup; applying it twice with the same
data is idempotent.  Restoring clears the in-memory change feed but
keeps the backup's revision.

TTL leases are absolute tick deadlines.  A cluster restored into a
fresh data directory starts its clock at 0, so leases are
interpreted against the new cluster's timeline; export a backup
with generous TTLs if the restored cluster must see the keys.
Because the dedup table is part of the backup, a client that keeps
writing after a restore should either continue its sequence or use
a fresh ``client_id`` -- a restarted sequence would (correctly) be
treated as retries of pre-backup writes.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .cluster import Cluster

BACKUP_FORMAT = "dkv-backup/1"


def export_backup(cluster: Cluster, path: str | Path) -> dict[str, Any]:
    """Write the leader's state to ``path`` as JSON; return the backup."""
    leader = cluster.leader()
    if leader is None:
        raise RuntimeError("cannot export a backup without a leader")
    backup = {
        "format": BACKUP_FORMAT,
        "tick": cluster.clock.now,
        "term": leader.current_term,
        "members": sorted(leader.config.new),
        "revision": leader.state_machine.revision,
        "state": leader.state_machine.snapshot(),
        "kv": leader.state_machine.kv_items(now=cluster.clock.now),
    }
    target = Path(path)
    if target.parent != Path(""):
        target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(backup, indent=2, sort_keys=True) + "\n")
    return backup


def load_backup(path: str | Path) -> dict[str, Any]:
    """Read and validate a backup file."""
    backup = json.loads(Path(path).read_text())
    if not isinstance(backup, dict) or backup.get("format") != BACKUP_FORMAT:
        raise ValueError(f"not a {BACKUP_FORMAT} backup: {path}")
    if not isinstance(backup.get("state"), dict):
        raise ValueError("backup is missing its state object")
    return backup


def restore_into(cluster: Cluster, path: str | Path, max_steps: int = 3000) -> Cluster:
    """Restore a backup into a live cluster via a replicated entry."""
    backup = load_backup(path)
    leader = cluster.wait_for_leader(max_steps)
    if leader is None:
        raise RuntimeError("cannot restore without a leader")
    index = leader.submit_system({"type": "restore", "data": backup["state"]})
    applied = cluster.run_until(
        lambda c: all(
            node.last_applied >= index
            for node in c.nodes.values()
            if node.alive and not node.decommissioned
        ),
        max_steps,
    )
    if not applied:
        raise RuntimeError("restore entry did not apply on all live nodes")
    if not cluster.run_until_converged(max_steps):
        raise RuntimeError("cluster did not converge after restore")
    return cluster


def restore_backup(
    path: str | Path,
    data_dir: str | Path,
    node_ids: list[str] | None = None,
    seed: int = 1,
) -> Cluster:
    """Create a fresh cluster in ``data_dir`` with the backup restored.

    ``data_dir`` should be a fresh (empty) directory.  Membership
    defaults to the backup's recorded members.
    """
    backup = load_backup(path)
    members = list(node_ids) if node_ids is not None else list(backup["members"])
    cluster = Cluster(members, data_dir, seed=seed)
    restore_into(cluster, path)
    return cluster
