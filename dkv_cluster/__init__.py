"""distributed-kv-cluster: a Raft-replicated key-value store on an LSM engine.

Pure Python, zero dependencies, deterministic simulation: no sockets,
no threads, no wall-clock sleeps.  See README.md for the architecture.
"""

from .backup import export_backup, load_backup, restore_backup, restore_into
from .chaos import random_fault_plan, run_chaos
from .client import ClusterClient, UnavailableError, Watcher
from .cluster import Cluster
from .invariants import InvariantChecker, check_invariants
from .lsm import LSMStore
from .metrics import Metrics
from .raft import Config, LogEntry, RaftNode
from .state_machine import KVStateMachine

__version__ = "2.0.0"

__all__ = [
    "Cluster",
    "ClusterClient",
    "Config",
    "InvariantChecker",
    "KVStateMachine",
    "LSMStore",
    "LogEntry",
    "Metrics",
    "RaftNode",
    "UnavailableError",
    "Watcher",
    "check_invariants",
    "export_backup",
    "load_backup",
    "random_fault_plan",
    "restore_backup",
    "restore_into",
    "run_chaos",
    "__version__",
]
