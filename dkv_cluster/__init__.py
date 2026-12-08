"""distributed-kv-cluster: a Raft-replicated key-value store on an LSM engine.

Pure Python, zero dependencies, deterministic simulation: no sockets,
no threads, no wall-clock sleeps.  See README.md for the architecture.
"""

from .client import ClusterClient, UnavailableError
from .cluster import Cluster
from .lsm import LSMStore
from .raft import Config, LogEntry, RaftNode

__version__ = "0.1.0"

__all__ = [
    "Cluster",
    "ClusterClient",
    "Config",
    "LSMStore",
    "LogEntry",
    "RaftNode",
    "UnavailableError",
    "__version__",
]
