"""Shared helpers for the test-suite (imported via sys.path in each file)."""

import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dkv_cluster import Cluster  # noqa: E402


def make_cluster(test_case, node_ids=("n1", "n2", "n3"), **kwargs):
    tmp = tempfile.TemporaryDirectory()
    test_case.addCleanup(tmp.cleanup)
    kwargs.setdefault("seed", 42)
    cluster = Cluster(list(node_ids), tmp.name, **kwargs)
    leader = cluster.wait_for_leader(500)
    assert leader is not None, "cluster failed to elect a leader"
    return cluster
