"""
validators.py — Linearizability and data-loss checkers.

After any chaos test, call these validators with a list of acknowledged writes
to assert system correctness.
"""
from __future__ import annotations

import time
from typing import Dict, Optional

from conftest import NODES, NodeInfo, get, health


class LinearizabilityError(AssertionError):
    """Raised when nodes disagree on a key's value."""


def assert_all_nodes_agree(
    keys: Dict[str, str],
    nodes=None,
    convergence_timeout: int = 5,
) -> None:
    """
    Verify that every key in `keys` maps to the expected value on every node
    within `convergence_timeout` seconds.

    Args:
        keys: {key: expected_value}
        nodes: list of NodeInfo (defaults to all NODES)
        convergence_timeout: seconds to wait for convergence after healing
    """
    nodes = nodes or NODES
    deadline = time.time() + convergence_timeout

    while time.time() < deadline:
        mismatches = _find_mismatches(keys, nodes)
        if not mismatches:
            return  # all nodes agree
        time.sleep(0.2)

    # Final check after timeout
    mismatches = _find_mismatches(keys, nodes)
    if mismatches:
        details = "\n".join(
            f"  key={k!r}: node={node.name} got={got!r} expected={expected!r}"
            for k, node, got, expected in mismatches
        )
        raise LinearizabilityError(
            f"Linearizability violation after {convergence_timeout}s:\n{details}"
        )


def assert_no_data_loss(
    acknowledged_writes: Dict[str, str],
    nodes=None,
    convergence_timeout: int = 5,
) -> None:
    """
    Verify that all acknowledged writes are present on the cluster leader.

    Args:
        acknowledged_writes: {key: value} dict of writes that received a 200 OK
        nodes: list of NodeInfo to poll for leader
        convergence_timeout: seconds to wait
    """
    nodes = nodes or NODES
    deadline = time.time() + convergence_timeout

    while time.time() < deadline:
        leader = _find_leader(nodes)
        if leader:
            missing = _find_missing(acknowledged_writes, leader)
            if not missing:
                return
        time.sleep(0.3)

    leader = _find_leader(nodes)
    if not leader:
        raise LinearizabilityError("No leader found during data-loss check")

    missing = _find_missing(acknowledged_writes, leader)
    if missing:
        details = "\n".join(f"  key={k!r} expected={v!r}" for k, v in missing.items())
        raise LinearizabilityError(
            f"Data loss detected — {len(missing)} acknowledged writes not found:\n{details}"
        )


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _find_mismatches(keys: Dict[str, str], nodes) -> list:
    mismatches = []
    for k, expected in keys.items():
        for node in nodes:
            resp = get(node, k)
            if resp.status_code == 200:
                got = resp.text
                if got != expected:
                    mismatches.append((k, node, got, expected))
            elif resp.status_code == 404:
                mismatches.append((k, node, "<not found>", expected))
    return mismatches


def _find_missing(writes: Dict[str, str], node: NodeInfo) -> Dict[str, str]:
    missing = {}
    for k, v in writes.items():
        resp = get(node, k)
        if resp.status_code != 200 or resp.text != v:
            missing[k] = v
    return missing


def _find_leader(nodes) -> Optional[NodeInfo]:
    for node in nodes:
        h = health(node)
        if h and h.get("raft_state") == "Leader":
            return node
    return None
