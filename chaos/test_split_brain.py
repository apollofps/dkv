"""
test_split_brain.py

Scenario:
Partition into [node1, node2] (majority) and [node3] (minority).

Assertions:
- Minority rejects writes (no leader or leader steps down).
- Majority continues serving writes.
- After healing, state converges across all 3 nodes.
"""
from __future__ import annotations

import time
import pytest

from conftest import (
    NODES, put, get,
    block_traffic, unblock_traffic,
    wait_for_leader, health,
)
from validators import assert_all_nodes_agree, assert_no_data_loss


@pytest.mark.chaos
def test_split_brain(cluster):
    minority = NODES[2]
    majority = NODES[:2]

    # ---- Isolate minority ----
    print(f"\n[split-brain] isolating {minority.name}")
    for m in majority:
        block_traffic(minority.name, m.name)
        block_traffic(m.name, minority.name)

    time.sleep(4)  # wait for heartbeat timeouts

    # ---- Minority must reject writes ----
    resp = put(minority, "sb_key", "sb_val", timeout=3)
    assert resp.status_code in (500, 503, 408, 504), (
        f"minority should reject write, got {resp.status_code}: {resp.text}"
    )
    print(f"[split-brain] minority rejected write ({resp.status_code}) ✓")

    # ---- Majority accepts writes ----
    leader = wait_for_leader(nodes=majority, timeout=10)
    acknowledged: dict[str, str] = {}
    for i in range(5):
        k, v = f"sb_key_{i}", f"sb_val_{i}"
        r = put(leader, k, v)
        assert r.status_code == 200, f"majority write {i} failed: {r.text}"
        acknowledged[k] = v
    print(f"[split-brain] wrote {len(acknowledged)} keys to majority ✓")

    # ---- Heal partition ----
    for m in majority:
        unblock_traffic(minority.name, m.name)
        unblock_traffic(m.name, minority.name)
    print("[split-brain] partition healed — waiting for convergence")

    # ---- All nodes must converge ----
    assert_all_nodes_agree(acknowledged, convergence_timeout=10)
    assert_no_data_loss(acknowledged, convergence_timeout=10)
    print("[split-brain] all nodes converged, no data loss ✓")
