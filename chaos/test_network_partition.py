"""
test_network_partition.py

Scenario (split-brain + convergence):
1. Partition node3 away from nodes 1 and 2 by blocking traffic both ways.
2. Verify the minority side (node3) rejects writes.
3. Send 10 writes to the majority partition.
4. Heal the partition.
5. Verify node3 eventually has all 10 writes (linearizability convergence).
"""
from __future__ import annotations

import time
import pytest

from conftest import (
    NODES, put, get, health,
    block_traffic, unblock_traffic,
    wait_for_leader,
)

MINORITY = NODES[2]      # node3
MAJORITY = NODES[:2]     # node1, node2
NUM_WRITES = 10


@pytest.mark.chaos
def test_network_partition(cluster):
    # ---- 1. Partition node3 ----
    print(f"\n[partition] isolating {MINORITY.name}...")
    for majority_node in MAJORITY:
        block_traffic(MINORITY.name, majority_node.name)
        block_traffic(majority_node.name, MINORITY.name)

    time.sleep(3)  # let heartbeats time out on minority side

    # ---- 2. Minority should reject writes ----
    resp = put(MINORITY, "split_brain_test", "should_fail", timeout=3)
    assert resp.status_code in (503, 500, 408), (
        f"Expected minority to reject write, got {resp.status_code}: {resp.text}"
    )
    print(f"[partition] minority correctly rejected write: {resp.status_code}")

    # ---- 3. Writes to majority ----
    majority_leader = wait_for_leader(nodes=MAJORITY, timeout=10)
    written_keys = {}
    for i in range(NUM_WRITES):
        key = f"partition_key_{i}"
        val = f"value_{i}"
        r = put(majority_leader, key, val)
        assert r.status_code == 200, f"Majority write {i} failed: {r.text}"
        written_keys[key] = val
    print(f"[partition] wrote {NUM_WRITES} keys to majority")

    # ---- 4. Heal partition ----
    for majority_node in MAJORITY:
        unblock_traffic(MINORITY.name, majority_node.name)
        unblock_traffic(majority_node.name, MINORITY.name)
    print("[partition] partition healed, waiting for convergence...")

    # ---- 5. Verify node3 converges ----
    deadline = time.time() + 10
    converged = False
    while time.time() < deadline:
        all_found = all(
            get(MINORITY, k).status_code == 200 and get(MINORITY, k).text == v
            for k, v in written_keys.items()
        )
        if all_found:
            converged = True
            break
        time.sleep(0.5)

    assert converged, f"{MINORITY.name} did not converge within 10s after healing"
    print(f"[partition] {MINORITY.name} converged — all {NUM_WRITES} keys present.")
