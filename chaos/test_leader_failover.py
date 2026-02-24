"""
test_leader_failover.py

Scenario:
1. Find the current leader.
2. Kill the leader container.
3. Wait for a new leader to be elected (poll /health every 500 ms).
4. Write a key to the new leader — must succeed.
5. Restart the killed node and verify it rejoins and syncs the key.
"""
from __future__ import annotations

import time
import pytest

from conftest import (
    NODES, put, get, health,
    kill_container, start_container,
    wait_for_leader, current_leader,
)


@pytest.mark.chaos
def test_leader_failover(cluster):
    # ---- 1. Identify the leader ----
    leader = wait_for_leader(timeout=15)
    print(f"\n[failover] leader before kill: {leader.name}")

    followers = [n for n in NODES if n.name != leader.name]

    # ---- 2. Kill the leader ----
    kill_container(leader.name)
    time.sleep(0.5)  # let the OS process the kill

    # ---- 3. Wait for a new leader ----
    new_leader = wait_for_leader(nodes=followers, timeout=10)
    print(f"[failover] new leader after kill: {new_leader.name}")
    assert new_leader.name != leader.name, "New leader must differ from killed node"

    # ---- 4. Write to the new leader ----
    resp = put(new_leader, "failover_key", "failover_value")
    assert resp.status_code == 200, f"Write to new leader failed: {resp.text}"

    # ---- 5. Restart killed node and verify sync ----
    start_container(leader.name)
    print(f"[failover] restarted {leader.name}, waiting for sync...")

    deadline = time.time() + 15
    synced = False
    while time.time() < deadline:
        h = health(leader)
        if h and h.get("raft_state") in ("Follower", "Leader"):
            resp = get(leader, "failover_key")
            if resp.status_code == 200 and resp.text == "failover_value":
                synced = True
                break
        time.sleep(0.5)

    assert synced, f"{leader.name} did not sync 'failover_key' within 15s"
    print(f"[failover] {leader.name} successfully rejoined and synced.")
