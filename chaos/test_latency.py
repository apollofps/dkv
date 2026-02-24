"""
test_latency.py

Injects 200 ms latency between all nodes and verifies:
- Writes still complete (within extended timeout)
- Reads still complete
"""
from __future__ import annotations

import time
import pytest

from conftest import NODES, put, get, wait_for_leader, add_network_delay, remove_network_delay


@pytest.mark.chaos
def test_latency_injection(cluster):
    DELAY_MS = 200

    # ---- Inject latency on all nodes ----
    print(f"\n[latency] injecting {DELAY_MS}ms delay on all nodes...")
    for node in NODES:
        try:
            add_network_delay(node.name, DELAY_MS)
        except Exception as e:
            pytest.skip(f"tc netem not available in container: {e}")

    try:
        leader = wait_for_leader(timeout=20)

        # ---- Write under latency ----
        start = time.time()
        resp = put(leader, "latency_key", "latency_value", timeout=10)
        elapsed = time.time() - start

        assert resp.status_code == 200, f"Write failed under latency: {resp.text}"
        print(f"[latency] write completed in {elapsed:.2f}s (limit 10s)")

        # ---- Read back ----
        resp = get(leader, "latency_key", timeout=5)
        assert resp.status_code == 200, f"Read failed under latency: {resp.text}"
        assert resp.text == "latency_value"
        print("[latency] read succeeded under latency")

    finally:
        # ---- Always remove latency ----
        for node in NODES:
            remove_network_delay(node.name)
        print("[latency] latency removed")
