"""
conftest.py — pytest fixtures and low-level helpers for the DKV chaos suite.

Assumes a docker-compose cluster with container names:
    dkv-node1  (port 8081)
    dkv-node2  (port 8082)
    dkv-node3  (port 8083)
"""
from __future__ import annotations

import subprocess
import time
from dataclasses import dataclass, field
from typing import Optional

import docker
import pytest
import requests

# ---------------------------------------------------------------------------
# Cluster topology
# ---------------------------------------------------------------------------

@dataclass
class NodeInfo:
    name: str          # docker container name
    http_port: int     # host-side HTTP REST port

NODES = [
    NodeInfo("dkv-node1", 8081),
    NodeInfo("dkv-node2", 8082),
    NodeInfo("dkv-node3", 8083),
]


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(scope="session")
def docker_client() -> docker.DockerClient:
    return docker.from_env()


@pytest.fixture(scope="session")
def cluster(docker_client):
    """Return the list of NodeInfo objects after verifying all nodes are up."""
    _wait_all_healthy(timeout=30)
    return NODES


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------

def node_url(node: NodeInfo, path: str) -> str:
    return f"http://127.0.0.1:{node.http_port}{path}"


def put(node: NodeInfo, key: str, value: str, timeout: int = 5) -> requests.Response:
    return requests.put(node_url(node, f"/kv/{key}"), data=value.encode(), timeout=timeout)


def get(node: NodeInfo, key: str, strong: bool = False, timeout: int = 5) -> requests.Response:
    params = {"strong": "true"} if strong else {}
    return requests.get(node_url(node, f"/kv/{key}"), params=params, timeout=timeout)


def delete(node: NodeInfo, key: str, timeout: int = 5) -> requests.Response:
    return requests.delete(node_url(node, f"/kv/{key}"), timeout=timeout)


def health(node: NodeInfo, timeout: int = 3) -> Optional[dict]:
    try:
        r = requests.get(node_url(node, "/health"), timeout=timeout)
        return r.json() if r.ok else None
    except Exception:
        return None


def current_leader(nodes=None) -> Optional[NodeInfo]:
    """Return the NodeInfo of the current leader, or None if no leader yet."""
    nodes = nodes or NODES
    for node in nodes:
        h = health(node)
        if h and h.get("raft_state") == "Leader":
            return node
    return None


def wait_for_leader(nodes=None, timeout: int = 15) -> NodeInfo:
    nodes = nodes or NODES
    deadline = time.time() + timeout
    while time.time() < deadline:
        leader = current_leader(nodes)
        if leader:
            return leader
        time.sleep(0.5)
    raise TimeoutError(f"No leader elected within {timeout}s")


# ---------------------------------------------------------------------------
# Docker helpers
# ---------------------------------------------------------------------------

def kill_container(name: str, signal: str = "SIGKILL") -> None:
    subprocess.run(["docker", "kill", f"--signal={signal}", name], check=True, capture_output=True)


def stop_container(name: str) -> None:
    subprocess.run(["docker", "stop", name], check=True, capture_output=True)


def start_container(name: str) -> None:
    subprocess.run(["docker", "start", name], check=True, capture_output=True)


def is_container_running(name: str) -> bool:
    result = subprocess.run(
        ["docker", "inspect", "--format", "{{.State.Running}}", name],
        capture_output=True, text=True
    )
    return result.stdout.strip() == "true"


# ---------------------------------------------------------------------------
# Network helpers (require root / Docker network manipulation)
# ---------------------------------------------------------------------------

def add_network_delay(container: str, delay_ms: int) -> None:
    """Add symmetric latency using tc netem inside the container."""
    subprocess.run(
        ["docker", "exec", container, "tc", "qdisc", "add", "dev", "eth0",
         "root", "netem", "delay", f"{delay_ms}ms"],
        check=True, capture_output=True
    )


def remove_network_delay(container: str) -> None:
    subprocess.run(
        ["docker", "exec", container, "tc", "qdisc", "del", "dev", "eth0", "root"],
        capture_output=True  # ignore errors if already removed
    )


def block_traffic(container: str, target_container: str) -> None:
    """Drop all traffic from container → target_container using iptables."""
    target_ip = _container_ip(target_container)
    subprocess.run(
        ["docker", "exec", container, "iptables", "-A", "OUTPUT",
         "-d", target_ip, "-j", "DROP"],
        check=True, capture_output=True
    )


def unblock_traffic(container: str, target_container: str) -> None:
    target_ip = _container_ip(target_container)
    subprocess.run(
        ["docker", "exec", container, "iptables", "-D", "OUTPUT",
         "-d", target_ip, "-j", "DROP"],
        capture_output=True
    )


def _container_ip(name: str) -> str:
    result = subprocess.run(
        ["docker", "inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", name],
        capture_output=True, text=True, check=True
    )
    return result.stdout.strip()


# ---------------------------------------------------------------------------
# Internal
# ---------------------------------------------------------------------------

def _wait_all_healthy(timeout: int = 30) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        up = sum(1 for n in NODES if health(n) is not None)
        if up == len(NODES):
            return
        time.sleep(1)
    raise RuntimeError("Not all nodes became healthy within timeout")
