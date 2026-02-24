"""
load_test.py — Simple concurrent load test for the DKV REST API.

Usage:
    python3 load_test.py --writes 1000 --reads 1000 --concurrency 50 --duration 30
"""
from __future__ import annotations

import argparse
import concurrent.futures
import random
import string
import time
from dataclasses import dataclass, field
from typing import List

import requests

DEFAULT_NODES = [
    "http://127.0.0.1:8081",
    "http://127.0.0.1:8082",
    "http://127.0.0.1:8083",
]


@dataclass
class Stats:
    op: str
    latencies: List[float] = field(default_factory=list)
    errors: int = 0

    def record(self, latency: float, ok: bool) -> None:
        self.latencies.append(latency)
        if not ok:
            self.errors += 1

    def percentile(self, p: float) -> float:
        if not self.latencies:
            return 0.0
        sorted_lat = sorted(self.latencies)
        idx = int(len(sorted_lat) * p / 100)
        return sorted_lat[min(idx, len(sorted_lat) - 1)] * 1000  # ms

    def report(self, elapsed: float) -> None:
        total = len(self.latencies)
        rps = total / elapsed if elapsed > 0 else 0
        print(
            f"  {self.op:10s}  total={total:6d}  rps={rps:7.1f}  "
            f"p50={self.percentile(50):6.1f}ms  "
            f"p95={self.percentile(95):6.1f}ms  "
            f"p99={self.percentile(99):6.1f}ms  "
            f"errors={self.errors}"
        )


def _rand_key() -> str:
    return "k_" + "".join(random.choices(string.ascii_lowercase, k=8))


def _rand_val(size: int = 64) -> str:
    return "".join(random.choices(string.ascii_letters, k=size))


def do_write(session: requests.Session, base: str, key: str, val: str) -> tuple[float, bool]:
    start = time.perf_counter()
    try:
        r = session.put(f"{base}/kv/{key}", data=val.encode(), timeout=5)
        return time.perf_counter() - start, r.status_code == 200
    except Exception:
        return time.perf_counter() - start, False


def do_read(session: requests.Session, base: str, key: str) -> tuple[float, bool]:
    start = time.perf_counter()
    try:
        r = session.get(f"{base}/kv/{key}", timeout=5)
        return time.perf_counter() - start, r.status_code in (200, 404)
    except Exception:
        return time.perf_counter() - start, False


def run_load_test(nodes: List[str], duration: int, concurrency: int) -> None:
    write_stats = Stats("write")
    read_stats = Stats("read")

    # Pre-populate some keys for reads
    seed_keys = [_rand_key() for _ in range(200)]
    with requests.Session() as s:
        for k in seed_keys[:50]:
            s.put(f"{nodes[0]}/kv/{k}", data=_rand_val().encode(), timeout=5)

    print(f"\nLoad test: {concurrency} workers, {duration}s, {len(nodes)} node(s)")
    print("-" * 70)

    stop_at = time.time() + duration

    def worker():
        with requests.Session() as session:
            while time.time() < stop_at:
                base = random.choice(nodes)
                if random.random() < 0.5:
                    k, v = _rand_key(), _rand_val()
                    lat, ok = do_write(session, base, k, v)
                    write_stats.record(lat, ok)
                else:
                    k = random.choice(seed_keys)
                    lat, ok = do_read(session, base, k)
                    read_stats.record(lat, ok)

    start = time.time()
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as ex:
        futs = [ex.submit(worker) for _ in range(concurrency)]
        concurrent.futures.wait(futs)
    elapsed = time.time() - start

    print("Results:")
    write_stats.report(elapsed)
    read_stats.report(elapsed)
    total = len(write_stats.latencies) + len(read_stats.latencies)
    print(f"\n  total_rps = {total / elapsed:.1f} req/s")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--duration", type=int, default=30, help="Test duration in seconds")
    ap.add_argument("--concurrency", type=int, default=50, help="Concurrent workers")
    ap.add_argument("--nodes", nargs="+", default=DEFAULT_NODES)
    args = ap.parse_args()
    run_load_test(args.nodes, args.duration, args.concurrency)


if __name__ == "__main__":
    main()
