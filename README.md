# dkv — Distributed Key-Value Store

A production-grade distributed KV store built in Go with Raft consensus, a Python chaos testing suite, and full observability via Prometheus + Grafana.

---

## Architecture

```mermaid
graph TD
    C[Client] --> GW[REST / gRPC API]
    GW --> N1[Node 1 Leader]
    GW --> N2[Node 2 Follower]
    GW --> N3[Node 3 Follower]
    N1 -- Raft replication --> N2
    N1 -- Raft replication --> N3
    N1 --> B1[(BoltDB)]
    N2 --> B2[(BoltDB)]
    N3 --> B3[(BoltDB)]
    N1 --> P[Prometheus]
    N2 --> P
    N3 --> P
    P --> G[Grafana]
```

**Key design decisions:**

| Decision | Choice | Reason |
|---|---|---|
| Consensus | hashicorp/raft | Battle-tested, Go-native |
| Storage | BoltDB (bbolt) | Embedded, no external deps |
| Serialization | JSON (log entries) + Protobuf (gRPC) | Simple log format, efficient transport |
| Cluster size | 3 nodes | Tolerates 1 failure |
| Write consistency | Linearizable (via Raft majority commit) | Correctness over availability |
| Read consistency | Configurable — strong (leader barrier) or eventual (local FSM) | Demonstrates understanding of tradeoffs |

---

## Quick Start

```bash
# Start 3-node cluster + Prometheus + Grafana
docker compose -f deployments/docker-compose.yml up --build -d

# Check health
curl http://127.0.0.1:8081/health | jq .

# Open Grafana dashboard
open http://localhost:3000
```

---

## API Reference

### REST

All nodes expose HTTP on ports `8081`, `8082`, `8083`.

```bash
# PUT
curl -X PUT http://127.0.0.1:8081/kv/mykey -d "myvalue"

# GET (eventual consistency)
curl http://127.0.0.1:8081/kv/mykey

# GET (strong consistency — read from leader)
curl "http://127.0.0.1:8081/kv/mykey?strong=true"

# DELETE
curl -X DELETE http://127.0.0.1:8081/kv/mykey

# Compare-and-swap (body: JSON with base64 expected + value)
curl -X POST http://127.0.0.1:8081/kv/mykey/cas \
  -H "Content-Type: application/json" \
  -d '{"expected":"bXl2YWx1ZQ==","value":"bmV3dmFsdWU="}'

# List keys by prefix
curl "http://127.0.0.1:8081/kv?prefix=my"

# Health
curl http://127.0.0.1:8081/health
```

### gRPC

Ports `9091`, `9092`, `9093`. Proto definition: [`proto/kv.proto`](proto/kv.proto).

```bash
grpcurl -plaintext -d '{"key":"mykey","value":"bXl2YWx1ZQ=="}' \
  127.0.0.1:9091 kv.KVService/Put
```

### Metrics

Prometheus scrape endpoint: `http://<node>:9100/metrics`

Key metrics:
- `dkv_request_total{operation, status}` — request counter
- `dkv_request_duration_seconds{operation}` — latency histogram
- `dkv_raft_state{node_id}` — 0=follower, 1=candidate, 2=leader
- `dkv_raft_term_current{node_id}`
- `dkv_raft_commit_index{node_id}`
- `dkv_keys_total{node_id}`

---

## Running Tests

```bash
# Unit tests
make test

# Unit tests with coverage
go test -v -coverprofile=coverage.out ./...
go tool cover -html=coverage.out

# Chaos tests (requires running cluster)
docker compose -f deployments/docker-compose.yml up -d
cd chaos
pytest -v --chaos-report=chaos-report.html -m chaos

# Load test (requires running cluster)
python3 chaos/load_test.py --duration 30 --concurrency 50
```

---

## What I'd Improve With More Time

1. **Consistent hashing / sharding** — partition data across nodes for horizontal scale beyond a single Raft group.
2. **Snapshot-based follower catch-up** — currently followers replay the full log on restart; snapshots would speed this up dramatically for large datasets.
3. **TTL / key expiration** — practical feature for cache-style workloads.
4. **Watch API (streaming)** — clients subscribe to key changes, useful for service discovery patterns.
5. **Jepsen-style testing** — run Elle (the Jepsen linearizability checker) against real traces for gold-standard correctness validation.
6. **Read-only replicas** — separate the read path from the Raft quorum to reduce leader load.

---

## Directory Structure

```
dkv/
├── cmd/server/main.go            # Entry point, CLI flags
├── internal/
│   ├── store/                    # FSM, BoltDB backend, KVStore service layer
│   ├── raft/                     # Raft bootstrap + join logic
│   ├── api/                      # REST (gin) + gRPC handlers + middleware
│   └── metrics/                  # Prometheus metric definitions
├── proto/kv.proto                # gRPC service definition
├── deployments/
│   ├── docker-compose.yml        # 3-node cluster + Prometheus + Grafana
│   ├── Dockerfile
│   ├── prometheus.yml
│   └── grafana/                  # Pre-provisioned dashboard
├── chaos/
│   ├── conftest.py               # pytest fixtures + Docker/network helpers
│   ├── test_leader_failover.py
│   ├── test_network_partition.py
│   ├── test_latency.py
│   ├── test_split_brain.py
│   ├── validators.py             # Linearizability + data-loss checkers
│   ├── load_test.py              # Concurrent load test script
│   └── report.py                 # HTML/JSON report generator
└── .github/workflows/ci.yml      # Build, unit tests, chaos tests
```
