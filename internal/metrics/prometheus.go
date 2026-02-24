package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// RequestTotal counts all KV operations by operation name and status.
	RequestTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "dkv",
		Name:      "request_total",
		Help:      "Total number of KV requests by operation and status.",
	}, []string{"operation", "status"})

	// RequestDuration tracks latency of each operation.
	RequestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "dkv",
		Name:      "request_duration_seconds",
		Help:      "Latency of KV requests in seconds.",
		Buckets:   prometheus.DefBuckets,
	}, []string{"operation"})

	// RaftState is a gauge: 0=follower, 1=candidate, 2=leader.
	RaftState = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "dkv",
		Name:      "raft_state",
		Help:      "Raft role: 0=follower, 1=candidate, 2=leader.",
	}, []string{"node_id"})

	// RaftTerm tracks the current Raft term.
	RaftTerm = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "dkv",
		Name:      "raft_term_current",
		Help:      "Current Raft term.",
	}, []string{"node_id"})

	// RaftCommitIndex tracks the applied log index.
	RaftCommitIndex = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "dkv",
		Name:      "raft_commit_index",
		Help:      "Raft applied log index.",
	}, []string{"node_id"})

	// RaftPeers is the number of peers in the cluster configuration.
	RaftPeers = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "dkv",
		Name:      "raft_peers_count",
		Help:      "Number of configured Raft peers.",
	}, []string{"node_id"})

	// KeysTotal tracks the number of stored keys.
	KeysTotal = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "dkv",
		Name:      "keys_total",
		Help:      "Current number of keys in the store.",
	}, []string{"node_id"})
)
