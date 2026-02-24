package api

import (
	"time"

	"github.com/gin-gonic/gin"
	"github.com/rs/zerolog/log"

	"github.com/apollo/dkv/internal/metrics"
	"github.com/apollo/dkv/internal/store"
)

// Logger returns a gin middleware that logs every request as structured JSON
// and records Prometheus metrics.
func Logger(nodeID string) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()

		latency := time.Since(start)
		status := c.Writer.Status()
		statusStr := "success"
		if status >= 400 {
			statusStr = "error"
		}
		op := c.Request.Method + " " + c.FullPath()

		metrics.RequestTotal.WithLabelValues(op, statusStr).Inc()
		metrics.RequestDuration.WithLabelValues(op).Observe(latency.Seconds())

		log.Info().
			Str("node_id", nodeID).
			Str("operation", op).
			Str("path", c.Request.URL.Path).
			Int("status_code", status).
			Int64("latency_ms", latency.Milliseconds()).
			Str("client_ip", c.ClientIP()).
			Msg("request")
	}
}

// MetricsCollector updates Raft and key-count gauges every 5 s.
// Run in a goroutine.
func MetricsCollector(nodeID string, kv *store.KVStore) {
	for {
		stateStr := kv.RaftState().String()
		var stateVal float64
		switch stateStr {
		case "Candidate":
			stateVal = 1
		case "Leader":
			stateVal = 2
		}
		metrics.RaftState.WithLabelValues(nodeID).Set(stateVal)
		metrics.RaftTerm.WithLabelValues(nodeID).Set(float64(kv.RaftTerm()))
		metrics.RaftCommitIndex.WithLabelValues(nodeID).Set(float64(kv.CommitIndex()))
		metrics.RaftPeers.WithLabelValues(nodeID).Set(float64(kv.PeersCount()))
		metrics.KeysTotal.WithLabelValues(nodeID).Set(float64(kv.Len()))
		time.Sleep(5 * time.Second)
	}
}
