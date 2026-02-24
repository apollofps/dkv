package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"google.golang.org/grpc"

	"github.com/apollo/dkv/internal/api"
	raftnode "github.com/apollo/dkv/internal/raft"
	"github.com/apollo/dkv/internal/store"
	kvpb "github.com/apollo/dkv/proto/kvpb"
)

func main() {
	nodeID := flag.String("id", "", "Unique node ID (required)")
	raftAddr := flag.String("raft-addr", "127.0.0.1:7000", "Raft TCP address")
	httpAddr := flag.String("http-addr", "127.0.0.1:8080", "HTTP REST address")
	grpcAddr := flag.String("grpc-addr", "127.0.0.1:9090", "gRPC address")
	metricsAddr := flag.String("metrics-addr", "127.0.0.1:9100", "Prometheus /metrics address")
	dataDir := flag.String("data-dir", "/tmp/dkv", "Data directory")
	bootstrap := flag.Bool("bootstrap", false, "Bootstrap a new cluster (first node only)")
	joinAddr := flag.String("join", "", "Leader address to join")
	flag.Parse()

	if *nodeID == "" {
		fmt.Fprintln(os.Stderr, "error: -id is required")
		flag.Usage()
		os.Exit(1)
	}

	// --- zerolog: JSON to stdout ---
	log.Logger = zerolog.New(os.Stdout).With().
		Timestamp().
		Str("node_id", *nodeID).
		Logger()

	// --- BoltDB FSM ---
	if err := os.MkdirAll(*dataDir, 0o755); err != nil {
		log.Fatal().Err(err).Msg("mkdir data dir")
	}
	boltFSM, err := store.NewBoltFSM(filepath.Join(*dataDir, "kv.db"))
	if err != nil {
		log.Fatal().Err(err).Msg("open bolt fsm")
	}
	defer boltFSM.Close()

	// --- Raft node ---
	cfg := raftnode.Config{
		NodeID:    *nodeID,
		RaftAddr:  *raftAddr,
		DataDir:   *dataDir,
		Bootstrap: *bootstrap,
		JoinAddr:  *joinAddr,
		FSM:       boltFSM,
	}
	node, err := raftnode.NewNode(cfg)
	if err != nil {
		log.Fatal().Err(err).Msg("start raft node")
	}

	// Extract gRPC port from the full address (e.g. "0.0.0.0:9090" → "9090")
	_, grpcPort, _ := net.SplitHostPort(*grpcAddr)
	kv := store.NewKVStore(node.Raft, boltFSM, *nodeID, grpcPort)

	// --- Background metrics collector ---
	go api.MetricsCollector(*nodeID, kv)

	// --- Join existing cluster (non-bootstrap nodes) ---
	if *joinAddr != "" {
		if err := joinCluster(*joinAddr, *nodeID, *raftAddr, log.Logger); err != nil {
			log.Warn().Err(err).Str("join_addr", *joinAddr).Msg("join failed (may already be a member)")
		} else {
			log.Info().Str("join_addr", *joinAddr).Msg("joined cluster")
		}
	}

	// --- Wait for leader ---
	log.Info().Msg("waiting for leader...")
	if leader, err := raftnode.WaitForLeader(node.Raft, 15*time.Second); err != nil {
		log.Warn().Err(err).Msg("leader wait failed")
	} else {
		log.Info().Str("leader", leader).Msg("leader elected")
	}

	// --- gRPC server ---
	lis, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		log.Fatal().Err(err).Msg("grpc listen")
	}
	gs := grpc.NewServer()
	kvpb.RegisterKVServiceServer(gs, api.NewGRPCServer(kv))
	go func() {
		log.Info().Str("addr", *grpcAddr).Msg("gRPC listening")
		if err := gs.Serve(lis); err != nil {
			log.Error().Err(err).Msg("grpc serve")
		}
	}()

	// --- HTTP REST + /metrics mux ---
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	// Gin handles all other routes
	router := api.NewREST(kv)
	mux.HandleFunc("/", router.ServeHTTP)

	httpServer := &http.Server{
		Addr:    *httpAddr,
		Handler: mux,
	}
	go func() {
		log.Info().Str("addr", *httpAddr).Msg("HTTP listening")
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error().Err(err).Msg("http serve")
		}
	}()

	// Separate metrics-only server (for Prometheus scrape isolation)
	metricsServer := &http.Server{
		Addr:    *metricsAddr,
		Handler: promhttp.Handler(),
	}
	go func() {
		log.Info().Str("addr", *metricsAddr).Msg("metrics listening")
		if err := metricsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error().Err(err).Msg("metrics serve")
		}
	}()

	log.Info().Msg("node ready")

	// --- Graceful shutdown ---
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Info().Msg("shutting down")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	httpServer.Shutdown(ctx)
	metricsServer.Shutdown(ctx)
	gs.GracefulStop()
	node.Raft.Shutdown()
}

// joinCluster contacts the leader's HTTP API and requests to be added as a voter.
// leaderHTTPAddr is the host:port of the leader's REST server.
func joinCluster(leaderHTTPAddr, nodeID, raftAddr string, logger zerolog.Logger) error {
	body, _ := json.Marshal(map[string]string{"id": nodeID, "addr": raftAddr})

	// Retry for up to 30s — the leader may still be starting
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Post(
			"http://"+leaderHTTPAddr+"/cluster/join",
			"application/json",
			bytes.NewReader(body),
		)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		time.Sleep(1 * time.Second)
	}
	return fmt.Errorf("could not join %s within 30s", leaderHTTPAddr)
}
