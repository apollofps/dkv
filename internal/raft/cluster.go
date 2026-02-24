package raftnode

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
)

// Config holds everything needed to bootstrap or join a Raft cluster.
type Config struct {
	NodeID    string    // unique node identifier
	RaftAddr  string    // TCP address for Raft peer communication, e.g. "127.0.0.1:7000"
	DataDir   string    // directory for BoltDB log/stable stores and snapshots
	Bootstrap bool      // true → bootstrap a single-node cluster (first node only)
	JoinAddr  string    // non-empty → join existing cluster via this leader address
	FSM       raft.FSM  // state machine to drive (must be pre-created by caller)
}

// Node wraps a raft.Raft instance.
type Node struct {
	Raft *raft.Raft
}

// NewNode creates and starts a Raft node. The FSM field in cfg must be set by
// the caller so that the same FSM pointer can be used both for Raft and for
// direct reads. If cfg.FSM is nil, NewNode returns an error.
func NewNode(cfg Config) (*Node, error) {
	if cfg.FSM == nil {
		return nil, fmt.Errorf("cfg.FSM must not be nil")
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir %s: %w", cfg.DataDir, err)
	}

	// --- Raft configuration ---
	rc := raft.DefaultConfig()
	rc.LocalID = raft.ServerID(cfg.NodeID)
	rc.HeartbeatTimeout = 1 * time.Second
	rc.ElectionTimeout = 1 * time.Second
	rc.CommitTimeout = 50 * time.Millisecond

	// --- Log store (BoltDB) ---
	logStore, err := raftboltdb.NewBoltStore(filepath.Join(cfg.DataDir, "raft-log.db"))
	if err != nil {
		return nil, fmt.Errorf("raft log store: %w", err)
	}

	// --- Stable store (same BoltDB file) ---
	stableStore := logStore

	// --- Snapshot store ---
	snapDir := filepath.Join(cfg.DataDir, "snapshots")
	snapStore, err := raft.NewFileSnapshotStore(snapDir, 2, os.Stderr)
	if err != nil {
		return nil, fmt.Errorf("snapshot store: %w", err)
	}

	// --- TCP transport ---
	addr, err := net.ResolveTCPAddr("tcp", cfg.RaftAddr)
	if err != nil {
		return nil, fmt.Errorf("resolve raft addr: %w", err)
	}
	transport, err := raft.NewTCPTransport(cfg.RaftAddr, addr, 3, 10*time.Second, os.Stderr)
	if err != nil {
		return nil, fmt.Errorf("tcp transport: %w", err)
	}

	// --- Create Raft instance with caller-provided FSM ---
	r, err := raft.NewRaft(rc, cfg.FSM, logStore, stableStore, snapStore, transport)
	if err != nil {
		return nil, fmt.Errorf("new raft: %w", err)
	}

	// --- Bootstrap or wait to be joined ---
	if cfg.Bootstrap {
		servers := raft.Configuration{
			Servers: []raft.Server{
				{ID: rc.LocalID, Address: transport.LocalAddr()},
			},
		}
		r.BootstrapCluster(servers)
	}

	return &Node{Raft: r}, nil
}

// WaitForLeader blocks until the node observes a leader or the timeout expires.
func WaitForLeader(r *raft.Raft, timeout time.Duration) (string, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if leader := string(r.Leader()); leader != "" {
			return leader, nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return "", fmt.Errorf("no leader elected within %s", timeout)
}

// AddVoter adds a new peer to the cluster. Must be called on the leader.
func AddVoter(r *raft.Raft, id, addr string, timeout time.Duration) error {
	f := r.AddVoter(raft.ServerID(id), raft.ServerAddress(addr), 0, timeout)
	return f.Error()
}

// RemoveServer removes a peer from the cluster. Must be called on the leader.
func RemoveServer(r *raft.Raft, id string, timeout time.Duration) error {
	f := r.RemoveServer(raft.ServerID(id), 0, timeout)
	return f.Error()
}
