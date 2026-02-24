package store

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"time"

	"github.com/hashicorp/raft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	kvpb "github.com/apollo/dkv/proto/kvpb"
)

// KVStore is the public API wrapping Raft consensus + the FSM.
// Write operations go through Raft; reads can be local (eventual) or
// leader-only (strong).
type KVStore struct {
	raft     *raft.Raft
	fsm      *BoltFSM
	nodeID   string
	grpcPort string // port this cluster uses for gRPC (e.g. "9090")
	apply    func(cmd Command, timeout time.Duration) error
}

// NewKVStore creates a KVStore. fsm must already be attached to r as its FSM.
// grpcPort is the port all nodes in the cluster use for gRPC (e.g. "9090").
func NewKVStore(r *raft.Raft, fsm *BoltFSM, nodeID, grpcPort string) *KVStore {
	ks := &KVStore{raft: r, fsm: fsm, nodeID: nodeID, grpcPort: grpcPort}
	ks.apply = ks.applyCommand
	return ks
}

// ------- Write operations (must reach leader) -------

func (s *KVStore) Put(ctx context.Context, key string, value []byte) error {
	return s.applyOrForward(ctx, Command{Type: CmdPut, Key: key, Value: value})
}

func (s *KVStore) Delete(ctx context.Context, key string) error {
	return s.applyOrForward(ctx, Command{Type: CmdDelete, Key: key})
}

func (s *KVStore) CAS(ctx context.Context, key string, expected, newVal []byte) error {
	return s.applyOrForward(ctx, Command{
		Type:     CmdCAS,
		Key:      key,
		Expected: expected,
		Value:    newVal,
	})
}

// ------- Read operations -------

// GetEventual reads from the local FSM (may be slightly stale on followers).
func (s *KVStore) GetEventual(key string) ([]byte, bool) {
	return s.fsm.Get(key)
}

// GetStrong reads from the leader by performing a barrier round-trip.
// If this node is the leader it reads locally; otherwise it forwards to the leader.
func (s *KVStore) GetStrong(ctx context.Context, key string) ([]byte, bool, error) {
	if s.raft.State() == raft.Leader {
		// Barrier ensures our local FSM is up-to-date before reading.
		if err := s.raft.Barrier(3 * time.Second).Error(); err != nil {
			return nil, false, fmt.Errorf("barrier: %w", err)
		}
		v, ok := s.fsm.Get(key)
		return v, ok, nil
	}
	// Forward to leader via gRPC.
	grpcAddr, err := s.leaderGRPCAddr()
	if err != nil {
		return nil, false, err
	}
	conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, false, err
	}
	defer conn.Close()
	resp, err := kvpb.NewKVServiceClient(conn).Get(ctx, &kvpb.GetRequest{Key: key, Strong: true})
	if err != nil {
		return nil, false, err
	}
	return resp.Value, resp.Found, nil
}

func (s *KVStore) List(prefix string) []string {
	return s.fsm.List(prefix)
}

func (s *KVStore) Len() int { return s.fsm.Len() }

// AddVoter adds a new peer to the Raft cluster. Must be called on the leader.
func (s *KVStore) AddVoter(id, addr string) error {
	if s.raft.State() != raft.Leader {
		return fmt.Errorf("not the leader")
	}
	f := s.raft.AddVoter(raft.ServerID(id), raft.ServerAddress(addr), 0, 5*time.Second)
	return f.Error()
}

// ------- Raft state accessors -------

func (s *KVStore) NodeID() string            { return s.nodeID }
func (s *KVStore) RaftState() raft.RaftState { return s.raft.State() }
func (s *KVStore) RaftTerm() uint64          { return s.raft.CurrentTerm() }
func (s *KVStore) CommitIndex() uint64       { return s.raft.AppliedIndex() }
func (s *KVStore) LeaderAddr() string        { return string(s.raft.Leader()) }
func (s *KVStore) PeersCount() int {
	cfg := s.raft.GetConfiguration()
	if cfg.Error() != nil {
		return 0
	}
	return len(cfg.Configuration().Servers)
}

// ------- Internal helpers -------

// applyOrForward applies the command locally if leader, otherwise forwards to leader.
func (s *KVStore) applyOrForward(ctx context.Context, cmd Command) error {
	if s.raft.State() == raft.Leader {
		return s.applyCommand(cmd, 5*time.Second)
	}
	return s.forwardToLeader(ctx, cmd)
}

func (s *KVStore) applyCommand(cmd Command, timeout time.Duration) error {
	data, err := json.Marshal(cmd)
	if err != nil {
		return err
	}
	f := s.raft.Apply(data, timeout)
	if err := f.Error(); err != nil {
		return err
	}
	if resp, ok := f.Response().(*FSMResponse); ok && resp.Error != "" {
		return fmt.Errorf("%s", resp.Error)
	}
	return nil
}

// forwardToLeader proxies a write to the cluster leader via gRPC.
func (s *KVStore) forwardToLeader(ctx context.Context, cmd Command) error {
	grpcAddr, err := s.leaderGRPCAddr()
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	c := kvpb.NewKVServiceClient(conn)

	switch cmd.Type {
	case CmdPut:
		resp, err := c.Put(ctx, &kvpb.PutRequest{Key: cmd.Key, Value: cmd.Value})
		if err != nil {
			return err
		}
		if !resp.Ok {
			return fmt.Errorf("%s", resp.Error)
		}
	case CmdDelete:
		resp, err := c.Delete(ctx, &kvpb.DeleteRequest{Key: cmd.Key})
		if err != nil {
			return err
		}
		if !resp.Ok {
			return fmt.Errorf("%s", resp.Error)
		}
	case CmdCAS:
		resp, err := c.CompareAndSwap(ctx, &kvpb.CASRequest{
			Key: cmd.Key, Expected: cmd.Expected, Value: cmd.Value,
		})
		if err != nil {
			return err
		}
		if !resp.Ok {
			return fmt.Errorf("%s", resp.Error)
		}
	default:
		return fmt.Errorf("unknown command type %d", cmd.Type)
	}
	return nil
}

// leaderGRPCAddr returns the gRPC address of the current leader by replacing
// the Raft port with s.grpcPort. All nodes in the cluster must use the same
// gRPC port for this to work.
func (s *KVStore) leaderGRPCAddr() (string, error) {
	raftAddr := string(s.raft.Leader())
	if raftAddr == "" {
		return "", fmt.Errorf("no known leader")
	}
	host, _, err := net.SplitHostPort(raftAddr)
	if err != nil {
		return "", fmt.Errorf("parse leader addr %q: %w", raftAddr, err)
	}
	return net.JoinHostPort(host, s.grpcPort), nil
}
