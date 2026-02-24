package raftnode_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	raftnode "github.com/apollo/dkv/internal/raft"
	"github.com/apollo/dkv/internal/store"
	"github.com/hashicorp/raft"
)

type testNode struct {
	*raftnode.Node
	FSM *store.BoltFSM
}

// startCluster spins up n in-process Raft nodes on loopback ports starting at basePort.
func startCluster(t *testing.T, n int, basePort int) ([]testNode, func()) {
	t.Helper()
	tmpDir := t.TempDir()

	cfgs := make([]raftnode.Config, n)
	fsms := make([]*store.BoltFSM, n)
	var err error

	for i := 0; i < n; i++ {
		dir := filepath.Join(tmpDir, fmt.Sprintf("node%d", i+1))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		fsms[i], err = store.NewBoltFSM(filepath.Join(dir, "kv.db"))
		if err != nil {
			t.Fatalf("bolt fsm node %d: %v", i, err)
		}
		cfgs[i] = raftnode.Config{
			NodeID:   fmt.Sprintf("node%d", i+1),
			RaftAddr: fmt.Sprintf("127.0.0.1:%d", basePort+i),
			DataDir:  dir,
			FSM:      fsms[i],
		}
	}
	cfgs[0].Bootstrap = true

	nodes := make([]testNode, n)
	for i := range cfgs {
		n, err := raftnode.NewNode(cfgs[i])
		if err != nil {
			t.Fatalf("start node %d: %v", i, err)
		}
		nodes[i] = testNode{Node: n, FSM: fsms[i]}
	}

	if _, err := raftnode.WaitForLeader(nodes[0].Raft, 10*time.Second); err != nil {
		t.Fatalf("leader election: %v", err)
	}

	for i := 1; i < n; i++ {
		if err := raftnode.AddVoter(nodes[0].Raft, cfgs[i].NodeID, cfgs[i].RaftAddr, 5*time.Second); err != nil {
			t.Fatalf("add voter %d: %v", i, err)
		}
	}

	cleanup := func() {
		for i, nd := range nodes {
			nd.Raft.Shutdown()
			fsms[i].Close()
		}
	}
	return nodes, cleanup
}

func applyPut(t *testing.T, r *raft.Raft, key string, value []byte) {
	t.Helper()
	cmd := store.Command{Type: store.CmdPut, Key: key, Value: value}
	data, _ := json.Marshal(cmd)
	f := r.Apply(data, 5*time.Second)
	if err := f.Error(); err != nil {
		t.Fatalf("apply put(%s): %v", key, err)
	}
	if resp, ok := f.Response().(*store.FSMResponse); ok && resp.Error != "" {
		t.Fatalf("fsm error: %s", resp.Error)
	}
}

func TestCluster_LeaderElection(t *testing.T) {
	nodes, cleanup := startCluster(t, 3, 17000)
	defer cleanup()

	leader, err := raftnode.WaitForLeader(nodes[0].Raft, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if leader == "" {
		t.Fatal("expected a leader address")
	}
	t.Logf("leader elected: %s", leader)
}

func TestCluster_WriteAndRead(t *testing.T) {
	nodes, cleanup := startCluster(t, 3, 17010)
	defer cleanup()

	var leaderNode *testNode
	for i := range nodes {
		if nodes[i].Raft.State() == raft.Leader {
			leaderNode = &nodes[i]
			break
		}
	}
	if leaderNode == nil {
		time.Sleep(500 * time.Millisecond)
		for i := range nodes {
			if nodes[i].Raft.State() == raft.Leader {
				leaderNode = &nodes[i]
				break
			}
		}
	}
	if leaderNode == nil {
		t.Fatal("no leader found")
	}

	applyPut(t, leaderNode.Raft, "greeting", []byte("hello"))
	time.Sleep(200 * time.Millisecond)

	for i, nd := range nodes {
		val, ok := nd.FSM.Get("greeting")
		if !ok {
			t.Errorf("node %d: key 'greeting' not found", i+1)
			continue
		}
		if string(val) != "hello" {
			t.Errorf("node %d: expected 'hello', got %q", i+1, val)
		}
	}
}

func TestCluster_FollowerRejectWrite(t *testing.T) {
	nodes, cleanup := startCluster(t, 3, 17020)
	defer cleanup()

	var follower *testNode
	for i := range nodes {
		if nodes[i].Raft.State() != raft.Leader {
			follower = &nodes[i]
			break
		}
	}
	if follower == nil {
		t.Fatal("no follower found")
	}

	cmd := store.Command{Type: store.CmdPut, Key: "x", Value: []byte("y")}
	data, _ := json.Marshal(cmd)
	f := follower.Raft.Apply(data, 2*time.Second)
	if f.Error() == nil {
		t.Fatal("expected follower to reject Apply")
	}
	t.Logf("follower correctly rejected Apply: %v", f.Error())
}
