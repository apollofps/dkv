package store_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	raftnode "github.com/apollo/dkv/internal/raft"
	"github.com/apollo/dkv/internal/store"
	"github.com/hashicorp/raft"
)

// startKVCluster spins up n in-process nodes and returns KVStore for each.
func startKVCluster(t *testing.T, n int, basePort int) ([]*store.KVStore, func()) {
	t.Helper()
	tmpDir := t.TempDir()

	type nodeEntry struct {
		node *raftnode.Node
		fsm  *store.BoltFSM
		kv   *store.KVStore
	}
	entries := make([]nodeEntry, n)

	for i := 0; i < n; i++ {
		dir := filepath.Join(tmpDir, fmt.Sprintf("n%d", i))
		os.MkdirAll(dir, 0o755)

		fsm, err := store.NewBoltFSM(filepath.Join(dir, "kv.db"))
		if err != nil {
			t.Fatalf("fsm %d: %v", i, err)
		}
		entries[i].fsm = fsm

		cfg := raftnode.Config{
			NodeID:    fmt.Sprintf("node%d", i+1),
			RaftAddr:  fmt.Sprintf("127.0.0.1:%d", basePort+i),
			DataDir:   dir,
			FSM:       fsm,
			Bootstrap: i == 0,
		}
		nd, err := raftnode.NewNode(cfg)
		if err != nil {
			t.Fatalf("raft %d: %v", i, err)
		}
		entries[i].node = nd
		entries[i].kv = store.NewKVStore(nd.Raft, fsm, cfg.NodeID, "9090")
	}

	// Wait for leader, then add followers
	if _, err := raftnode.WaitForLeader(entries[0].node.Raft, 10*time.Second); err != nil {
		t.Fatal(err)
	}
	for i := 1; i < n; i++ {
		id := fmt.Sprintf("node%d", i+1)
		addr := fmt.Sprintf("127.0.0.1:%d", basePort+i)
		if err := raftnode.AddVoter(entries[0].node.Raft, id, addr, 5*time.Second); err != nil {
			t.Fatalf("add voter %d: %v", i, err)
		}
	}
	// Give followers a moment to catch up
	time.Sleep(300 * time.Millisecond)

	kvs := make([]*store.KVStore, n)
	for i := range entries {
		kvs[i] = entries[i].kv
	}
	cleanup := func() {
		for i := range entries {
			entries[i].node.Raft.Shutdown()
			entries[i].fsm.Close()
		}
	}
	return kvs, cleanup
}

func leaderKV(t *testing.T, kvs []*store.KVStore) *store.KVStore {
	t.Helper()
	for _, kv := range kvs {
		if kv.RaftState() == raft.Leader {
			return kv
		}
	}
	// try again after a short wait
	time.Sleep(500 * time.Millisecond)
	for _, kv := range kvs {
		if kv.RaftState() == raft.Leader {
			return kv
		}
	}
	t.Fatal("no leader found")
	return nil
}

func TestKVStore_PutGetDelete(t *testing.T) {
	kvs, cleanup := startKVCluster(t, 3, 18000)
	defer cleanup()

	ctx := context.Background()
	leader := leaderKV(t, kvs)

	if err := leader.Put(ctx, "hello", []byte("world")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	time.Sleep(150 * time.Millisecond)

	// Eventual read from any node
	for i, kv := range kvs {
		val, ok := kv.GetEventual("hello")
		if !ok || string(val) != "world" {
			t.Errorf("node %d GetEventual: ok=%v val=%q", i, ok, val)
		}
	}

	// Strong read from leader
	val, ok, err := leader.GetStrong(ctx, "hello")
	if err != nil || !ok || string(val) != "world" {
		t.Errorf("GetStrong: err=%v ok=%v val=%q", err, ok, val)
	}

	// Delete
	if err := leader.Delete(ctx, "hello"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	time.Sleep(150 * time.Millisecond)
	_, ok = leader.GetEventual("hello")
	if ok {
		t.Error("expected key to be absent after Delete")
	}
}

func TestKVStore_CAS(t *testing.T) {
	kvs, cleanup := startKVCluster(t, 3, 18010)
	defer cleanup()

	ctx := context.Background()
	leader := leaderKV(t, kvs)

	leader.Put(ctx, "k", []byte("v1"))
	time.Sleep(150 * time.Millisecond)

	// Correct expected
	if err := leader.CAS(ctx, "k", []byte("v1"), []byte("v2")); err != nil {
		t.Fatalf("CAS success: %v", err)
	}
	// Wrong expected
	if err := leader.CAS(ctx, "k", []byte("v1"), []byte("v3")); err == nil {
		t.Fatal("expected CAS mismatch error")
	}
}

func TestKVStore_List(t *testing.T) {
	kvs, cleanup := startKVCluster(t, 1, 18020)
	defer cleanup()

	ctx := context.Background()
	leader := leaderKV(t, kvs)

	for _, k := range []string{"foo:a", "foo:b", "bar:x"} {
		leader.Put(ctx, k, []byte("v"))
	}
	time.Sleep(150 * time.Millisecond)

	keys := leader.List("foo:")
	if len(keys) != 2 {
		t.Errorf("expected 2 keys, got %v", keys)
	}
}

func TestKVStore_Metadata(t *testing.T) {
	kvs, cleanup := startKVCluster(t, 1, 18030)
	defer cleanup()

	kv := kvs[0]
	_ = kv.NodeID()
	_ = kv.RaftState()
	_ = kv.RaftTerm()
	_ = kv.CommitIndex()
	_ = kv.LeaderAddr()
	_ = kv.PeersCount()
	_ = kv.Len()
}
