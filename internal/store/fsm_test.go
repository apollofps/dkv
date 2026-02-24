package store

import (
	"bytes"
	"encoding/json"
	"io"
	"testing"

	"github.com/hashicorp/raft"
)

func applyCmd(t *testing.T, fsm *FSM, cmd Command) *FSMResponse {
	t.Helper()
	data, err := json.Marshal(cmd)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	resp := fsm.Apply(&raft.Log{Data: data})
	r, ok := resp.(*FSMResponse)
	if !ok {
		t.Fatalf("unexpected Apply return type: %T", resp)
	}
	return r
}

func TestFSM_PutGet(t *testing.T) {
	fsm := NewFSM()

	r := applyCmd(t, fsm, Command{Type: CmdPut, Key: "k1", Value: []byte("v1")})
	if r.Error != "" {
		t.Fatalf("put error: %s", r.Error)
	}

	val, ok := fsm.Get("k1")
	if !ok || string(val) != "v1" {
		t.Fatalf("expected v1, got %q (ok=%v)", val, ok)
	}
}

func TestFSM_Delete(t *testing.T) {
	fsm := NewFSM()
	applyCmd(t, fsm, Command{Type: CmdPut, Key: "k", Value: []byte("v")})

	r := applyCmd(t, fsm, Command{Type: CmdDelete, Key: "k"})
	if r.Error != "" {
		t.Fatalf("delete error: %s", r.Error)
	}

	_, ok := fsm.Get("k")
	if ok {
		t.Fatal("expected key to be gone after delete")
	}
}

func TestFSM_CAS(t *testing.T) {
	fsm := NewFSM()
	applyCmd(t, fsm, Command{Type: CmdPut, Key: "k", Value: []byte("old")})

	// correct expected value → should succeed
	r := applyCmd(t, fsm, Command{Type: CmdCAS, Key: "k", Expected: []byte("old"), Value: []byte("new")})
	if r.Error != "" {
		t.Fatalf("CAS failed: %s", r.Error)
	}
	val, _ := fsm.Get("k")
	if string(val) != "new" {
		t.Fatalf("expected new, got %q", val)
	}

	// wrong expected value → should fail
	r = applyCmd(t, fsm, Command{Type: CmdCAS, Key: "k", Expected: []byte("wrong"), Value: []byte("bad")})
	if r.Error == "" {
		t.Fatal("expected CAS mismatch error")
	}
}

func TestFSM_SnapshotRestore(t *testing.T) {
	fsm := NewFSM()
	applyCmd(t, fsm, Command{Type: CmdPut, Key: "a", Value: []byte("1")})
	applyCmd(t, fsm, Command{Type: CmdPut, Key: "b", Value: []byte("2")})

	snap, err := fsm.Snapshot()
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}

	var buf bytes.Buffer
	sink := &testSink{buf: &buf}
	if err := snap.Persist(sink); err != nil {
		t.Fatalf("persist: %v", err)
	}

	fsm2 := NewFSM()
	if err := fsm2.Restore(io.NopCloser(&buf)); err != nil {
		t.Fatalf("restore: %v", err)
	}

	for _, k := range []string{"a", "b"} {
		v1, _ := fsm.Get(k)
		v2, _ := fsm2.Get(k)
		if !bytes.Equal(v1, v2) {
			t.Fatalf("key %q: original=%q restored=%q", k, v1, v2)
		}
	}
}

func TestFSM_List(t *testing.T) {
	fsm := NewFSM()
	for _, k := range []string{"foo:1", "foo:2", "bar:1"} {
		applyCmd(t, fsm, Command{Type: CmdPut, Key: k, Value: []byte("v")})
	}

	keys := fsm.List("foo:")
	if len(keys) != 2 {
		t.Fatalf("expected 2 keys with prefix foo:, got %v", keys)
	}
}

func mustMarshal(t *testing.T, v any) []byte {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return data
}

// testSink implements raft.SnapshotSink for tests.
type testSink struct {
	buf    *bytes.Buffer
	closed bool
}

func (s *testSink) Write(p []byte) (int, error) { return s.buf.Write(p) }
func (s *testSink) Close() error                { s.closed = true; return nil }
func (s *testSink) ID() string                  { return "test" }
func (s *testSink) Cancel() error               { return nil }
