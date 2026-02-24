package store

import (
	"bytes"
	"io"
	"os"
	"testing"

	"github.com/hashicorp/raft"
)

func withBoltFSM(t *testing.T, fn func(*BoltFSM)) {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "bolt_test_*.db")
	if err != nil {
		t.Fatal(err)
	}
	f.Close()

	fsm, err := NewBoltFSM(f.Name())
	if err != nil {
		t.Fatalf("NewBoltFSM: %v", err)
	}
	t.Cleanup(func() { fsm.Close() })
	fn(fsm)
}

func applyBoltCmd(t *testing.T, fsm *BoltFSM, cmd Command) *FSMResponse {
	t.Helper()
	data := mustMarshal(t, cmd)
	resp := fsm.Apply(&raft.Log{Data: data})
	r, ok := resp.(*FSMResponse)
	if !ok {
		t.Fatalf("unexpected Apply type %T", resp)
	}
	return r
}

func TestBoltFSM_PutGet(t *testing.T) {
	withBoltFSM(t, func(fsm *BoltFSM) {
		r := applyBoltCmd(t, fsm, Command{Type: CmdPut, Key: "k1", Value: []byte("v1")})
		if r.Error != "" {
			t.Fatalf("put error: %s", r.Error)
		}
		val, ok := fsm.Get("k1")
		if !ok || string(val) != "v1" {
			t.Fatalf("expected v1, got %q (ok=%v)", val, ok)
		}
	})
}

func TestBoltFSM_Delete(t *testing.T) {
	withBoltFSM(t, func(fsm *BoltFSM) {
		applyBoltCmd(t, fsm, Command{Type: CmdPut, Key: "k", Value: []byte("v")})
		r := applyBoltCmd(t, fsm, Command{Type: CmdDelete, Key: "k"})
		if r.Error != "" {
			t.Fatalf("delete error: %s", r.Error)
		}
		_, ok := fsm.Get("k")
		if ok {
			t.Fatal("expected key to be gone after delete")
		}
	})
}

func TestBoltFSM_CAS(t *testing.T) {
	withBoltFSM(t, func(fsm *BoltFSM) {
		applyBoltCmd(t, fsm, Command{Type: CmdPut, Key: "k", Value: []byte("old")})

		r := applyBoltCmd(t, fsm, Command{Type: CmdCAS, Key: "k", Expected: []byte("old"), Value: []byte("new")})
		if r.Error != "" {
			t.Fatalf("CAS failed: %s", r.Error)
		}
		val, _ := fsm.Get("k")
		if string(val) != "new" {
			t.Fatalf("expected new, got %q", val)
		}

		r = applyBoltCmd(t, fsm, Command{Type: CmdCAS, Key: "k", Expected: []byte("wrong"), Value: []byte("bad")})
		if r.Error == "" {
			t.Fatal("expected CAS mismatch")
		}
	})
}

func TestBoltFSM_List(t *testing.T) {
	withBoltFSM(t, func(fsm *BoltFSM) {
		for _, k := range []string{"foo:1", "foo:2", "bar:1"} {
			applyBoltCmd(t, fsm, Command{Type: CmdPut, Key: k, Value: []byte("v")})
		}
		keys := fsm.List("foo:")
		if len(keys) != 2 {
			t.Fatalf("expected 2 keys with prefix foo:, got %v", keys)
		}
	})
}

func TestBoltFSM_Len(t *testing.T) {
	withBoltFSM(t, func(fsm *BoltFSM) {
		for _, k := range []string{"a", "b", "c"} {
			applyBoltCmd(t, fsm, Command{Type: CmdPut, Key: k, Value: []byte("v")})
		}
		if fsm.Len() != 3 {
			t.Fatalf("expected Len=3, got %d", fsm.Len())
		}
	})
}

func TestBoltFSM_SnapshotRestore(t *testing.T) {
	withBoltFSM(t, func(fsm *BoltFSM) {
		applyBoltCmd(t, fsm, Command{Type: CmdPut, Key: "x", Value: []byte("1")})
		applyBoltCmd(t, fsm, Command{Type: CmdPut, Key: "y", Value: []byte("2")})

		snap, err := fsm.Snapshot()
		if err != nil {
			t.Fatalf("snapshot: %v", err)
		}
		var buf bytes.Buffer
		sink := &testSink{buf: &buf}
		if err := snap.Persist(sink); err != nil {
			t.Fatalf("persist: %v", err)
		}

		// restore into a second FSM
		f2, err := os.CreateTemp(t.TempDir(), "bolt_restore_*.db")
		if err != nil {
			t.Fatal(err)
		}
		f2.Close()
		fsm2, err := NewBoltFSM(f2.Name())
		if err != nil {
			t.Fatalf("NewBoltFSM: %v", err)
		}
		defer fsm2.Close()

		if err := fsm2.Restore(io.NopCloser(&buf)); err != nil {
			t.Fatalf("restore: %v", err)
		}

		for _, k := range []string{"x", "y"} {
			v1, _ := fsm.Get(k)
			v2, _ := fsm2.Get(k)
			if !bytes.Equal(v1, v2) {
				t.Fatalf("key %q: original=%q restored=%q", k, v1, v2)
			}
		}
	})
}

func TestBoltFSM_UnknownCommand(t *testing.T) {
	withBoltFSM(t, func(fsm *BoltFSM) {
		r := applyBoltCmd(t, fsm, Command{Type: 99, Key: "k"})
		if r.Error == "" {
			t.Fatal("expected error for unknown command type")
		}
	})
}
