package store

import (
	"encoding/json"
	"fmt"
	"io"
	"sync"

	"github.com/hashicorp/raft"
)

// CommandType distinguishes the type of KV operation in a Raft log entry.
type CommandType uint8

const (
	CmdPut CommandType = iota
	CmdDelete
	CmdCAS
)

// Command is the payload written to the Raft log.
type Command struct {
	Type     CommandType `json:"type"`
	Key      string      `json:"key"`
	Value    []byte      `json:"value,omitempty"`
	Expected []byte      `json:"expected,omitempty"` // CAS: required current value
}

// FSMResponse is returned from Apply.
type FSMResponse struct {
	Value []byte
	Error string
}

// FSM is a Raft finite state machine backed by an in-memory map.
// Phase 2 will swap the map for BoltDB.
type FSM struct {
	mu   sync.RWMutex
	data map[string][]byte
}

// NewFSM creates an empty FSM.
func NewFSM() *FSM {
	return &FSM{data: make(map[string][]byte)}
}

// Apply is called by Raft when a log entry is committed. Must be deterministic.
func (f *FSM) Apply(l *raft.Log) interface{} {
	var cmd Command
	if err := json.Unmarshal(l.Data, &cmd); err != nil {
		return &FSMResponse{Error: fmt.Sprintf("unmarshal: %v", err)}
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	switch cmd.Type {
	case CmdPut:
		f.data[cmd.Key] = cmd.Value
		return &FSMResponse{}

	case CmdDelete:
		delete(f.data, cmd.Key)
		return &FSMResponse{}

	case CmdCAS:
		current := f.data[cmd.Key]
		if string(current) != string(cmd.Expected) {
			return &FSMResponse{Error: "cas mismatch"}
		}
		f.data[cmd.Key] = cmd.Value
		return &FSMResponse{}

	default:
		return &FSMResponse{Error: fmt.Sprintf("unknown command type: %d", cmd.Type)}
	}
}

// Snapshot returns a point-in-time snapshot of the FSM state.
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()

	copy := make(map[string][]byte, len(f.data))
	for k, v := range f.data {
		copy[k] = v
	}
	return &fsmSnapshot{data: copy}, nil
}

// Restore replaces FSM state from a snapshot.
func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()

	var data map[string][]byte
	if err := json.NewDecoder(rc).Decode(&data); err != nil {
		return err
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	f.data = data
	return nil
}

// Get reads a value directly from the FSM (local, potentially stale read).
func (f *FSM) Get(key string) ([]byte, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	v, ok := f.data[key]
	return v, ok
}

// List returns all keys with the given prefix.
func (f *FSM) List(prefix string) []string {
	f.mu.RLock()
	defer f.mu.RUnlock()

	var keys []string
	for k := range f.data {
		if len(prefix) == 0 || len(k) >= len(prefix) && k[:len(prefix)] == prefix {
			keys = append(keys, k)
		}
	}
	return keys
}

// Len returns the number of stored keys.
func (f *FSM) Len() int {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return len(f.data)
}

// fsmSnapshot implements raft.FSMSnapshot.
type fsmSnapshot struct {
	data map[string][]byte
}

func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	if err := json.NewEncoder(sink).Encode(s.data); err != nil {
		sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *fsmSnapshot) Release() {}
