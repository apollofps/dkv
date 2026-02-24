package store

import (
	"encoding/json"
	"fmt"
	"io"

	"github.com/hashicorp/raft"
	bolt "go.etcd.io/bbolt"
)

var dataBucket = []byte("data")

// BoltFSM is a Raft FSM backed by BoltDB instead of an in-memory map.
// It implements the same interface as FSM so the rest of the code is unaffected.
type BoltFSM struct {
	db *bolt.DB
}

// NewBoltFSM opens (or creates) a BoltDB file at path and returns a BoltFSM.
func NewBoltFSM(path string) (*BoltFSM, error) {
	db, err := bolt.Open(path, 0o600, nil)
	if err != nil {
		return nil, fmt.Errorf("bolt open %s: %w", path, err)
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists(dataBucket)
		return err
	}); err != nil {
		db.Close()
		return nil, fmt.Errorf("create bucket: %w", err)
	}
	return &BoltFSM{db: db}, nil
}

// Close releases the BoltDB file handle.
func (b *BoltFSM) Close() error { return b.db.Close() }

// Apply is called by Raft on committed log entries.
func (b *BoltFSM) Apply(l *raft.Log) interface{} {
	var cmd Command
	if err := json.Unmarshal(l.Data, &cmd); err != nil {
		return &FSMResponse{Error: fmt.Sprintf("unmarshal: %v", err)}
	}

	var resp FSMResponse
	err := b.db.Update(func(tx *bolt.Tx) error {
		bkt := tx.Bucket(dataBucket)
		switch cmd.Type {
		case CmdPut:
			return bkt.Put([]byte(cmd.Key), cmd.Value)
		case CmdDelete:
			return bkt.Delete([]byte(cmd.Key))
		case CmdCAS:
			cur := bkt.Get([]byte(cmd.Key))
			if string(cur) != string(cmd.Expected) {
				resp.Error = "cas mismatch"
				return nil
			}
			return bkt.Put([]byte(cmd.Key), cmd.Value)
		default:
			return fmt.Errorf("unknown command type: %d", cmd.Type)
		}
	})
	if err != nil && resp.Error == "" {
		resp.Error = err.Error()
	}
	return &resp
}

// Snapshot returns a full point-in-time copy of the database.
func (b *BoltFSM) Snapshot() (raft.FSMSnapshot, error) {
	data := make(map[string][]byte)
	err := b.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(dataBucket).ForEach(func(k, v []byte) error {
			cp := make([]byte, len(v))
			copy(cp, v)
			data[string(k)] = cp
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	return &fsmSnapshot{data: data}, nil
}

// Restore replaces all data from a snapshot.
func (b *BoltFSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	var data map[string][]byte
	if err := json.NewDecoder(rc).Decode(&data); err != nil {
		return err
	}
	return b.db.Update(func(tx *bolt.Tx) error {
		if err := tx.DeleteBucket(dataBucket); err != nil {
			return err
		}
		bkt, err := tx.CreateBucket(dataBucket)
		if err != nil {
			return err
		}
		for k, v := range data {
			if err := bkt.Put([]byte(k), v); err != nil {
				return err
			}
		}
		return nil
	})
}

// Get reads a single key (eventual consistency — no Raft round-trip).
func (b *BoltFSM) Get(key string) ([]byte, bool) {
	var val []byte
	b.db.View(func(tx *bolt.Tx) error {
		v := tx.Bucket(dataBucket).Get([]byte(key))
		if v != nil {
			val = make([]byte, len(v))
			copy(val, v)
		}
		return nil
	})
	return val, val != nil
}

// List returns all keys whose names begin with prefix.
func (b *BoltFSM) List(prefix string) []string {
	var keys []string
	b.db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket(dataBucket).Cursor()
		p := []byte(prefix)
		for k, _ := c.Seek(p); k != nil; k, _ = c.Next() {
			if len(prefix) > 0 && len(k) < len(p) {
				break
			}
			if len(prefix) == 0 || string(k[:len(p)]) == prefix {
				keys = append(keys, string(k))
			} else {
				break
			}
		}
		return nil
	})
	return keys
}

// Len returns the number of keys.
func (b *BoltFSM) Len() int {
	var n int
	b.db.View(func(tx *bolt.Tx) error {
		n = tx.Bucket(dataBucket).Stats().KeyN
		return nil
	})
	return n
}
