// Package store is a thin wrapper around bbolt, the embedded key/value DBMS
// each node uses for its shard.  One file per node lives under the node's data
// directory and is recreated from scratch on every FLUSH.
package store

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	bolt "go.etcd.io/bbolt"
)

var bucket = []byte("balances")

// Store holds one node's shard. The assignment default uses NoSync and fresh
// startup; F/R disconnects a running node and retains its memory. Opt-in durable
// mode syncs a whole node event, including protocol/undo state, before replies.
type Store struct {
	mu             sync.RWMutex
	db             *bolt.DB
	path           string
	cache          map[int]int64 // image of successfully committed database writes
	modified       map[int]bool  // items written since the last flush
	durable        bool
	event          *bolt.Tx
	eventErr       error
	eventDirty     bool
	beforeCache    map[int]int64
	beforeModified map[int]bool
}

// Open creates (or truncates) the database file for node id in dir and seeds
// the given item range with the starting balance.
func Open(dir, id string) (*Store, error) {
	return OpenMode(dir, id, false, false)
}

// OpenMode preserves the assignment's fresh default. Resume requires an
// existing durable database and never creates, truncates or seeds one.
func OpenMode(dir, id string, durable, resume bool) (*Store, error) {
	durable = durable || resume
	path := filepath.Join(dir, id+".db")
	if resume {
		info, err := os.Stat(path)
		if err != nil {
			return nil, fmt.Errorf("resume database: %w", err)
		}
		if info.Size() == 0 {
			return nil, fmt.Errorf("resume database is empty")
		}
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if !resume {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return nil, err
		}
	}
	// During resume validation bbolt must not auto-write a legacy freelist.
	// Synced freelists are enabled only after the node snapshot is accepted.
	db, err := bolt.Open(path, 0o600, &bolt.Options{NoSync: !durable, NoFreelistSync: !durable || resume, Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	s := &Store{db: db, path: path, durable: durable, cache: make(map[int]int64), modified: make(map[int]bool)}
	if resume {
		return s, nil
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists(bucket)
		return err
	}); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

// Reset wipes the database and re-seeds items 1..n with start units each.
// It is the FLUSH operation required between test sets.
func (s *Store) Reset(items int, start int64, owned func(int) bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := make(map[int]int64, items)
	if err := s.update(func(tx *bolt.Tx) error {
		if tx.Bucket(bucket) != nil {
			if err := tx.DeleteBucket(bucket); err != nil {
				return err
			}
		}
		b, err := tx.CreateBucket(bucket)
		if err != nil {
			return err
		}
		b.FillPercent = 0.9
		var k [8]byte
		var v [8]byte
		// Every seed uses this immutable value; Put copies each reused key.
		binary.BigEndian.PutUint64(v[:], uint64(start))
		for i := 1; i <= items; i++ {
			if owned != nil && !owned(i) {
				continue
			}
			next[i] = start
			binary.BigEndian.PutUint64(k[:], uint64(i))
			if err := b.Put(k[:], v[:]); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	s.cache = next
	s.modified = make(map[int]bool)
	return nil
}

// Get returns the balance of an item and whether this node holds it.
func (s *Store) Get(id int) (int64, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.cache[id]
	return v, ok
}

// Apply atomically adds the given deltas and records the items as modified.
// A single bbolt transaction is used per call so a committed consensus entry
// costs one write batch.
func (s *Store) Apply(deltas map[int]int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := make(map[int]int64, len(deltas))
	if err := s.update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucket)
		if b == nil {
			return fmt.Errorf("store: balances bucket is missing")
		}
		for id, delta := range deltas {
			// bbolt retains Put's value slice until the transaction ends.
			// Each item therefore needs its own encoding buffer.
			var k, v [8]byte
			binary.BigEndian.PutUint64(k[:], uint64(id))
			old := b.Get(k[:])
			var balance int64
			if old != nil {
				if len(old) != 8 {
					return fmt.Errorf("store: invalid balance for item %d", id)
				}
				balance = int64(binary.BigEndian.Uint64(old))
			}
			next[id] = balance + delta
			binary.BigEndian.PutUint64(v[:], uint64(next[id]))
			if err := b.Put(k[:], v[:]); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	for id, balance := range next {
		s.cache[id] = balance
		s.modified[id] = true
	}
	return nil
}

// Put overwrites balances outright; used by the resharding import path.
func (s *Store) Put(vals map[int]int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucket)
		if b == nil {
			return fmt.Errorf("store: balances bucket is missing")
		}
		for id, val := range vals {
			var k, v [8]byte
			binary.BigEndian.PutUint64(k[:], uint64(id))
			binary.BigEndian.PutUint64(v[:], uint64(val))
			if err := b.Put(k[:], v[:]); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	for id, v := range vals {
		s.cache[id] = v
		s.modified[id] = true
	}
	return nil
}

// Delete removes items from this node's shard (resharding export path).
func (s *Store) Delete(ids []int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucket)
		if b == nil {
			return fmt.Errorf("store: balances bucket is missing")
		}
		var k [8]byte
		for _, id := range ids {
			binary.BigEndian.PutUint64(k[:], uint64(id))
			if err := b.Delete(k[:]); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	for _, id := range ids {
		delete(s.cache, id)
		delete(s.modified, id)
	}
	return nil
}

// Read queries bbolt directly, distinguishing an absent item from a DB error.
// Administrative balance reports must inspect the database, not the cache.
func (s *Store) Read(id int) (int64, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var balance int64
	var found bool
	err := s.view(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucket)
		if b == nil {
			return fmt.Errorf("store: balances bucket is missing")
		}
		var key [8]byte
		binary.BigEndian.PutUint64(key[:], uint64(id))
		value := b.Get(key[:])
		if value == nil {
			return nil
		}
		if len(value) != 8 {
			return fmt.Errorf("store: invalid balance for item %d", id)
		}
		balance, found = int64(binary.BigEndian.Uint64(value)), true
		return nil
	})
	return balance, found, err
}

// SnapshotDB reads every stored balance in one database read transaction.
func (s *Store) SnapshotDB() (map[int]int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[int]int64)
	err := s.view(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucket)
		if b == nil {
			return fmt.Errorf("store: balances bucket is missing")
		}
		return b.ForEach(func(k, v []byte) error {
			if len(k) != 8 || len(v) != 8 {
				return fmt.Errorf("store: invalid balance record")
			}
			out[int(binary.BigEndian.Uint64(k))] = int64(binary.BigEndian.Uint64(v))
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Modified lists the ids written since the last Reset, sorted.
func (s *Store) Modified() []int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]int, 0, len(s.modified))
	for id := range s.modified {
		out = append(out, id)
	}
	sort.Ints(out)
	return out
}

// Snapshot returns a copy of every balance this node holds.
func (s *Store) Snapshot() map[int]int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[int]int64, len(s.cache))
	for k, v := range s.cache {
		out[k] = v
	}
	return out
}

// Total sums every balance held by this node.
func (s *Store) Total() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var t int64
	for _, v := range s.cache {
		t += v
	}
	return t
}

// Close flushes and closes the database file.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	syncErr := s.db.Sync()
	closeErr := s.db.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}
