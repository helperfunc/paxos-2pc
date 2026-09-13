package store

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"

	bolt "go.etcd.io/bbolt"
)

var stateBucket = []byte("durable-node-v1")
var stateKey = []byte("snapshot")

type checkpoint struct {
	State        []byte
	Modified     []int
	BalancesHash string
	Checksum     string
}

// update/view run under Store.mu, joining the outer node event when present.
func (s *Store) update(fn func(*bolt.Tx) error) error {
	if s.event == nil {
		if s.durable {
			return fmt.Errorf("durable write requires a node event transaction")
		}
		return s.db.Update(fn)
	}
	if s.eventErr != nil {
		return s.eventErr
	}
	err := fn(s.event)
	if err != nil {
		s.eventErr = err
	} else {
		s.eventDirty = true
	}
	return err
}

func (s *Store) view(fn func(*bolt.Tx) error) error {
	if s.event != nil {
		return fn(s.event)
	}
	return s.db.View(fn)
}

// BeginEvent stages balances and modified IDs until CommitEvent. Node.mu
// serializes all production access to this store throughout an event.
func (s *Store) BeginEvent() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.durable || s.event != nil {
		return fmt.Errorf("invalid durable event boundary")
	}
	tx, err := s.db.Begin(true)
	if err != nil {
		return err
	}
	s.event, s.eventErr, s.eventDirty = tx, nil, false
	s.beforeCache, s.beforeModified = s.cache, s.modified
	s.cache = make(map[int]int64, len(s.beforeCache))
	s.modified = make(map[int]bool, len(s.beforeModified))
	for k, v := range s.beforeCache {
		s.cache[k] = v
	}
	for k, v := range s.beforeModified {
		s.modified[k] = v
	}
	return nil
}

func (s *Store) EventChanged() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.eventDirty || s.eventErr != nil
}

// ResumeValidated enables normal durable freelist commits without making a
// write during startup validation itself.
func (s *Store) ResumeValidated() { s.mu.Lock(); defer s.mu.Unlock(); s.db.NoFreelistSync = false }

func (s *Store) rollback() {
	if s.event == nil {
		return
	}
	_ = s.event.Rollback()
	s.cache, s.modified = s.beforeCache, s.beforeModified
	s.event, s.eventErr, s.beforeCache, s.beforeModified = nil, nil, nil, nil
}

func (s *Store) RollbackEvent() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rollback()
}

func recordChecksum(c checkpoint) string {
	h := sha256.New()
	h.Write(c.State)
	var key [8]byte
	for _, id := range c.Modified {
		binary.BigEndian.PutUint64(key[:], uint64(id))
		h.Write(key[:])
	}
	h.Write([]byte(c.BalancesHash))
	return hex.EncodeToString(h.Sum(nil))
}

func readBalances(tx *bolt.Tx) (map[int]int64, string, error) {
	b := tx.Bucket(bucket)
	if b == nil {
		return nil, "", fmt.Errorf("durable balances bucket is missing")
	}
	out := map[int]int64{}
	h := sha256.New()
	err := b.ForEach(func(k, v []byte) error {
		if len(k) != 8 || len(v) != 8 {
			return fmt.Errorf("invalid durable balance record")
		}
		h.Write(k)
		h.Write(v)
		out[int(binary.BigEndian.Uint64(k))] = int64(binary.BigEndian.Uint64(v))
		return nil
	})
	return out, hex.EncodeToString(h.Sum(nil)), err
}

// CommitEvent atomically syncs the node snapshot, balances and modified IDs.
// bbolt's synced meta-page commit is the publication point for every message.
func (s *Store) CommitEvent(state []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.event == nil {
		return fmt.Errorf("no durable event to commit")
	}
	err := s.eventErr
	if s.event.DB() == nil {
		err = bolt.ErrTxClosed
	}
	if err == nil {
		var digest string
		_, digest, err = readBalances(s.event)
		if err == nil {
			c := checkpoint{State: state, BalancesHash: digest}
			for id := range s.modified {
				c.Modified = append(c.Modified, id)
			}
			sort.Ints(c.Modified)
			c.Checksum = recordChecksum(c)
			var encoded []byte
			encoded, err = json.Marshal(c)
			if err == nil {
				var b *bolt.Bucket
				b, err = s.event.CreateBucketIfNotExists(stateBucket)
				if err == nil {
					err = b.Put(stateKey, encoded)
				}
			}
		}
	}
	if err == nil {
		err = s.event.Commit()
	}
	if err != nil {
		s.rollback()
		return err
	}
	s.event, s.beforeCache, s.beforeModified = nil, nil, nil
	return nil
}

// LoadState validates the checkpoint and loads the committed DB image. It
// performs no writes and rejects missing snapshots, corruption and bad IDs.
// The node layer validates the encoded node identity/configuration/version.
func (s *Store) LoadState() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var state []byte
	var balances map[int]int64
	modified := map[int]bool{}
	err := s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(stateBucket)
		if b == nil || b.Get(stateKey) == nil {
			return fmt.Errorf("durable snapshot is missing")
		}
		var c checkpoint
		if err := json.Unmarshal(b.Get(stateKey), &c); err != nil {
			return fmt.Errorf("corrupt durable snapshot: %w", err)
		}
		if len(c.State) == 0 || c.Checksum != recordChecksum(c) {
			return fmt.Errorf("durable snapshot checksum mismatch")
		}
		var digest string
		var err error
		balances, digest, err = readBalances(tx)
		if err != nil {
			return err
		}
		if digest != c.BalancesHash {
			return fmt.Errorf("durable balances/snapshot checksum mismatch")
		}
		for _, id := range c.Modified {
			if _, ok := balances[id]; !ok || modified[id] {
				return fmt.Errorf("invalid durable modified item %d", id)
			}
			modified[id] = true
		}
		state = append([]byte(nil), c.State...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	s.cache, s.modified = balances, modified
	return state, nil
}
