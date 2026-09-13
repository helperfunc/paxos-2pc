package node

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
	"shardbank/internal/msg"
)

func newDurableTest(t *testing.T, id, dir string, resume bool) *Node {
	t.Helper()
	n, err := New(Options{ID: id, Dir: dir, Config: testConfig(), Durable: true, Resume: resume})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestDurableRollbackKeepsDatabaseAndProtocolTogether(t *testing.T) {
	n := newDurableTest(t, "n1", t.TempDir(), false)
	defer n.Close()
	rec := &auditRecorder{}
	n.SetTransport(rec)
	err := n.durableEvent(func() {
		n.isLeader = true
		n.ballot = msg.Ballot{Round: 2, Node: 1}
		n.promised = n.ballot
		n.quor = 1
		n.startIntra(txn("rolled-back", 1, 2, 3))
		n.storageFault(errors.New("injected failure after staged execution"))
	}, nil)
	if err == nil || n.storageErr == nil || len(rec.messages) != 0 {
		t.Fatalf("failed event sent messages: %v %+v", err, rec.messages)
	}
	if n.lastExec != 0 || n.maxSeq != 0 || len(n.done) != 0 || len(n.locks) != 0 || n.promised.Round != 0 || balance(t, n, 1) != 10 {
		t.Fatal("failed event did not restore pre-event state")
	}
	raw, err := n.db.LoadState()
	if err != nil {
		t.Fatal(err)
	}
	s, err := decodeState(raw)
	if err != nil || s.LastExec != 0 || len(s.Done) != 0 {
		t.Fatal("failed event published a durable outcome")
	}
}

func TestDurableResumeRestoresAdminDataAndDropsAuthority(t *testing.T) {
	dir := t.TempDir()
	n := newDurableTest(t, "n1", dir, false)
	n.Handle(&msg.Message{Kind: msg.AdminImport, Items: []int{11, 12}, Values: []int64{17, 19}})
	n.Handle(&msg.Message{Kind: msg.AdminSetMapping, Config: msg.Config{Overrides: map[int]int{11: 1, 12: 1}}})
	if err := n.durableEvent(func() {
		n.readProbe = 54
		n.startElection()
		n.reads = []*pendingRead{{probeID: 54, votes: map[string]bool{"n1": true, "n2": true}}}
	}, nil); err != nil {
		t.Fatal(err)
	}
	promised := n.promised
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	n = newDurableTest(t, "n1", dir, true)
	defer n.Close()
	if n.promised != promised || n.readProbe != 54 || n.isLeader || n.candidate || len(n.votes) != 0 || len(n.promises) != 0 || len(n.reads) != 0 {
		t.Fatal("restart forgot ballot/probe or reused authority")
	}
	if n.cfg.ClusterOf(11) != 1 || balance(t, n, 11) != 17 || balance(t, n, 12) != 19 || len(n.db.Modified()) != 2 {
		t.Fatal("resume lost imported/mapping/modified state")
	}
	n.Handle(&msg.Message{Kind: msg.AdminFlush, Config: msg.Config{Clusters: 3, PerCluster: 3, Items: 30, Start: 10, Epoch: 7}})
	if n.epoch != 7 || n.cfg.Overrides != nil || len(n.db.Modified()) != 0 {
		t.Fatal("durable FLUSH did not reset all state")
	}
}

func TestDurableResumeRejectsInvalidFilesWithoutReset(t *testing.T) {
	for _, failure := range []string{"missing", "empty", "no_snapshot", "corrupt", "balance_mismatch", "wrong_identity", "wrong_config", "wrong_version", "incomplete_prefix"} {
		t.Run(failure, func(t *testing.T) {
			dir := t.TempDir()
			id := "n1"
			path := filepath.Join(dir, "n1.db")
			if failure != "missing" && failure != "empty" {
				n, err := New(Options{ID: id, Dir: dir, Config: testConfig(), Durable: failure != "no_snapshot"})
				if err != nil {
					t.Fatal(err)
				}
				if failure == "wrong_version" || failure == "incomplete_prefix" {
					raw, e := n.encodeState()
					if e != nil {
						t.Fatal(e)
					}
					s, e := decodeState(raw)
					if e != nil {
						t.Fatal(e)
					}
					if failure == "wrong_version" {
						s.Version++
					} else {
						s.LastExec, s.MaxSeq = 1, 1
					}
					raw, e = json.Marshal(s)
					if e != nil {
						t.Fatal(e)
					}
					if e = n.db.BeginEvent(); e != nil {
						t.Fatal(e)
					}
					if e = n.db.CommitEvent(raw); e != nil {
						t.Fatal(e)
					}
				}
				if err = n.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if failure == "empty" {
				if err := os.WriteFile(path, nil, 0600); err != nil {
					t.Fatal(err)
				}
			}
			if failure == "corrupt" || failure == "balance_mismatch" {
				db, err := bolt.Open(path, 0600, nil)
				if err != nil {
					t.Fatal(err)
				}
				err = db.Update(func(tx *bolt.Tx) error {
					if failure == "balance_mismatch" {
						var key, value [8]byte
						binary.BigEndian.PutUint64(key[:], 1)
						binary.BigEndian.PutUint64(value[:], 987)
						return tx.Bucket([]byte("balances")).Put(key[:], value[:])
					}
					return tx.Bucket([]byte("durable-node-v1")).Put([]byte("snapshot"), []byte("broken"))
				})
				db.Close()
				if err != nil {
					t.Fatal(err)
				}
			}
			if failure == "wrong_identity" {
				data, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				id = "n2"
				path = filepath.Join(dir, "n2.db")
				if err = os.WriteFile(path, data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			before, _ := os.ReadFile(path)
			cfg := testConfig()
			if failure == "wrong_config" {
				cfg.Items = 90
			}
			n, err := New(Options{ID: id, Dir: dir, Config: cfg, Resume: true})
			if err == nil {
				n.Close()
				t.Fatal("bad durable database was accepted")
			}
			after, _ := os.ReadFile(path)
			if !bytes.Equal(before, after) {
				t.Fatal("failed resume modified the database")
			}
		})
	}
}

func TestDurableRestartRearmsTimers(t *testing.T) {
	dir := t.TempDir()
	n := newDurableTest(t, "n4", dir, false)
	x := txn("prepared", 1, 11, 3)
	e := msg.Entry{Seq: 1, Phase: msg.Prep, Txn: x, Committed: true, Ballot: msg.Ballot{Round: 2, Node: 4}}
	n.Handle(&msg.Message{Kind: msg.Commit, From: "n4", Ballot: e.Ballot, Entries: []msg.Entry{e}})
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	n = newDurableTest(t, "n4", dir, true)
	defer n.Close()
	if !n.prep[x.ID] || len(n.wal[x.ID]) != 1 || n.locks[11] != x.ID || n.parts[x.ID].nextAsk.Before(time.Now()) {
		t.Fatal("restart lost/reused participant state or timer")
	}
	if since := n.caUndec[1]; time.Since(since) > time.Second {
		t.Fatal("restart reused old recovery timer")
	}
}
