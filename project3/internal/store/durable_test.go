package store

import (
	"bytes"
	"testing"
)

func TestDurableStoreEventReadsAndRollback(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenMode(dir, "n1", true, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if s.db.NoSync {
		t.Fatal("durable database disabled sync")
	}
	if err = s.BeginEvent(); err != nil {
		t.Fatal(err)
	}
	if err = s.Reset(3, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err = s.CommitEvent([]byte("initial")); err != nil {
		t.Fatal(err)
	}
	if err = s.Apply(map[int]int64{1: 1}); err == nil {
		t.Fatal("durable write escaped event boundary")
	}
	if err = s.BeginEvent(); err != nil {
		t.Fatal(err)
	}
	if err = s.Apply(map[int]int64{1: -3, 2: 3}); err != nil {
		t.Fatal(err)
	}
	if v, _, e := s.Read(1); e != nil || v != 7 {
		t.Fatalf("event read saw old transaction: %d %v", v, e)
	}
	if snap, e := s.SnapshotDB(); e != nil || snap[2] != 13 {
		t.Fatalf("event snapshot saw old transaction: %v %v", snap, e)
	}
	s.RollbackEvent()
	if v, _ := s.Get(1); v != 10 || len(s.Modified()) != 0 {
		t.Fatal("rollback published staged cache/modified state")
	}
	if err = s.BeginEvent(); err != nil {
		t.Fatal(err)
	}
	if err = s.Apply(map[int]int64{1: -3, 2: 3}); err != nil {
		t.Fatal(err)
	}
	if err = s.CommitEvent([]byte("final")); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = OpenMode(dir, "n1", true, true)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := s.LoadState()
	if err != nil || !bytes.Equal(raw, []byte("final")) {
		t.Fatalf("lost durable state: %q %v", raw, err)
	}
	if v, _ := s.Get(1); v != 7 || len(s.Modified()) != 2 {
		t.Fatal("resume lost balances or modified IDs")
	}
}

func TestDurableStoreCommitFailureRestoresCache(t *testing.T) {
	s, err := OpenMode(t.TempDir(), "n1", true, false)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err = s.BeginEvent(); err != nil {
		t.Fatal(err)
	}
	if err = s.Reset(3, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err = s.CommitEvent([]byte("before")); err != nil {
		t.Fatal(err)
	}
	if err = s.BeginEvent(); err != nil {
		t.Fatal(err)
	}
	if err = s.Put(map[int]int64{1: 91, 2: 92}); err != nil {
		t.Fatal(err)
	}
	// Close the real writable transaction before the publication attempt.
	if err = s.event.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err = s.CommitEvent([]byte("after")); err == nil {
		t.Fatal("closed transaction committed")
	}
	raw, err := s.LoadState()
	if err != nil || string(raw) != "before" {
		t.Fatalf("failed commit replaced snapshot: %s %v", raw, err)
	}
	if v, _ := s.Get(1); v != 10 || len(s.Modified()) != 0 {
		t.Fatal("failed commit published staged cache")
	}
}
