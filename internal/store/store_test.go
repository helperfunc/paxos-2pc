package store

import (
	"testing"
)

func open(t *testing.T) *Store {
	t.Helper()
	s, err := Open(t.TempDir(), "n1")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestResetSeedsOnlyOwnedItems(t *testing.T) {
	s := open(t)
	if err := s.Reset(9, 10, func(id int) bool { return id <= 3 }); err != nil {
		t.Fatal(err)
	}
	for id := 1; id <= 3; id++ {
		if v, ok := s.Get(id); !ok || v != 10 {
			t.Errorf("item %d = %d (held %v), want 10", id, v, ok)
		}
	}
	if _, ok := s.Get(4); ok {
		t.Error("an item of another shard must not be stored")
	}
	if got := s.Total(); got != 30 {
		t.Errorf("shard total = %d, want 30", got)
	}
	if len(s.Modified()) != 0 {
		t.Errorf("a fresh reset must report no modified items, got %v", s.Modified())
	}
}

func TestApplyTracksModifiedItems(t *testing.T) {
	s := open(t)
	if err := s.Reset(5, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(map[int]int64{1: -3, 2: 3}); err != nil {
		t.Fatal(err)
	}
	if v, _ := s.Get(1); v != 7 {
		t.Errorf("item 1 = %d, want 7", v)
	}
	if v, _ := s.Get(2); v != 13 {
		t.Errorf("item 2 = %d, want 13", v)
	}
	mod := s.Modified()
	if len(mod) != 2 || mod[0] != 1 || mod[1] != 2 {
		t.Errorf("modified = %v, want [1 2]", mod)
	}
	if got := s.Total(); got != 50 {
		t.Errorf("a transfer must not change the shard total, got %d", got)
	}
	// A reset clears the modified set again.
	if err := s.Reset(5, 10, nil); err != nil {
		t.Fatal(err)
	}
	if len(s.Modified()) != 0 {
		t.Errorf("reset must clear the modified set, got %v", s.Modified())
	}
}

func TestPutAndDeleteForResharding(t *testing.T) {
	s := open(t)
	if err := s.Reset(3, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(map[int]int64{99: 42}); err != nil {
		t.Fatal(err)
	}
	if v, ok := s.Get(99); !ok || v != 42 {
		t.Errorf("imported item 99 = %d (held %v), want 42", v, ok)
	}
	if err := s.Delete([]int{1, 99}); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.Get(1); ok {
		t.Error("an exported item must be removed from the shard")
	}
	if _, ok := s.Get(99); ok {
		t.Error("delete did not remove item 99")
	}
}

func TestSnapshotIsACopy(t *testing.T) {
	s := open(t)
	if err := s.Reset(3, 10, nil); err != nil {
		t.Fatal(err)
	}
	snap := s.Snapshot()
	snap[1] = 999
	if v, _ := s.Get(1); v != 10 {
		t.Errorf("Snapshot must return a copy, item 1 = %d", v)
	}
}
