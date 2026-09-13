package store

import (
	"encoding/binary"
	"reflect"
	"testing"

	bolt "go.etcd.io/bbolt"
)

func TestStorageFailureDoesNotPublishWrites(t *testing.T) {
	ops := map[string]func(*Store) error{
		"apply":  func(s *Store) error { return s.Apply(map[int]int64{1: -3, 2: 3}) },
		"put":    func(s *Store) error { return s.Put(map[int]int64{1: 99, 4: 12}) },
		"delete": func(s *Store) error { return s.Delete([]int{1, 2}) },
		"reset":  func(s *Store) error { return s.Reset(5, 20, nil) },
	}
	for name, op := range ops {
		t.Run(name, func(t *testing.T) {
			s := open(t)
			if err := s.Reset(3, 10, nil); err != nil {
				t.Fatal(err)
			}
			if err := s.Apply(map[int]int64{1: -1}); err != nil {
				t.Fatal(err)
			}
			before, modified := s.Snapshot(), s.Modified()
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			if err := op(s); err == nil {
				t.Fatal("write succeeded against a closed database")
			}
			if !reflect.DeepEqual(s.Snapshot(), before) || !reflect.DeepEqual(s.Modified(), modified) {
				t.Fatalf("failed %s published cache/modified changes: %v %v", name, s.Snapshot(), s.Modified())
			}
			// Reopen the same bbolt file without Store.Open's intentional test-set
			// truncation and verify the failed operation did not affect storage.
			db, err := bolt.Open(s.path, 0o600, nil)
			if err != nil {
				t.Fatal(err)
			}
			s.db = db
			snapshot, err := s.SnapshotDB()
			if err != nil || !reflect.DeepEqual(snapshot, before) {
				t.Fatalf("database = %v, error %v", snapshot, err)
			}
		})
	}
}

func TestStorageDiagnosticsReadDatabaseInsteadOfCache(t *testing.T) {
	s := open(t)
	if err := s.Reset(3, 10, nil); err != nil {
		t.Fatal(err)
	}
	s.cache[1] = 999
	s.cache[7] = 77
	delete(s.cache, 2)
	if got, found, err := s.Read(1); err != nil || !found || got != 10 {
		t.Fatalf("database read = %d, %v, %v", got, found, err)
	}
	if got, found, err := s.Read(2); err != nil || !found || got != 10 {
		t.Fatalf("cache miss hid database item: %d, %v, %v", got, found, err)
	}
	if _, found, err := s.Read(7); err != nil || found {
		t.Fatalf("phantom cache item leaked into database read: %v, %v", found, err)
	}
	want := map[int]int64{1: 10, 2: 10, 3: 10}
	if got, err := s.SnapshotDB(); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("database snapshot = %v, %v", got, err)
	}
	if err := s.Apply(map[int]int64{1: -2}); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Get(1); got != 8 {
		t.Fatalf("Apply derived new value from cache: %d", got)
	}
}

func TestStorageBatchesPersistDistinctBalances(t *testing.T) {
	s := open(t)
	if err := s.Reset(3, 10, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(map[int]int64{1: -3, 2: 3}); err != nil {
		t.Fatal(err)
	}
	want := map[int]int64{1: 7, 2: 13, 3: 10}
	if got, err := s.SnapshotDB(); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("transfer persisted shared/reused value buffers: %v, %v", got, err)
	}
	want = map[int]int64{1: 40, 2: 50, 3: 60, 4: 70}
	if err := s.Put(want); err != nil {
		t.Fatal(err)
	}
	if got, err := s.SnapshotDB(); err != nil || !reflect.DeepEqual(got, want) || !reflect.DeepEqual(got, s.Snapshot()) {
		t.Fatalf("import persisted shared/reused value buffers: DB=%v cache=%v, %v", got, s.Snapshot(), err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(s.path, 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	s.db = db
	if got, err := s.SnapshotDB(); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("stored batch differs after reopening bbolt: %v, %v", got, err)
	}
}

func TestStorageMissingBucketIsAnError(t *testing.T) {
	s := open(t)
	if err := s.Reset(3, 10, nil); err != nil {
		t.Fatal(err)
	}
	before := s.Snapshot()
	if err := s.db.Update(func(tx *bolt.Tx) error { return tx.DeleteBucket(bucket) }); err != nil {
		t.Fatal(err)
	}
	for _, err := range []error{s.Apply(map[int]int64{1: 2}), s.Put(map[int]int64{1: 3}), s.Delete([]int{1})} {
		if err == nil {
			t.Fatal("missing bucket was treated as successful write")
		}
	}
	if !reflect.DeepEqual(s.Snapshot(), before) || len(s.Modified()) != 0 {
		t.Fatal("failed writes changed cached state")
	}
	if _, _, err := s.Read(1); err == nil {
		t.Fatal("missing bucket was treated as absent item")
	}
	if _, err := s.SnapshotDB(); err == nil {
		t.Fatal("missing bucket was treated as empty database")
	}
}

func TestStorageTransactionRollbackDoesNotPublishPartialBatch(t *testing.T) {
	s := open(t)
	if err := s.Reset(3, 10, nil); err != nil {
		t.Fatal(err)
	}
	// A nested bucket at a balance key makes bbolt.Put reject that record.
	// The entire transaction must roll back, including any earlier batch items.
	var key [8]byte
	binary.BigEndian.PutUint64(key[:], 2)
	if err := s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucket)
		if err := b.Delete(key[:]); err != nil {
			return err
		}
		_, err := b.CreateBucket(key[:])
		return err
	}); err != nil {
		t.Fatal(err)
	}
	before := s.Snapshot()
	if err := s.Put(map[int]int64{1: 50, 2: 60, 3: 70}); err == nil {
		t.Fatal("invalid batch succeeded")
	}
	if !reflect.DeepEqual(s.Snapshot(), before) || len(s.Modified()) != 0 {
		t.Fatal("rolled-back batch changed cache")
	}
	for _, id := range []int{1, 3} {
		if got, _, err := s.Read(id); err != nil || got != 10 {
			t.Fatalf("partial batch escaped rollback: item %d = %d, %v", id, got, err)
		}
	}
	if got, err := s.SnapshotDB(); err == nil || got != nil {
		t.Fatalf("invalid snapshot leaked partial data: %v, %v", got, err)
	}
}
