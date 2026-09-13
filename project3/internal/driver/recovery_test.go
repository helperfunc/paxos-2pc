package driver

import (
	"testing"
	"time"

	"shardbank/internal/msg"
)

// everyNodeLive is the Live Nodes column of a set in which nothing starts
// disconnected.
func (s *system) everyNodeLive() map[string]bool {
	live := map[string]bool{}
	for _, n := range s.Client.AllNodes() {
		live[n] = true
	}
	return live
}

// failNodes disconnects replicas the way an F(ni) row does, and waits the
// same moment the driver waits before the next segment.
func (s *system) failNodes(t *testing.T, ids ...string) {
	t.Helper()
	for _, id := range ids {
		if _, err := s.Client.Admin(id, &msg.Message{Kind: msg.AdminFail}); err != nil {
			t.Fatalf("F(%s): %v", id, err)
		}
	}
	time.Sleep(150 * time.Millisecond)
}

// recoverNode reconnects a replica the way an R(ni) row does.
func (s *system) recoverNode(t *testing.T, id string) {
	t.Helper()
	if _, err := s.Client.Admin(id, &msg.Message{Kind: msg.AdminRecover}); err != nil {
		t.Fatalf("R(%s): %v", id, err)
	}
}

// heldLocks lists the locks every replica still holds, as the driver's settle
// step sees them.
func (s *system) heldLocks() map[string][]int {
	out := map[string][]int{}
	for _, n := range s.Client.AllNodes() {
		if l := s.Locks(n); len(l) > 0 {
			out[n] = l
		}
	}
	return out
}

// waitLocksReleased waits for every replica to drop every lock.
func (s *system) waitLocksReleased(t *testing.T, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		held := s.heldLocks()
		if len(held) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("locks still held %v after %v\n%s", held, timeout, s.out.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestLocksAreReleasedWhenAClusterRegainsItsMajority is the intra-shard case
// of testcases.csv set 2: c1 is reduced to a single replica, so the leader
// locks both records, proposes, and never reaches a quorum.  Reconnecting one
// replica must let the retransmitted ACCEPT commit the pending instance, so
// the transfer executes and both locks are released without a flush.
func TestLocksAreReleasedWhenAClusterRegainsItsMajority(t *testing.T) {
	s := start(t, 3, 3, false)
	if err := s.Driver.Flush(s.everyNodeLive()); err != nil {
		t.Fatal(err)
	}
	// The first request of the set elects n1, exactly as a test set does.
	if r := s.Client.Submit(1001, 1002, 1, false); r.Status != msg.StatusSuccess {
		t.Fatalf("warm-up transfer = %q\n%s", r.Status, s.out.String())
	}
	s.failNodes(t, "n2", "n3") // c1 is down to n1: no majority

	r := s.Client.Submit(1005, 1006, 1, false)
	if r.Replied {
		t.Fatalf("(1005,1006,1) should get no reply from a cluster without a "+
			"majority, got %q\n%s", r.Status, s.out.String())
	}
	if held := s.heldLocks(); len(held["n1"]) != 2 {
		t.Fatalf("n1 should hold the locks of the stalled transfer, holds %v\n%s",
			held, s.out.String())
	}

	s.recoverNode(t, "n3")
	s.waitLocksReleased(t, 4*time.Second)

	// The pending instance committed and executed on both replicas.
	s.wantBalance(t, 1005, 9, "n1", "n3")
	s.wantBalance(t, 1006, 11, "n1", "n3")

	// And the records are usable again in the same set.
	if r := s.Client.Submit(1005, 1007, 1, false); r.Status != msg.StatusSuccess {
		t.Errorf("(1005,1007,1) after the recovery = %q\n%s", r.Status, s.out.String())
	}
	s.wantBalance(t, 1005, 8, "n1", "n3")
	s.checkInvariants(t)
}

// TestCrossShardLocksAreReleasedWhenAClusterRegainsItsMajority is the same
// story on the two-phase commit path: the participant cluster loses its
// majority, so its leader holds the receiver's lock on a prepare entry that
// cannot commit, long after the coordinator has timed out and aborted.
// Reconnecting one replica must commit the prepare entry, let the deferred
// abort decision run, and release the lock.
func TestCrossShardLocksAreReleasedWhenAClusterRegainsItsMajority(t *testing.T) {
	s := start(t, 3, 3, false)
	if err := s.Driver.Flush(s.everyNodeLive()); err != nil {
		t.Fatal(err)
	}
	if r := s.Client.Submit(1001, 1002, 1, false); r.Status != msg.StatusSuccess {
		t.Fatalf("warm-up transfer in c1 = %q\n%s", r.Status, s.out.String())
	}
	if r := s.Client.Submit(3001, 3002, 1, false); r.Status != msg.StatusSuccess {
		t.Fatalf("warm-up transfer in c2 = %q\n%s", r.Status, s.out.String())
	}
	s.failNodes(t, "n5", "n6") // c2, the participant cluster, has no majority

	if r := s.Client.Submit(1005, 3005, 1, false); r.Status == msg.StatusSuccess {
		t.Fatalf("(1005,3005,1) must not commit: c2 cannot prepare\n%s", s.out.String())
	}
	if held := s.heldLocks(); len(held["n4"]) == 0 {
		t.Fatalf("n4 should hold the receiver's lock, locks are %v\n%s",
			held, s.out.String())
	}

	s.recoverNode(t, "n6")
	s.waitLocksReleased(t, 4*time.Second)

	// The abort was applied through the WAL, so the credit is undone.
	s.wantBalance(t, 1005, 10, "n1", "n2")
	s.wantBalance(t, 3005, 10, "n4", "n6")

	if r := s.Client.Submit(1005, 3005, 1, false); r.Status != msg.StatusSuccess {
		t.Errorf("(1005,3005,1) after the recovery = %q\n%s", r.Status, s.out.String())
	}
	s.wantBalance(t, 1005, 9, "n1", "n2")
	s.wantBalance(t, 3005, 11, "n4", "n6")
	s.checkInvariants(t)
}
