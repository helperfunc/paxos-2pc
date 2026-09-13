package driver

import (
	"testing"
	"time"

	"shardbank/internal/msg"
)

// waitHeld waits until the filter has held want messages back and returns
// them.  A client reply can overtake the traffic a transaction still causes
// inside a cluster -- the participant's decision entry is committed after the
// coordinator has answered -- so a test cannot remove its filter the moment
// Submit returns and assume it caught what it was after.
func (h *holdback) waitHeld(t *testing.T, want int, timeout time.Duration) []*msg.Message {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		held := h.messages()
		if len(held) >= want {
			return held
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d message(s) were held back after %v, want %d", len(held), timeout, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitLocksReleasedOn waits for one replica to drop every lock it holds.
func (s *system) waitLocksReleasedOn(t *testing.T, node string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		held := s.Locks(node)
		if len(held) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s still holds %v after %v\n%s", node, held, timeout, s.out.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// warmUp runs one transfer per cluster so that every cluster has elected a
// leader before the interesting part of a test begins.
func (s *system) warmUp(t *testing.T, pairs ...[2]int) {
	t.Helper()
	if err := s.Driver.Flush(s.everyNodeLive()); err != nil {
		t.Fatal(err)
	}
	for _, p := range pairs {
		if r := s.Client.Submit(p[0], p[1], 1, false); r.Status != msg.StatusSuccess {
			t.Fatalf("warm-up transfer (%d,%d,1) = %q\n%s", p[0], p[1], r.Status, s.out.String())
		}
	}
}

// TestAFollowerThatMissesACommitCatchesUpWithoutAViewChange is the regression
// test for the catch-up gap.  One follower accepts an entry and then loses the
// leader's COMMIT for it.  The entry is in its log, so its highest known
// sequence number already equals the leader's commit point and the old
// "am I behind?" test -- CommitUpto beyond maxSeq -- never fired: the replica
// kept the entry accepted but undecided, never executed it, and stayed at the
// balance the set started with until a view change or an unrelated gap
// happened to repair it.
//
// The leader's heartbeat advertises the commit point, so a replica that has
// executed less than that must pull the missing COMMITs, which is what this
// asserts: within a heartbeat or two, and with no other traffic in the
// cluster, the follower executes the entry and agrees with the leader.
func TestAFollowerThatMissesACommitCatchesUpWithoutAViewChange(t *testing.T) {
	s := start(t, 3, 3, true)
	s.warmUp(t, [2]int{1001, 1002})
	s.waitBalance(t, 1002, 11, 4*time.Second, "n1", "n2", "n3")

	var h holdback
	h.install(s, func(to string, m *msg.Message) bool {
		return to == "n3" && m.Kind == msg.Commit && m.Phase == msg.Intra
	})
	if r := s.Client.Submit(1003, 1004, 1, false); r.Status != msg.StatusSuccess {
		t.Fatalf("(1003,1004,1) = %q\n%s", r.Status, s.out.String())
	}
	held := h.waitHeld(t, 1, time.Second)
	s.Net.SetFilter(nil)
	if len(held) != 1 {
		t.Fatalf("%d COMMIT(s) were held back from n3, want 1\n%s", len(held), s.out.String())
	}
	// Nothing else is submitted, so only heartbeats flow from here on.
	s.waitBalance(t, 1003, 9, time.Second, "n3")
	s.waitBalance(t, 1004, 11, time.Second, "n3")
	s.waitLocksReleasedOn(t, "n3", time.Second)
	s.checkInvariants(t)
}

// TestAParticipantFollowerThatMissesAPrepareCommitCatchesUp is the cross-shard
// half: the COMMIT of a two-phase commit's prepare entry is lost on its way to
// one replica of the participant cluster.  That replica never credits the
// receiver, and the decision entry that follows cannot execute either, because
// a second-round entry waits for its prepare entry.  It must catch up on its
// own and end the transaction with the same balance and no locks as the rest
// of its cluster.
func TestAParticipantFollowerThatMissesAPrepareCommitCatchesUp(t *testing.T) {
	s := start(t, 3, 3, true)
	s.warmUp(t, [2]int{1001, 1002}, [2]int{3001, 3002})

	var h holdback
	h.install(s, func(to string, m *msg.Message) bool {
		return to == "n6" && m.Kind == msg.Commit && m.Phase == msg.Prep && !m.Second
	})
	if r := s.Client.Submit(1003, 3003, 1, false); r.Status != msg.StatusSuccess {
		t.Fatalf("(1003,3003,1) = %q\n%s", r.Status, s.out.String())
	}
	held := h.waitHeld(t, 1, time.Second)
	s.Net.SetFilter(nil)
	if len(held) != 1 {
		t.Fatalf("%d prepare COMMIT(s) were held back from n6, want 1\n%s",
			len(held), s.out.String())
	}
	s.waitBalance(t, 3003, 11, 4*time.Second, "n4", "n5")
	s.waitBalance(t, 3003, 11, time.Second, "n6")
	s.waitLocksReleasedOn(t, "n6", time.Second)
	s.checkInvariants(t)
}

// TestAParticipantFollowerThatMissesADecisionCommitReleasesItsLocks covers the
// second round of a cross-shard transaction.  Here the follower does execute
// the prepare entry -- it credits the receiver and takes its lock -- and then
// loses the COMMIT of the decision entry.  A decision entry reuses the
// sequence number of its prepare entry, so it moves no commit point at all:
// nothing in the sequenced log can reveal that it is missing.  The follower
// would hold the receiver's lock for the rest of the set.
func TestAParticipantFollowerThatMissesADecisionCommitReleasesItsLocks(t *testing.T) {
	s := start(t, 3, 3, true)
	s.warmUp(t, [2]int{1001, 1002}, [2]int{3001, 3002})

	var h holdback
	h.install(s, func(to string, m *msg.Message) bool {
		return to == "n6" && m.Kind == msg.Commit && m.Second
	})
	if r := s.Client.Submit(1003, 3003, 1, false); r.Status != msg.StatusSuccess {
		t.Fatalf("(1003,3003,1) = %q\n%s", r.Status, s.out.String())
	}
	held := h.waitHeld(t, 1, time.Second)
	s.Net.SetFilter(nil)
	if len(held) != 1 {
		t.Fatalf("%d decision COMMIT(s) were held back from n6, want 1\n%s",
			len(held), s.out.String())
	}
	s.waitLocksReleasedOn(t, "n6", time.Second)
	s.waitBalance(t, 3003, 11, time.Second, "n4", "n5", "n6")
	// The record is usable again on every replica, which it would not be if n6
	// were still holding the lock of a transaction that finished long ago.
	if r := s.Client.Submit(3003, 3004, 1, false); r.Status != msg.StatusSuccess {
		t.Errorf("(3003,3004,1) after the catch-up = %q\n%s", r.Status, s.out.String())
	}
	s.checkInvariants(t)
}

// TestARecoveredFollowerCatchesUpWhenItsSyncIsLost is the R(ni) case.  The
// replica accepted an entry, lost its COMMIT, and was disconnected before it
// could learn anything else.  R(ni) issues exactly one SYNC and never repeats
// it, so a replica whose recovery pull is dropped -- a full send queue is
// enough -- has only the heartbeat left to notice that it is behind.  Its
// highest known sequence number equals the leader's commit point, so before
// the fix that heartbeat told it nothing and it stayed stale for the rest of
// the set.
func TestARecoveredFollowerCatchesUpWhenItsSyncIsLost(t *testing.T) {
	s := start(t, 3, 3, true)
	s.warmUp(t, [2]int{1001, 1002})
	s.waitBalance(t, 1002, 11, 4*time.Second, "n1", "n2", "n3")

	var h holdback
	h.install(s, func(to string, m *msg.Message) bool {
		return to == "n3" && m.Kind == msg.Commit
	})
	if r := s.Client.Submit(1003, 1004, 1, false); r.Status != msg.StatusSuccess {
		t.Fatalf("(1003,1004,1) = %q\n%s", r.Status, s.out.String())
	}
	if held := h.waitHeld(t, 1, time.Second); len(held) != 1 {
		t.Fatalf("%d COMMIT(s) were held back from n3, want 1\n%s", len(held), s.out.String())
	}
	s.failNodes(t, "n3")

	// R(n3)'s own SYNC is the message that goes missing.  It is sent while the
	// driver's administrative request is still being served, so it has passed
	// the filter by the time recoverNode returns and the filter can go.
	var lost holdback
	lost.install(s, func(to string, m *msg.Message) bool {
		return m.From == "n3" && m.Kind == msg.Sync
	})
	s.recoverNode(t, "n3")
	s.Net.SetFilter(nil)
	if held := lost.messages(); len(held) == 0 {
		t.Fatalf("R(n3) sent no SYNC to lose\n%s", s.out.String())
	}

	// Nothing is submitted afterwards: only the leader's heartbeats can tell
	// n3 that it is behind.
	s.waitBalance(t, 1003, 9, time.Second, "n3")
	s.waitBalance(t, 1004, 11, time.Second, "n3")
	s.checkInvariants(t)
}
