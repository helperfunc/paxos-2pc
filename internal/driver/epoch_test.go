package driver

import (
	"strings"
	"sync"
	"testing"
	"time"

	"shardbank/internal/msg"
)

// holdback installs a transport filter that keeps every message want selects
// instead of delivering it.  The messages are handed back so that a test can
// release one after a flush, which is exactly what the network does on its own
// when a set ends while a message is still queued.
type holdback struct {
	mu   sync.Mutex
	held []*msg.Message
}

func (h *holdback) install(s *system, want func(to string, m *msg.Message) bool) {
	s.Net.SetFilter(func(to string, m *msg.Message) bool {
		if !want(to, m) {
			return true
		}
		h.mu.Lock()
		h.held = append(h.held, m)
		h.mu.Unlock()
		return false
	})
}

func (h *holdback) messages() []*msg.Message {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]*msg.Message(nil), h.held...)
}

// staleDrops reports the number of foreign-epoch messages a replica dropped
// since the last flush, as the status line reports it.
func (s *system) staleDrops(t *testing.T, node string) int {
	t.Helper()
	m, err := s.Client.Admin(node, &msg.Message{Kind: msg.AdminStatus})
	if err != nil {
		t.Fatalf("status of %s: %v", node, err)
	}
	i := strings.Index(m.Text, "stale=")
	if i < 0 {
		t.Fatalf("the status line of %s does not report the stale counter: %q", node, m.Text)
	}
	n := 0
	for _, c := range m.Text[i+len("stale="):] {
		if c < '0' || c > '9' {
			break
		}
		n = n*10 + int(c-'0')
	}
	return n
}

// flushBaseStaleDrops reports the stale counter of a replica just after a
// flush, which is the value the next release has to be measured against.
//
// The counter does not have to be zero there, and under load it often is not.
// Flush resets the nine replicas in parallel, so they adopt the new epoch at
// nine slightly different instants, and a heartbeat or an ACCEPT that a peer
// sent just before its own reset reaches an already-flushed replica after it.
// Dropping those is precisely what the epoch is for, so they are counted like
// any other message of the previous set.
//
// The reading is exact all the same.  Every send happens under the sender's
// state lock, and so does its own reset, so a message of the old epoch is
// queued on this replica's delivery goroutine strictly before its sender
// acknowledges the flush -- hence before Flush returns.  The delivery
// goroutine is single and its queue is FIFO, so the status request this makes
// is served after every one of them: whatever they add is already in the
// number it returns.
func (s *system) flushBaseStaleDrops(t *testing.T, node string) int {
	t.Helper()
	return s.staleDrops(t, node)
}

// waitStaleDrops polls the stale counter of a replica until it reaches want,
// and returns the value it ended on -- want when it got there, whatever the
// counter held at the deadline otherwise.  Reaching want is proof that the
// replica has finished handling the message that pushed it there: the counter
// is raised under the same lock that serves the status request.
func (s *system) waitStaleDrops(t *testing.T, node string, want int, timeout time.Duration) int {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		got := s.staleDrops(t, node)
		if got >= want || time.Now().After(deadline) {
			return got
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestAStale2PCPrepareIsNotReplayedIntoTheNextSet is the regression test for
// the flush race.  A cross-shard transfer of set 1 has its 2PC PREPARE held
// back, so the coordinator times out and aborts and the set ends with every
// balance where it started.  The system is then flushed, which starts set 2,
// and only now does the PREPARE arrive at the participant cluster.
//
// Without the epoch it is taken for work of the new set: c2 elects a leader to
// serve it, locks 3001, replicates a P entry and credits the receiver.  Money
// that no transaction moved appears (the system total becomes 90 001) and the
// lock is held by a transaction that no longer exists.  With the epoch the
// message is a message of set 1, so it is dropped and counted.
func TestAStale2PCPrepareIsNotReplayedIntoTheNextSet(t *testing.T) {
	s := start(t, 3, 3, true)

	// --- set 1 --------------------------------------------------------------
	if err := s.Driver.Flush(s.everyNodeLive()); err != nil {
		t.Fatal(err)
	}
	var h holdback
	h.install(s, func(to string, m *msg.Message) bool {
		return m.Kind == msg.TPCPrepare && m.Txn.Receiver == 3001
	})
	if r := s.Client.Submit(1001, 3001, 1, false); r.Status == msg.StatusSuccess {
		t.Fatalf("(1001,3001,1) cannot commit while c2 never sees the PREPARE\n%s", s.out.String())
	}
	s.Net.SetFilter(nil)
	held := h.messages()
	if len(held) == 0 {
		t.Fatalf("no 2PC PREPARE was held back\n%s", s.out.String())
	}
	// Set 1 is over once the coordinator's abort round has undone everything
	// it did and released every lock, so nothing of it is still moving when
	// the flush below opens set 2.
	s.waitLocksReleased(t, 4*time.Second)
	s.wantBalance(t, 1001, 10, "n1", "n2", "n3")
	s.wantBalance(t, 3001, 10, "n4", "n5", "n6")

	// --- set 2 --------------------------------------------------------------
	if err := s.Driver.Flush(s.everyNodeLive()); err != nil {
		t.Fatal(err)
	}
	base := s.flushBaseStaleDrops(t, "n4")

	// The message of set 1 finally reaches the participant cluster.
	s.Net.Deliver("n4", held[0])
	// The counter rises the moment n4 has handled the message, so there is
	// nothing to sleep for.  The timeout only bounds the failing case, and it
	// leaves c2 far more than the time it would need to elect a leader and run
	// a prepare round if the drop rule were gone -- which is what the balance
	// and lock assertions below would then catch.
	if got := s.waitStaleDrops(t, "n4", base+1, 3*time.Second); got != base+1 {
		t.Errorf("n4 counted %d stale message(s) after the release, want %d\n%s",
			got, base+1, s.out.String())
	}
	s.wantBalance(t, 3001, 10, "n4", "n5", "n6")
	if locks := s.heldLocks(); len(locks) != 0 {
		t.Errorf("a message of the previous set left locks held: %v\n%s", locks, s.out.String())
	}
	s.checkInvariants(t)
}

// TestAStalePaxosCommitIsNotReplayedIntoTheNextSet is the intra-cluster half
// of the same race: the leader's COMMIT for the prepare entry of a cross-shard
// transfer is held back from one follower and never delivered in set 1 at all.
// The follower repairs itself from the leader's heartbeat, so set 1 ends with
// every replica agreeing, and the withheld COMMIT is delivered after the
// flush, when the log it names has been dropped and the balances are back at
// their starting values.
//
// Without the epoch the follower executes a set-1 entry in set 2: it debits
// the sender and locks the record, all by itself.  It is then the replica of
// its cluster that has executed the most entries, so it is the one the
// invariant check believes, and the system total drops to 89 999.
func TestAStalePaxosCommitIsNotReplayedIntoTheNextSet(t *testing.T) {
	s := start(t, 3, 3, true)

	// --- set 1 --------------------------------------------------------------
	if err := s.Driver.Flush(s.everyNodeLive()); err != nil {
		t.Fatal(err)
	}
	var h holdback
	h.install(s, func(to string, m *msg.Message) bool {
		return to == "n3" && m.Kind == msg.Commit && m.Phase == msg.Prep && !m.Second
	})
	if r := s.Client.Submit(1001, 3001, 1, false); r.Status != msg.StatusSuccess {
		t.Fatalf("(1001,3001,1) = %q\n%s", r.Status, s.out.String())
	}
	s.Net.SetFilter(nil)
	held := h.messages()
	if len(held) != 1 {
		t.Fatalf("%d COMMIT(s) for a prepare entry were held back, want 1\n%s",
			len(held), s.out.String())
	}
	// Set 1 has to be finished before the flush, or its tail would race with
	// the assertions of set 2.  It is finished when the transfer's two-phase
	// commit has been applied on both sides and every lock it took is gone.
	// n3 accepted the prepare entry and was never told that it committed, so
	// it catches up through the SYNC the leader's advertised commit point
	// makes it send (see catchup_test.go) and ends the set with its peers.
	s.waitBalance(t, 1001, 9, 4*time.Second, "n1", "n2", "n3")
	s.waitBalance(t, 3001, 11, 4*time.Second, "n4", "n5", "n6")
	s.waitLocksReleased(t, 4*time.Second)

	// --- set 2 --------------------------------------------------------------
	if err := s.Driver.Flush(s.everyNodeLive()); err != nil {
		t.Fatal(err)
	}
	base := s.flushBaseStaleDrops(t, "n3")

	// The message of set 1 finally reaches n3.
	s.Net.Deliver("n3", held[0])
	if got := s.waitStaleDrops(t, "n3", base+1, 3*time.Second); got != base+1 {
		t.Errorf("n3 counted %d stale message(s) after the release, want %d\n%s",
			got, base+1, s.out.String())
	}
	// n3 dropped it, so 1001 is still the flushed balance on every replica of
	// c1 -- n3 included, which is the replica that would have debited it.
	s.wantBalance(t, 1001, 10, "n1", "n2", "n3")
	if locks := s.heldLocks(); len(locks) != 0 {
		t.Errorf("a message of the previous set left locks held: %v\n%s", locks, s.out.String())
	}
	s.checkInvariants(t)
}

// TestTheFlushEpochSurvivesAFailedReplica checks that a replica that is
// disconnected while the flush happens still adopts the new epoch, so that it
// takes part in the new set the moment R(ni) reconnects it.
func TestTheFlushEpochSurvivesAFailedReplica(t *testing.T) {
	s := start(t, 3, 3, true)
	if err := s.Driver.Flush(s.everyNodeLive()); err != nil {
		t.Fatal(err)
	}
	s.failNodes(t, "n3")
	// The flush that starts the next set reaches n3 even though it is
	// disconnected: administrative messages are never dropped.
	if err := s.Driver.Flush(s.everyNodeLive()); err != nil {
		t.Fatal(err)
	}
	s.failNodes(t, "n3")
	if r := s.Client.Submit(1001, 1002, 1, false); r.Status != msg.StatusSuccess {
		t.Fatalf("(1001,1002,1) = %q\n%s", r.Status, s.out.String())
	}
	s.recoverNode(t, "n3")
	// n3 catches up, which it can only do if its epoch matches the cluster's.
	deadline := time.Now().Add(4 * time.Second)
	for {
		if v, ok := s.Balance("n3", 1002); ok && v == 11 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("n3 did not catch up after R(n3)\n%s", s.out.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := s.staleDrops(t, "n3"); got != 0 {
		t.Errorf("n3 dropped %d message(s) of its own epoch\n%s", got, s.out.String())
	}
	s.checkInvariants(t)
}
