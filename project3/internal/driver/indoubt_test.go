package driver

import (
	"sync"
	"testing"
	"time"

	"shardbank/internal/client"
	"shardbank/internal/msg"
	"shardbank/internal/node"
)

// blockingTimers are the fast test timers with the coordinator's PREPARED
// deadline pushed out of reach.  Every test below has to get a participant into
// the in-doubt state and then take the whole coordinator cluster away *before*
// the coordinator resolves the transaction; a two-phase commit that timed out
// on its own would already know the answer and prove nothing.
func blockingTimers() node.Timers {
	tm := fastTimers()
	tm.Prepared = 30 * time.Second
	return tm
}

// tap counts the messages want selects and delivers them all the same.  Unlike
// holdback it is an observation hook, used here to prove that a replica really
// is sending the termination protocol's requests.
type tap struct {
	mu   sync.Mutex
	seen []*msg.Message
}

// install replaces the network filter with one that counts what want selects,
// optionally dropping what drop selects.
func (p *tap) install(s *system, want, drop func(to string, m *msg.Message) bool) {
	s.Net.SetFilter(func(to string, m *msg.Message) bool {
		if want != nil && want(to, m) {
			p.mu.Lock()
			p.seen = append(p.seen, m)
			p.mu.Unlock()
		}
		return drop == nil || !drop(to, m)
	})
}

func (p *tap) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.seen)
}

// waitLockHeld waits until a replica holds a lock on one item.
func (s *system) waitLockHeld(t *testing.T, nodeID string, item int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		for _, id := range s.Locks(nodeID) {
			if id == item {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s does not hold a lock on %d after %v (locks %v)\n%s",
				nodeID, item, timeout, s.Locks(nodeID), s.out.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// maxBallotRound reports the highest ballot round any of the named replicas is
// in.  A cluster that elects a leader raises it, which is how the tests below
// show that an election happened.
func (s *system) maxBallotRound(t *testing.T, nodes ...string) int {
	t.Helper()
	best := 0
	for _, n := range nodes {
		m, err := s.Client.Admin(n, &msg.Message{Kind: msg.AdminStatus})
		if err != nil {
			t.Fatalf("status of %s: %v", n, err)
		}
		if m.Ballot.Round > best {
			best = m.Ballot.Round
		}
	}
	return best
}

// waitLeader waits until exactly one of the named replicas reports that it is
// the leader, and returns it.  Which replica that is has to be discovered
// rather than assumed: leadership is demand-driven, and a scheduling hiccup
// longer than the election timeout is enough to hand it to somebody else.
func (s *system) waitLeader(t *testing.T, timeout time.Duration, nodes ...string) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		for _, n := range nodes {
			m, err := s.Client.Admin(n, &msg.Message{Kind: msg.AdminStatus})
			if err == nil && m.OK {
				return n
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("none of %v leads after %v\n%s", nodes, timeout, s.out.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// prepareThenIsolateTheCoordinator drives a cross-shard transfer to the point
// where the participant cluster has voted PREPARED and then disconnects every
// replica of the coordinator cluster, so the participant is left in doubt with
// nobody to ask.
//
// The vote is held back on its way to the coordinator, so the coordinator never
// gets to decide; with blockingTimers it cannot fall back on its deadline
// either.  The client sees what the project says it should see from a dead
// coordinator -- nothing -- and the helper does not return until it has given
// up, so that everything the tests observe afterwards is the protocol's own
// doing and not a request the client was still retrying.
func prepareThenIsolateTheCoordinator(t *testing.T, s *system) {
	t.Helper()
	var h holdback
	h.install(s, func(to string, m *msg.Message) bool {
		return m.Kind == msg.TPCPrepared && msg.NodeIndex(to) <= 3
	})

	done := make(chan client.Result, 1)
	go func() { done <- s.Client.Submit(1005, 3005, 1, false) }()

	// The participant has credited the receiver, written its WAL record and
	// taken the lock: it is prepared, and from here on only the coordinator may
	// decide the transaction.
	s.waitBalance(t, 3005, 11, 4*time.Second, "n4", "n5", "n6")
	s.waitLockHeld(t, "n4", 3005, 2*time.Second)
	h.waitHeld(t, 1, 2*time.Second)

	s.failNodes(t, "n1", "n2", "n3")
	s.Net.SetFilter(nil)

	select {
	case r := <-done:
		if r.Replied {
			t.Fatalf("(1005,3005,1) = %q; a dead coordinator cluster answers nothing\n%s",
				r.Status, s.out.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("the client never gave up on the dead coordinator\n%s", s.out.String())
	}
}

// TestAnInDoubtParticipantBlocksUntilTheCoordinatorComesBack is the core of the
// termination protocol.  The participant has voted PREPARED, so the coordinator
// may already have committed; deciding anything on its own would be unsafe.
// The old implementation aborted unilaterally after three seconds, which is the
// deviation from textbook 2PC this replaces.
//
// The participant must therefore hold its locks and its prepared state for as
// long as the coordinator cluster is unreachable, and the inquiry it keeps
// sending must be enough, all by itself, to make the recovered coordinator
// cluster elect a leader and resolve the transaction -- no client request ever
// arrives after the recovery.
func TestAnInDoubtParticipantBlocksUntilTheCoordinatorComesBack(t *testing.T) {
	s := startWith(t, 3, 3, false, blockingTimers())
	s.warmUp(t, [2]int{1001, 1002}, [2]int{3001, 3002})
	prepareThenIsolateTheCoordinator(t, s)

	before := s.maxBallotRound(t, "n1", "n2", "n3")

	// Five seconds of doubt: the participant must not resolve it.  Both halves
	// of the prepare round stay exactly as they were, which is also why money is
	// conserved throughout -- the coordinator's debit and the participant's
	// credit are both applied and both undoable.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		s.wantBalance(t, 3005, 11, "n4", "n5", "n6")
		s.wantBalance(t, 1005, 9, "n1", "n2", "n3")
		if held := s.Locks("n4"); len(held) == 0 {
			t.Fatalf("the participant released its locks while in doubt\n%s", s.out.String())
		}
		if t.Failed() {
			t.FailNow()
		}
		time.Sleep(250 * time.Millisecond)
	}
	s.checkInvariants(t)

	// Nothing is submitted from here on: the only traffic that can reach c1 is
	// the participant's decision request.
	for _, n := range []string{"n1", "n2", "n3"} {
		s.recoverNode(t, n)
	}

	s.waitBalance(t, 3005, 10, 6*time.Second, "n4", "n5", "n6")
	s.waitBalance(t, 1005, 10, 6*time.Second, "n1", "n2", "n3")
	s.waitLocksReleased(t, 4*time.Second)

	if after := s.maxBallotRound(t, "n1", "n2", "n3"); after <= before {
		t.Errorf("the coordinator cluster did not elect a leader from the inquiry: "+
			"ballot round %d, was %d\n%s", after, before, s.out.String())
	}
	s.checkInvariants(t)
}

// TestAnInDoubtParticipantLearnsACommitTheCoordinatorAlreadyMade is the other
// half, and the reason the unilateral abort was unsafe: here the coordinator
// *did* commit -- its C entry reached a majority and the client was told
// "success" -- and only the 2PC COMMIT message to the participant went missing
// before the whole coordinator cluster disappeared.  A participant that aborted
// on its own would undo a committed transfer and lose a unit of money.
//
// The decision is answered out of the reply cache by a single recovered
// replica, without an election: knowing the outcome does not take a quorum.
func TestAnInDoubtParticipantLearnsACommitTheCoordinatorAlreadyMade(t *testing.T) {
	s := startWith(t, 3, 3, false, blockingTimers())
	s.warmUp(t, [2]int{1001, 1002}, [2]int{3001, 3002})

	var h holdback
	h.install(s, func(to string, m *msg.Message) bool {
		return m.Kind == msg.TPCCommit && msg.NodeIndex(to) >= 4 && msg.NodeIndex(to) <= 6
	})
	if r := s.Client.Submit(1005, 3005, 1, false); r.Status != msg.StatusSuccess {
		t.Fatalf("(1005,3005,1) = %q; the coordinator commits on its own cluster\n%s",
			r.Status, s.out.String())
	}
	h.waitHeld(t, 1, 2*time.Second)
	s.failNodes(t, "n1", "n2", "n3")
	s.Net.SetFilter(nil)

	// The coordinator kept the debit; the participant is in doubt and keeps the
	// credit and the lock.
	s.wantBalance(t, 1005, 9, "n1", "n2", "n3")
	s.waitBalance(t, 3005, 11, 4*time.Second, "n4", "n5", "n6")
	s.waitLockHeld(t, "n4", 3005, 2*time.Second)

	time.Sleep(time.Second)
	if held := s.Locks("n4"); len(held) == 0 {
		t.Fatalf("the participant released its locks with no coordinator to ask\n%s",
			s.out.String())
	}

	// One replica of the coordinator cluster is enough: it has the outcome in
	// its reply cache and answers the decision request directly.
	s.recoverNode(t, "n2")

	s.waitLocksReleasedOn(t, "n4", 6*time.Second)
	s.waitBalance(t, 3005, 11, 4*time.Second, "n4", "n5", "n6")
	s.wantBalance(t, 1005, 9, "n1", "n2", "n3")

	for _, n := range []string{"n1", "n3"} {
		s.recoverNode(t, n)
	}
	s.waitLocksReleased(t, 4*time.Second)
	s.checkInvariants(t)
}

// TestANewParticipantLeaderContinuesTheTerminationProtocol fails the in-doubt
// participant's own leader.  The prepared state and the locks live in the
// replicated log, so the replica that takes over inherits the doubt -- and must
// take over the inquiry with it, or the transaction would be stranded even
// after the coordinator cluster came back.
func TestANewParticipantLeaderContinuesTheTerminationProtocol(t *testing.T) {
	s := startWith(t, 3, 3, false, blockingTimers())
	s.warmUp(t, [2]int{1001, 1002}, [2]int{3001, 3002})
	prepareThenIsolateTheCoordinator(t, s)

	// Which replica of c2 leads has to be looked up, not assumed.
	lead := s.waitLeader(t, 4*time.Second, "n4", "n5", "n6")
	rest := []string{}
	for _, n := range []string{"n4", "n5", "n6"} {
		if n != lead {
			rest = append(rest, n)
		}
	}

	// Count the decision requests the *other* replicas of c2 send, and keep
	// delivering them: one of them can only send it after taking over.
	var asks tap
	asks.install(s, func(_ string, m *msg.Message) bool {
		return m.Kind == msg.TPCDecisionReq && m.From != lead
	}, nil)

	before := s.maxBallotRound(t, rest...)
	s.failNodes(t, lead) // the participant leader, mid-doubt

	// c2 elects a new leader, which inherits the prepared entry, keeps the lock
	// and picks the inquiry up where its predecessor left it.
	deadline := time.Now().Add(6 * time.Second)
	for asks.count() == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("the replica that took over from %s sent no decision request\n%s",
				lead, s.out.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if after := s.maxBallotRound(t, rest...); after <= before {
		t.Errorf("c2 did not elect a new leader: ballot round %d, was %d\n%s",
			after, before, s.out.String())
	}
	s.wantBalance(t, 3005, 11, rest...)
	if len(s.Locks(rest[0]))+len(s.Locks(rest[1])) == 0 {
		t.Fatalf("the new participant leader dropped the in-doubt locks\n%s", s.out.String())
	}
	s.Net.SetFilter(nil)

	// The coordinator cluster comes back, is woken by the new leader's inquiry,
	// finds a prepare entry with no decision, and aborts it.
	for _, n := range []string{"n1", "n2", "n3"} {
		s.recoverNode(t, n)
	}
	s.waitBalance(t, 3005, 10, 6*time.Second, rest...)
	s.waitBalance(t, 1005, 10, 6*time.Second, "n1", "n2", "n3")

	s.recoverNode(t, lead) // catches up with the abort it slept through
	s.waitBalance(t, 3005, 10, 4*time.Second, lead)
	s.waitLocksReleased(t, 4*time.Second)
	s.checkInvariants(t)
}
