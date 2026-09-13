package node

import (
	"testing"
	"time"

	"shardbank/internal/msg"
)

// Three actual voters form the normal quorum of a five-replica cluster. The
// recorder holds messages until the test delivers them; no timer goroutines or
// sleeps decide whether the phase-one quorum arrives before additional work.
func electionProgressNodes(t *testing.T) (map[string]*Node, map[string]*auditRecorder) {
	t.Helper()
	cfg := testConfig()
	cfg.PerCluster = 5
	cfg.Live = map[string]bool{"n1": true, "n2": true, "n3": true}
	nodes := map[string]*Node{}
	wires := map[string]*auditRecorder{}
	for _, id := range []string{"n1", "n2", "n3"} {
		timers := DefaultTimers()
		// The tests explicitly expire lastLeader below. A long test-only timer
		// makes unrelated scheduler pauses unable to advance the logical trace.
		timers.Election = time.Hour
		n, err := New(Options{ID: id, Dir: t.TempDir(), Timers: timers, Config: cfg})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Close() })
		wire := &auditRecorder{}
		n.SetTransport(wire)
		nodes[id], wires[id] = n, wire
	}
	return nodes, wires
}

func electionProgressMessage(t *testing.T, wire *auditRecorder, kind msg.Kind, to string, ballot msg.Ballot) *msg.Message {
	t.Helper()
	for _, m := range wire.messages {
		if m.Kind == kind && m.To == to && m.Ballot == ballot {
			return m
		}
	}
	t.Fatalf("missing actual %v to %s at ballot %+v", kind, to, ballot)
	return nil
}

func electionProgressStart(t *testing.T, nodes map[string]*Node, wires map[string]*auditRecorder) msg.Ballot {
	t.Helper()
	n := nodes["n1"]
	n.Handle(&msg.Message{Kind: msg.Request, From: "client", Txn: txn("election-first", 1, 2, 1)})
	if n.electAt.IsZero() {
		t.Fatal("the first buffered request did not schedule an election")
	}
	n.electAt = time.Now().Add(-time.Millisecond)
	n.tick()
	if !n.candidate || n.isLeader || n.quor != 3 {
		t.Fatalf("expected an unfinished three-of-five phase one: candidate=%v leader=%v quorum=%d", n.candidate, n.isLeader, n.quor)
	}
	b := n.promised
	for _, id := range []string{"n2", "n3"} {
		nodes[id].Handle(electionProgressMessage(t, wires["n1"], msg.Prepare, id, b))
	}
	return b
}

func TestElectionBufferedWorkKeepsActiveBallotAndPromiseQuorum(t *testing.T) {
	for _, kind := range []msg.Kind{msg.Request, msg.TPCPrepare} {
		t.Run(kind.String(), func(t *testing.T) {
			nodes, wires := electionProgressNodes(t)
			n := nodes["n1"]
			b := electionProgressStart(t, nodes, wires)
			// Both followers have really promised. Deliver one response and
			// hold the response that would complete this exact phase one.
			n.Handle(electionProgressMessage(t, wires["n2"], msg.Promise, "n1", b))
			held := electionProgressMessage(t, wires["n3"], msg.Promise, "n1", b)
			if len(n.promises) != 2 || !n.candidate {
				t.Fatal("the schedule must first retain one remote promise below quorum")
			}
			x := txn("election-extra", 3, 4, 1)
			from := "client"
			if kind == msg.TPCPrepare {
				x, from = txn("election-extra", 11, 5, 1), "n6"
			}
			n.Handle(&msg.Message{Kind: kind, From: from, Txn: x})
			// Drive any timer scheduled by the new work, while the original
			// candidacy deadline is still deliberately unexpired.
			if !n.electAt.IsZero() {
				n.electAt = time.Now().Add(-time.Millisecond)
			}
			n.tick()
			if n.promised != b || len(n.promises) != 2 || !n.candidate {
				t.Fatalf("buffered %v replaced active phase one: ballot=%+v want=%+v promises=%d candidate=%v", kind, n.promised, b, len(n.promises), n.candidate)
			}
			n.Handle(held)
			if !n.isLeader || n.ballot != b || len(n.views) != 1 || len(n.pending) != 0 {
				t.Fatalf("the held valid promise did not elect and replay work: leader=%v ballot=%+v views=%d pending=%d", n.isLeader, n.ballot, len(n.views), len(n.pending))
			}
			found := false
			for _, entry := range n.seqLog {
				found = found || entry.Txn.ID == x.ID
			}
			if !found {
				t.Fatal("the new leader did not propose the work buffered during its candidacy")
			}
		})
	}
}

func TestElectionStaleTimerKeepsPromisesUntilActualTimeout(t *testing.T) {
	nodes, wires := electionProgressNodes(t)
	n := nodes["n1"]
	b := electionProgressStart(t, nodes, wires)
	n.Handle(electionProgressMessage(t, wires["n2"], msg.Promise, "n1", b))
	// A previously scheduled due callback cannot supersede active candidacy.
	n.electAt = time.Now().Add(-time.Millisecond)
	n.tick()
	if n.promised != b || len(n.promises) != 2 || !n.candidate {
		t.Fatalf("stale timer restarted an unexpired phase one: old=%+v current=%+v promises=%d", b, n.promised, len(n.promises))
	}
	// Now genuinely expire phase one without delivering the held third vote.
	// A fresh round still has to start, even if no further work arrives.
	for _, node := range nodes {
		node.lastLeader = time.Now().Add(-2 * node.tm.Election)
	}
	n.tick()
	if n.electAt.IsZero() {
		t.Fatal("expired phase one failed to schedule a retry")
	}
	n.electAt = time.Now().Add(-time.Millisecond)
	n.tick()
	if !b.Less(n.promised) || !n.candidate {
		t.Fatalf("actual timeout failed to start a new ballot: old=%+v current=%+v", b, n.promised)
	}
	next := n.promised
	// An old response cannot count in the new round; fresh actual promises can.
	n.Handle(electionProgressMessage(t, wires["n3"], msg.Promise, "n1", b))
	if len(n.promises) != 1 || n.isLeader {
		t.Fatal("a promise from the expired ballot counted in the replacement round")
	}
	for _, id := range []string{"n2", "n3"} {
		nodes[id].Handle(electionProgressMessage(t, wires["n1"], msg.Prepare, id, next))
		n.Handle(electionProgressMessage(t, wires[id], msg.Promise, "n1", next))
	}
	if !n.isLeader || n.ballot != next || len(n.views) != 1 {
		t.Fatalf("replacement phase one failed to elect: leader=%v ballot=%+v views=%d", n.isLeader, n.ballot, len(n.views))
	}
}
