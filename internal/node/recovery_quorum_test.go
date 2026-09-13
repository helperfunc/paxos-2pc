package node

import (
	"testing"
	"time"

	"paxosbank/internal/msg"
)

type recoveryQuorumDelivery struct {
	to string
	e  msg.Envelope
}

// The test network only delivers messages actually emitted by replicas. All
// other messages remain delayed; no acceptance or promise is fabricated.
type recoveryQuorumNetwork struct {
	nodes map[string]*Node
	queue []recoveryQuorumDelivery
}

func (r *recoveryQuorumNetwork) Send(to string, e msg.Envelope) {
	r.queue = append(r.queue, recoveryQuorumDelivery{to, e})
}

func (r *recoveryQuorumNetwork) Close() error { return nil }

func (r *recoveryQuorumNetwork) deliver(t *testing.T, kind msg.Kind, from, to string, b msg.Ballot) {
	t.Helper()
	for i, d := range r.queue {
		if d.to == to && d.e.From == from && d.e.Kind == kind && d.e.Ballot == b {
			r.queue = append(r.queue[:i], r.queue[i+1:]...)
			r.nodes[to].Deliver(d.e)
			return
		}
	}
	t.Fatalf("missing generated %v from %s to %s in ballot %v", kind, from, to, b)
}

func (r *recoveryQuorumNetwork) elect(t *testing.T, id string, voters ...string) msg.Ballot {
	t.Helper()
	n := r.nodes[id]
	// Trigger a leader-election attempt directly, then use genuine prepare /
	// promise messages for its quorum. Timer policy is tested separately.
	n.startElection(time.Now())
	b := n.electB
	for _, peer := range voters {
		r.deliver(t, msg.KPrepare, id, peer, b)
		r.deliver(t, msg.KAck, peer, id, b)
	}
	if n.electDeadline.IsZero() {
		t.Fatal("promise quorum did not schedule election completion")
	}
	n.tick(n.electDeadline)
	if !n.isLeader || n.view != b {
		t.Fatal("candidate did not become leader after its promise quorum")
	}
	return b
}

// Paxos Made Simple, section 2.2, Phase 2(a) (printed p.6), chooses the
// highest-ballot accepted value reported by the promise quorum. The Project 1
// description, pp.4-5, carries an entry reported by even one quorum member and
// then requires a fresh acceptance majority before committing that entry.
func TestRecoveryQuorumMinorityAcceptedValueNeedsFreshMajority(t *testing.T) {
	testRecoveryQuorumSingleReportedCopy(t, false, false)
}

// The old chosen quorum {n1,n2,n3} intersects the new promise quorum
// {n1,n4,n5} at just n1. Requiring three promise responses to contain X would
// discard a value that was already chosen, violating Paxos agreement.
func TestRecoveryQuorumChosenValueSurvivesSingleReportedCopy(t *testing.T) {
	testRecoveryQuorumSingleReportedCopy(t, true, false)
}

// Majority acceptance can happen before any replica learns that it happened:
// delay the third acceptor's ACK so no replica records COMMIT. Those accepted
// records still have to protect the value during the next election.
func TestRecoveryQuorumChosenValueSurvivesBeforeCommitNotification(t *testing.T) {
	testRecoveryQuorumSingleReportedCopy(t, true, true)
}

func testRecoveryQuorumSingleReportedCopy(t *testing.T, oldChosen, withholdLastAck bool) {
	t.Helper()
	r := &recoveryQuorumNetwork{nodes: make(map[string]*Node)}
	for _, id := range []string{"n1", "n2", "n3", "n4", "n5"} {
		r.nodes[id] = newTestNode(t, id)
		r.nodes[id].SetTransport(r)
	}
	old := r.elect(t, "n1", "n4", "n5")
	x := req("A", 1, "A", "B", 2)
	r.nodes["n1"].Deliver(msg.Envelope{Kind: msg.KRequest, From: msg.ClientID, Req: x})
	r.deliver(t, msg.KAccept, "n1", "n2", old)
	r.deliver(t, msg.KAccepted, "n2", "n1", old)
	if oldChosen {
		r.deliver(t, msg.KAccept, "n1", "n3", old)
		if !withholdLastAck {
			r.deliver(t, msg.KAccepted, "n3", "n1", old)
		}
		for _, id := range []string{"n1", "n2", "n3"} {
			entry := r.nodes[id].log[1]
			if entry == nil || !entry.Accepted || entry.AcceptB != old || entry.Req != x {
				t.Fatalf("old majority member %s has not accepted X", id)
			}
		}
	}
	oldLeader := r.nodes["n1"]
	wantOldCommit := oldChosen && !withholdLastAck
	if oldLeader.log[1].Committed != wantOldCommit {
		t.Fatalf("old leader's commitment knowledge = %v, want %v", oldLeader.log[1].Committed, wantOldCommit)
	}
	if withholdLastAck {
		for id, replica := range r.nodes {
			if entry := replica.log[1]; entry != nil && entry.Committed {
				t.Fatalf("%s learned commitment despite all completion messages being delayed", id)
			}
		}
	}
	if !wantOldCommit {
		if oldLeader.lastExec != 0 || oldLeader.balances["A"] != 10 {
			t.Fatal("leader executed without receiving its acceptance quorum")
		}
		// Let the old leader's actual request timer expire so it will answer
		// a higher PREPARE under the assignment's deferred-prepare rule.
		oldLeader.tick(oldLeader.deadline)
	}
	// All old COMMIT deliveries are withheld. In either history, n4 sees X
	// only in n1's promise; its own log and n5's log are empty.
	next := r.elect(t, "n4", "n1", "n5")
	leader := r.nodes["n4"]
	if len(leader.acks) != 3 || len(leader.acks["n1"].entries) != 1 ||
		len(leader.acks["n4"].entries) != 0 || len(leader.acks["n5"].entries) != 0 {
		t.Fatalf("unexpected promise-quorum history: %+v", leader.acks)
	}
	inst := leader.log[1]
	if inst == nil || !inst.Accepted || inst.Req != x || inst.AcceptB != next {
		t.Fatalf("recovery did not re-propose X in the new ballot: %+v", inst)
	}
	assertNotExecuted := func() {
		t.Helper()
		if inst.Committed || inst.Executed || leader.lastExec != 0 || leader.balances["A"] != 10 {
			t.Fatal("recovery committed or executed before a fresh acceptance majority")
		}
		for _, d := range r.queue {
			if d.e.From == "n4" && d.e.Kind == msg.KReply {
				t.Fatal("new leader replied before reaching its acceptance majority")
			}
		}
	}
	assertNotExecuted() // the new leader's own acceptance is one vote
	r.deliver(t, msg.KNewView, "n4", "n5", next)
	r.deliver(t, msg.KAccepted, "n5", "n4", next)
	assertNotExecuted() // n4+n5 is still only two of five
	r.deliver(t, msg.KNewView, "n4", "n1", next)
	r.deliver(t, msg.KAccepted, "n1", "n4", next)
	if !inst.Committed || !inst.Executed || leader.lastExec != 1 ||
		leader.balances["A"] != 8 || leader.balances["B"] != 12 {
		t.Fatalf("fresh quorum {n1,n4,n5} did not commit and execute X: %+v", inst)
	}
}
