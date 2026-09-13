package node

import (
	"testing"

	"paxosbank/internal/msg"
)

// Reproduce the instructor's minority example using only messages emitted by
// replicas. A at slot 1 reaches n4+n1. The next promise quorum n5+n2+n3 has no
// accepted A, so n5 may propose B at slot 1. B then reaches a fresh majority.
// Undelivered messages, including any pending-request relays, stay delayed.
func teacherMinorityReplacement(t *testing.T) (*recoveryQuorumNetwork, msg.Ballot, msg.Ballot, msg.Request, msg.Request) {
	t.Helper()
	r := &recoveryQuorumNetwork{nodes: make(map[string]*Node)}
	for _, id := range []string{"n1", "n2", "n3", "n4", "n5"} {
		r.nodes[id] = newTestNode(t, id)
		r.nodes[id].SetTransport(r)
	}
	// Seed only the proposal-number counter, to match the instructor's (4,n4).
	r.nodes["n4"].promised = msg.Ballot{Round: 3, Node: 4}
	old := r.elect(t, "n4", "n1", "n2")
	// n5 learns the old ballot, but receives none of A's ACCEPT messages.
	r.deliver(t, msg.KPrepare, "n4", "n5", old)
	a := req("A", 1, "A", "B", 1)
	b := req("C", 2, "C", "D", 2)
	r.nodes["n4"].Deliver(msg.Envelope{Kind: msg.KRequest, From: msg.ClientID, Req: a})
	r.deliver(t, msg.KAccept, "n4", "n1", old)
	r.deliver(t, msg.KAccepted, "n1", "n4", old)
	if r.nodes["n4"].log[1].Committed {
		t.Fatal("two acceptances incorrectly committed A")
	}
	hi := r.elect(t, "n5", "n2", "n3")
	if hi != (msg.Ballot{Round: 5, Node: 5}) {
		t.Fatalf("new ballot = %v, want (5,n5)", hi)
	}
	if v := r.nodes["n5"].views[0]; len(v.Entries) != 0 {
		t.Fatalf("empty promise quorum unexpectedly recovered entries: %+v", v)
	}
	r.nodes["n5"].Deliver(msg.Envelope{Kind: msg.KRequest, From: msg.ClientID, Req: b})
	if e := r.nodes["n5"].log[1]; e == nil || e.Req != b {
		t.Fatalf("new request B did not get the free slot 1: %+v", e)
	}
	r.deliver(t, msg.KAccept, "n5", "n2", hi)
	r.deliver(t, msg.KAccepted, "n2", "n5", hi)
	if r.nodes["n5"].log[1].Committed {
		t.Fatal("two acceptances incorrectly committed B")
	}
	r.deliver(t, msg.KAccept, "n5", "n3", hi)
	r.deliver(t, msg.KAccepted, "n3", "n5", hi)
	if e := r.nodes["n5"].log[1]; !e.Committed || !e.Executed || e.Req != b {
		t.Fatalf("fresh majority did not commit B at slot 1: %+v", e)
	}
	return r, old, hi, a, b
}

func TestTeacherMinorityValueCanBeOverwritten(t *testing.T) {
	r, old, hi, a, b := teacherMinorityReplacement(t)
	for _, id := range []string{"n1", "n4"} {
		if e := r.nodes[id].log[1]; e.Req != a || e.AcceptB != old {
			t.Fatalf("%s did not retain the initial minority A: %+v", id, e)
		}
		r.deliver(t, msg.KAccept, "n5", id, hi)
		if e := r.nodes[id].log[1]; e.Req != b || e.AcceptB != hi || len(r.nodes[id].log) != 1 {
			t.Fatalf("%s did not replace A with one B record at slot 1: %+v", id, e)
		}
	}
	// This old ACCEPT was sent before B's election and has been delayed so far.
	r.deliver(t, msg.KAccept, "n4", "n2", old)
	if e := r.nodes["n2"].log[1]; e.Req != b || e.AcceptB != hi {
		t.Fatalf("delayed lower-ballot A displaced B: %+v", e)
	}
	for id, n := range r.nodes {
		if n.balances["A"] != 10 || n.balances["B"] != 10 {
			t.Fatalf("%s executed the displaced A without a new chosen slot", id)
		}
	}
	t.Log("A accepted by {n1,n4}; empty quorum {n2,n3,n5} permits B; higher-ballot B replaces A at slot 1")
}

func TestTeacherMixedLogsRecoverHigherBallotTransaction(t *testing.T) {
	r, old, hi, a, b := teacherMinorityReplacement(t)
	// Exact first snapshot in the instructor's answer: A on n1/n4, B on
	// n2/n3/n5. No old COMMIT or client retry of A is delivered.
	for _, id := range []string{"n1", "n4"} {
		if e := r.nodes[id].log[1]; e.Req != a || e.AcceptB != old {
			t.Fatalf("incorrect low-ballot input at %s: %+v", id, e)
		}
	}
	for _, id := range []string{"n2", "n3", "n5"} {
		if e := r.nodes[id].log[1]; e.Req != b || e.AcceptB != hi {
			t.Fatalf("incorrect high-ballot input at %s: %+v", id, e)
		}
	}
	// Expire n1's request timer so it can answer the higher PREPARE. Its
	// generated election messages remain delayed; its accepted record stays A.
	r.nodes["n1"].tick(r.nodes["n1"].deadline)
	latest := r.elect(t, "n2", "n1", "n5")
	if latest != (msg.Ballot{Round: 6, Node: 2}) {
		t.Fatalf("recovery ballot = %v, want (6,n2)", latest)
	}
	n := r.nodes["n2"]
	v := n.views[len(n.views)-1]
	if len(v.Entries) != 1 || v.Entries[0].Seq != 1 || v.Entries[0].Req != b || v.Entries[0].Ballot != latest {
		t.Fatalf("teacher's expected NEW-VIEW is [(6,n2),1,B], got %+v", v)
	}
	if n.seqOf(a.Key()) != 0 {
		t.Fatal("recovery kept A in a slot despite higher-ballot B at slot 1")
	}
	c := req("E", 3, "E", "D", 1)
	n.Deliver(msg.Envelope{Kind: msg.KRequest, From: msg.ClientID, Req: c})
	if n.seqOf(c.Key()) != 2 || n.log[1].Req != b {
		t.Fatalf("fresh C must get slot 2 while slot 1 stays B: slot1=%+v slot2=%+v", n.log[1], n.log[2])
	}
	// Deliver the actual generated NEW-VIEW to a node with the losing A.
	r.deliver(t, msg.KNewView, "n2", "n1", latest)
	if e := r.nodes["n1"].log[1]; e.Req != b || e.AcceptB != latest {
		t.Fatalf("NEW-VIEW did not replace n1's losing A: %+v", e)
	}
	t.Log("instructor snapshot -> NEW-VIEW((6,n2), [seq1=B]); fresh request C receives seq2; no client retry of A")
}
