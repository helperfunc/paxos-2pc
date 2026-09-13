package node

import (
	"testing"
	"time"

	"paxosbank/internal/msg"
)

// Strategy 2 in the assignment times one outstanding request. Completing it
// starts a fresh wait for the next request, rather than inheriting its deadline.
func TestRequestTimerRestartsWhenTimedRequestExecutes(t *testing.T) {
	n := newTestNode(t, "n2")
	n.cfg.ElectionTimeout = time.Second
	first := req("A", 1, "A", "B", 1)
	next := req("C", 1, "C", "D", 1)
	start := time.Now().Add(-500 * time.Millisecond)
	n.noteRequest(first, start)
	n.noteRequest(next, start.Add(100*time.Millisecond))
	before := time.Now()
	n.onCommit(msg.Envelope{Kind: msg.KCommit, Ballot: msg.Ballot{Round: 1, Node: 1}, Seq: 1, Req: first}, before)
	if _, ok := n.pending[next.Key()]; !ok {
		t.Fatal("the second request should still be pending")
	}
	if !n.timerRunning || n.deadline.Before(before.Add(n.cfg.ElectionTimeout)) {
		t.Fatalf("next request inherited the first deadline: running=%v deadline=%v, want >= %v",
			n.timerRunning, n.deadline, before.Add(n.cfg.ElectionTimeout))
	}
	// A tick at the first request's possible deadline must not time out the
	// second request. The jitter is less than 200ms in this implementation.
	n.tick(start.Add(n.cfg.ElectionTimeout + 200*time.Millisecond))
	if n.electing || n.stalled {
		t.Fatal("the completed request's deadline triggered an election")
	}
}

func TestRequestTimerKeepsDeadlineForUnrelatedRequests(t *testing.T) {
	n := newTestNode(t, "n2")
	start := time.Now()
	first := req("C", 1, "C", "D", 1)
	later := req("A", 1, "A", "B", 1)
	n.noteRequest(first, start)
	deadline := n.deadline
	n.noteRequest(later, start.Add(time.Millisecond))
	n.noteRequest(first, start.Add(2*time.Millisecond))
	n.noteRequest(later, start.Add(3*time.Millisecond))
	// Proposal order can differ from arrival order. Completing the newer
	// request must not extend the wait for the older request.
	n.onCommit(msg.Envelope{Kind: msg.KCommit, Ballot: msg.Ballot{Round: 1, Node: 1}, Seq: 1, Req: later}, start.Add(4*time.Millisecond))
	if n.deadline != deadline {
		t.Fatalf("unrelated arrival/completion or duplicate reset deadline: got %v, want %v", n.deadline, deadline)
	}
	n.onCommit(msg.Envelope{Kind: msg.KCommit, Ballot: msg.Ballot{Round: 1, Node: 1}, Seq: 2, Req: first}, start.Add(5*time.Millisecond))
	if n.timerRunning || n.stalled || n.attempts != 0 {
		t.Fatal("executing the final pending request must stop the timer and retry state")
	}
}

func TestRequestTimerStartsFreshAfterExpiredOwnerCompletes(t *testing.T) {
	n := newTestNode(t, "n1")
	n.isLeader = true
	n.view = msg.Ballot{Round: 1, Node: 1}
	n.promised = n.view
	first := req("A", 1, "A", "B", 1)
	next := req("C", 1, "C", "D", 1)
	n.noteRequest(first, time.Now())
	n.noteRequest(next, time.Now())
	n.propose(first)
	n.propose(next)
	n.onTimerExpired(n.deadline)
	if !n.stalled || n.attempts == 0 {
		t.Fatal("the first request must have timed out before checking its replacement")
	}
	n.onAccepted(msg.Envelope{Kind: msg.KAccepted, From: "n2", Ballot: n.view, Seq: 1, Req: first})
	n.onAccepted(msg.Envelope{Kind: msg.KAccepted, From: "n3", Ballot: n.view, Seq: 1, Req: first})
	if n.stalled || n.attempts != 0 || !n.timerRunning {
		t.Fatalf("new request inherited expired owner's retry state: stalled=%v attempts=%d running=%v", n.stalled, n.attempts, n.timerRunning)
	}
}

func TestRequestTimerSelectsNextRequestByArrival(t *testing.T) {
	n := newTestNode(t, "n2")
	first := req("E", 1, "E", "B", 1)
	second := req("D", 1, "D", "B", 1)
	third := req("A", 1, "A", "B", 1)
	for _, r := range []msg.Request{first, second, third} {
		n.noteRequest(r, time.Now())
	}
	b := msg.Ballot{Round: 1, Node: 1}
	n.onCommit(msg.Envelope{Kind: msg.KCommit, Ballot: b, Seq: 1, Req: first}, time.Now())
	deadline := n.deadline
	// The third request sorts before the second by key. Executing it first
	// must not change the deadline that belongs to the earlier arrival.
	n.onCommit(msg.Envelope{Kind: msg.KCommit, Ballot: b, Seq: 2, Req: third}, time.Now())
	if n.deadline != deadline {
		t.Fatal("timer followed request-key order instead of arrival order")
	}
	n.onCommit(msg.Envelope{Kind: msg.KCommit, Ballot: b, Seq: 3, Req: second}, time.Now())
	if n.timerRunning {
		t.Fatal("timer must stop after the remaining request executes")
	}
}

func TestRequestTimerRestartsAfterSupersededOwnerIsPruned(t *testing.T) {
	n := newTestNode(t, "n1")
	n.isLeader = true
	n.view = msg.Ballot{Round: 1, Node: 1}
	n.cfg.ElectionTimeout = time.Second
	first := req("A", 1, "A", "B", 1)
	next := req("C", 1, "C", "D", 1)
	start := time.Now().Add(-500 * time.Millisecond)
	n.noteRequest(first, start)
	n.noteRequest(next, start.Add(time.Millisecond))
	n.lastRep[first.Client] = msg.Envelope{Kind: msg.KReply, Client: first.Client, TS: 2, Result: msg.ResultSuccess}
	before := time.Now()
	n.proposePending()
	if _, ok := n.pending[first.Key()]; ok {
		t.Fatal("superseded request was not pruned")
	}
	if !n.timerRunning || n.deadline.Before(before.Add(n.cfg.ElectionTimeout)) {
		t.Fatal("pruning the timed request did not start a fresh timeout for remaining work")
	}
}
