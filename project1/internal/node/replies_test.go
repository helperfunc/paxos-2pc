package node

import (
	"testing"

	"paxosbank/internal/msg"
)

// ackReq is a request of client A carrying the given Ack.
func ackReq(ts, ack int64, amt int) msg.Request {
	r := req("A", ts, "A", "B", amt)
	r.Ack = ack
	return r
}

// commitAndRun commits the requests at sequence numbers 1, 2, ... and executes
// them.
func commitAndRun(n *Node, reqs ...msg.Request) {
	b := msg.Ballot{Round: 1, Node: 1}
	for i, r := range reqs {
		n.commitValue(b, i+1, r)
	}
	n.tryExecute()
}

// clientReplies returns the replies a node sent to the client.
func clientReplies(sent []addressed) []msg.Envelope {
	var out []msg.Envelope
	for _, s := range sent {
		if s.to == msg.ClientID && s.e.Kind == msg.KReply {
			out = append(out, s.e)
		}
	}
	return out
}

// ask delivers a client request for A's timestamp ts and returns the replies
// it produced.
func ask(n *Node, sent *[]addressed, ts int64) []msg.Envelope {
	*sent = nil
	n.Deliver(msg.Envelope{Kind: msg.KRequest, From: msg.ClientID, Req: ackReq(ts, ts, 1)})
	return clientReplies(*sent)
}

// TestOlderOutcomeIsAnsweredAfterNewerRequest is the lost-reply case: A gave
// up on ts=2, which did execute but whose reply never reached A, and ts=3 has
// executed since. Asked about ts=2, any replica - a backup here - must answer
// with the outcome of ts=2 itself, not with the reply of ts=3. Once A
// acknowledges it (Ack=4), the reply is dropped and stale copies go
// unanswered.
func TestOlderOutcomeIsAnsweredAfterNewerRequest(t *testing.T) {
	n := newTestNode(t, "n2")
	var sent []addressed
	n.SetTransport(addrCapture{&sent})
	commitAndRun(n, ackReq(2, 2, 3), ackReq(3, 2, 20)) // ts=3 fails: A has 7

	got := ask(n, &sent, 2)
	if len(got) != 1 || got[0].TS != 2 || got[0].Result != msg.ResultSuccess {
		t.Fatalf("asked about ts=2, got %v; want the success reply of ts=2", got)
	}
	got = ask(n, &sent, 3)
	if len(got) != 1 || got[0].TS != 3 || got[0].Result != msg.ResultFailed {
		t.Fatalf("asked about ts=3, got %v; want its failed reply", got)
	}

	// A has learned both outcomes; its next request acknowledges them.
	n.commitValue(msg.Ballot{Round: 1, Node: 1}, 3, ackReq(4, 4, 1))
	n.tryExecute()
	if len(n.older["A"]) != 0 || n.floor["A"] != 4 {
		t.Fatalf("older = %v, floor = %d; want the acknowledged replies dropped", n.older["A"], n.floor["A"])
	}
	for _, ts := range []int64{2, 3} {
		if got := ask(n, &sent, ts); len(got) != 0 {
			t.Errorf("a stale copy of acknowledged ts=%d was answered with %v", ts, got)
		}
	}
	if got := ask(n, &sent, 4); len(got) != 1 || got[0].TS != 4 {
		t.Errorf("asked about ts=4, got %v; want its reply", got)
	}
	if n.balances["A"] != 6 || n.balances["B"] != 14 {
		t.Errorf("balances = %v, want A=6 B=14", n.balances)
	}
}

// TestNeverExecutedOlderRequestIsSuperseded: A gave up on ts=2 before any
// replica executed it, and ts=3 executed. Asked about ts=2, a replica answers
// superseded at once instead of proposing it, and if a copy of ts=2 is
// committed anyway it executes as a no-op with the same outcome.
func TestNeverExecutedOlderRequestIsSuperseded(t *testing.T) {
	n := newTestNode(t, "n1")
	n.isLeader = true
	n.view = msg.Ballot{Round: 1, Node: 1}
	var sent []addressed
	n.SetTransport(addrCapture{&sent})
	commitAndRun(n, ackReq(3, 2, 1))

	before := n.nextSeq
	got := ask(n, &sent, 2)
	if len(got) != 1 || got[0].TS != 2 || got[0].Result != msg.ResultSuperseded {
		t.Fatalf("asked about ts=2, got %v; want superseded", got)
	}
	if n.nextSeq != before {
		t.Error("a superseded request must not be proposed")
	}

	n.commitValue(n.view, 2, ackReq(2, 2, 5))
	n.tryExecute()
	if r := n.log[2].Result; r != msg.ResultSuperseded {
		t.Errorf("seq 2 result = %q, want %q", r, msg.ResultSuperseded)
	}
	if n.balances["A"] != 9 {
		t.Errorf("balance A = %d, want 9: ts=2 must not move money", n.balances["A"])
	}
}

// TestCopyOfAnOlderExecutedRequest: the same request committed at two
// sequence numbers with a newer one in between. The second copy must neither
// move money nor be reported superseded - the request did execute - and a
// copy of a request the client has already acknowledged is a duplicate.
func TestCopyOfAnOlderExecutedRequest(t *testing.T) {
	n := newTestNode(t, "n1")
	commitAndRun(n, ackReq(2, 2, 3), ackReq(3, 2, 1), ackReq(2, 2, 3))
	if r := n.log[3].Result; r != msg.ResultSuccess {
		t.Errorf("second copy of ts=2 = %q, want the stored %q", r, msg.ResultSuccess)
	}

	n.commitValue(msg.Ballot{Round: 1, Node: 1}, 4, ackReq(4, 4, 1))
	n.commitValue(msg.Ballot{Round: 1, Node: 1}, 5, ackReq(2, 2, 3))
	n.tryExecute()
	if r := n.log[5].Result; r != msg.ResultDuplicate {
		t.Errorf("copy of acknowledged ts=2 = %q, want %q", r, msg.ResultDuplicate)
	}
	if n.balances["A"] != 5 || n.balances["B"] != 15 {
		t.Errorf("balances = %v, want A=5 B=15 (each request applied once)", n.balances)
	}
}

// TestReplyTableTravelsWithTheState: the older replies and the floor are part
// of the replicated state, so they are in the digest and in a state transfer,
// and the replica that installs the state answers like the one that sent it.
func TestReplyTableTravelsWithTheState(t *testing.T) {
	src := newTestNode(t, "n1")
	var srcSent []addressed
	src.SetTransport(addrCapture{&srcSent})
	commitAndRun(src, ackReq(2, 2, 3), ackReq(3, 2, 1))

	plain := newTestNode(t, "n4")
	commitAndRun(plain, ackReq(2, 2, 3), ackReq(3, 3, 1))
	if src.stateDigest() == plain.stateDigest() {
		t.Error("the digest must cover the unacknowledged replies and the floor")
	}

	src.Deliver(msg.Envelope{Kind: msg.KStateReq, From: "n3", Seq: 2})
	var resp msg.Envelope
	for _, s := range srcSent {
		if s.e.Kind == msg.KStateResp {
			resp = s.e
		}
	}
	if resp.Kind != msg.KStateResp {
		t.Fatalf("no state response in %v", srcSent)
	}

	dst := newTestNode(t, "n3")
	var dstSent []addressed
	dst.SetTransport(addrCapture{&dstSent})
	dst.Deliver(resp)
	if dst.lastExec != 2 {
		t.Fatalf("lastExec = %d, want 2 after the state transfer", dst.lastExec)
	}
	if dst.stateDigest() != src.stateDigest() {
		t.Error("the installed state must hash like the sender's")
	}
	if got := ask(dst, &dstSent, 2); len(got) != 1 || got[0].Result != msg.ResultSuccess {
		t.Errorf("asked about ts=2 after the transfer, got %v; want its success", got)
	}
}
