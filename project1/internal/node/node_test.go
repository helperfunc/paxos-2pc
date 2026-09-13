package node

import (
	"testing"

	"paxosbank/internal/msg"
)

var testClients = []string{"A", "B", "C", "D", "E"}

func newTestNode(t *testing.T, id string) *Node {
	t.Helper()
	return New(Config{
		ID:      id,
		Peers:   []string{"n1", "n2", "n3", "n4", "n5"},
		Clients: testClients,
	})
}

func req(client string, ts int64, from, to string, amt int) msg.Request {
	return msg.Request{Client: client, TS: ts, Txn: msg.Txn{From: from, To: to, Amt: amt}}
}

// TestNewViewFillsGapsWithNoOps reproduces the worked example in the spec:
// promises carrying {((1,2),1,(A,B,10)), ((1,2),3,(D,B,4))} must produce a
// new-view with (A,B,10) at 1, a no-op at 2 and (D,B,4) at 3, all re-stamped
// with the new leader's ballot.
func TestNewViewFillsGapsWithNoOps(t *testing.T) {
	n := newTestNode(t, "n3")
	old := msg.Ballot{Round: 1, Node: 2}
	promise := []msg.LogEntry{
		{Ballot: old, Seq: 1, Req: req("A", 1, "A", "B", 10)},
		{Ballot: old, Seq: 3, Req: req("D", 2, "D", "B", 4)},
	}
	n.electB = msg.Ballot{Round: 2, Node: 3}
	n.electing = true
	n.acks = map[string]ackInfo{
		"n1": {entries: promise},
		"n2": {entries: promise},
		"n3": {entries: promise},
	}
	n.becomeLeader()

	if len(n.views) != 1 {
		t.Fatalf("got %d recorded new-views, want 1", len(n.views))
	}
	v := n.views[0]
	if v.Ballot != (msg.Ballot{Round: 2, Node: 3}) {
		t.Errorf("new-view ballot = %s, want (2,n3)", v.Ballot)
	}
	if len(v.Entries) != 3 {
		t.Fatalf("new-view has %d entries, want 3: %v", len(v.Entries), v.Entries)
	}
	want := []msg.Request{
		req("A", 1, "A", "B", 10),
		{NoOp: true},
		req("D", 2, "D", "B", 4),
	}
	for i, e := range v.Entries {
		if e.Seq != i+1 {
			t.Errorf("entry %d has seq %d", i, e.Seq)
		}
		if e.Ballot != (msg.Ballot{Round: 2, Node: 3}) {
			t.Errorf("entry %d ballot = %s, want the new leader's ballot", i, e.Ballot)
		}
		if e.Req.NoOp != want[i].NoOp || e.Req.Txn != want[i].Txn {
			t.Errorf("entry %d = %v, want %v", i, e.Req, want[i])
		}
	}
	if n.nextSeq != 4 {
		t.Errorf("nextSeq = %d, want 4", n.nextSeq)
	}
	if !n.isLeader {
		t.Error("the node should be the leader after becomeLeader")
	}
}

// TestNewViewPrefersHighestBallot checks that when two nodes report different
// values for the same sequence number, the one accepted under the higher
// ballot wins.
func TestNewViewPrefersHighestBallot(t *testing.T) {
	n := newTestNode(t, "n5")
	lo := msg.Ballot{Round: 1, Node: 2}
	hi := msg.Ballot{Round: 3, Node: 4}
	n.electB = msg.Ballot{Round: 4, Node: 5}
	n.electing = true
	n.acks = map[string]ackInfo{
		"n1": {entries: []msg.LogEntry{{Ballot: lo, Seq: 1, Req: req("A", 1, "A", "B", 1)}}},
		"n2": {entries: []msg.LogEntry{{Ballot: hi, Seq: 1, Req: req("C", 2, "C", "D", 7)}}},
		"n5": {},
	}
	n.becomeLeader()
	got := n.views[0].Entries[0].Req
	if got.Client != "C" || got.Txn.Amt != 7 {
		t.Errorf("new-view chose %v, want the value accepted under the higher ballot", got)
	}
}

// TestExactlyOnce checks that a request committed at two different sequence
// numbers - which happens when a new leader re-proposes a request that was
// also recovered into its new-view - is applied to the datastore only once.
func TestExactlyOnce(t *testing.T) {
	n := newTestNode(t, "n1")
	b := msg.Ballot{Round: 1, Node: 1}
	r := req("A", 1, "A", "B", 4)
	n.commitValue(b, 1, r)
	n.commitValue(b, 2, r) // the same client request again
	n.tryExecute()

	if n.balances["A"] != 6 || n.balances["B"] != 14 {
		t.Errorf("balances = A:%d B:%d, want A:6 B:14", n.balances["A"], n.balances["B"])
	}
	if n.lastExec != 2 {
		t.Errorf("lastExec = %d, want 2", n.lastExec)
	}
	if n.log[2].Result != msg.ResultSuccess {
		t.Errorf("seq 2 result = %q, want the stored reply %q", n.log[2].Result, msg.ResultSuccess)
	}
}

// TestOldTimestampAnsweredFromReplyTable checks the exactly-once rule on the
// receive path: a request whose timestamp is not newer than the last reply is
// answered from the table and never proposed.
func TestOldTimestampAnsweredFromReplyTable(t *testing.T) {
	n := newTestNode(t, "n1")
	n.isLeader = true
	n.view = msg.Ballot{Round: 1, Node: 1}
	b := n.view
	n.commitValue(b, 1, req("A", 5, "A", "B", 3))
	n.tryExecute()

	before := n.nextSeq
	n.Deliver(msg.Envelope{Kind: msg.KRequest, From: msg.ClientID, Req: req("A", 5, "A", "B", 3)})
	if n.nextSeq != before {
		t.Error("a duplicate request must not be proposed again")
	}
	if n.balances["A"] != 7 {
		t.Errorf("balance A = %d, want 7 (applied exactly once)", n.balances["A"])
	}
	// A newer timestamp from the same client is proposed normally.
	n.Deliver(msg.Envelope{Kind: msg.KRequest, From: msg.ClientID, Req: req("A", 6, "A", "B", 1)})
	if n.nextSeq != before+1 {
		t.Errorf("nextSeq = %d, want %d: a fresh request should get a sequence number",
			n.nextSeq, before+1)
	}
}

// TestInsufficientBalanceFails checks the banking semantics.
func TestInsufficientBalanceFails(t *testing.T) {
	n := newTestNode(t, "n1")
	b := msg.Ballot{Round: 1, Node: 1}
	n.commitValue(b, 1, req("A", 1, "A", "B", 11))
	n.tryExecute()
	if n.log[1].Result != msg.ResultFailed {
		t.Errorf("result = %q, want %q", n.log[1].Result, msg.ResultFailed)
	}
	if n.balances["A"] != 10 || n.balances["B"] != 10 {
		t.Errorf("a failed transfer must not move money: A:%d B:%d", n.balances["A"], n.balances["B"])
	}
}

// TestNoOpExecutesWithoutEffect checks that the filler value is executed like
// any other instance but leaves the state alone.
func TestNoOpExecutesWithoutEffect(t *testing.T) {
	n := newTestNode(t, "n1")
	b := msg.Ballot{Round: 1, Node: 1}
	n.commitValue(b, 1, msg.Request{NoOp: true})
	n.commitValue(b, 2, req("A", 1, "A", "B", 2))
	n.tryExecute()
	if n.lastExec != 2 {
		t.Fatalf("lastExec = %d, want 2", n.lastExec)
	}
	if n.log[1].Status() != msg.StatusExecuted || n.log[1].Result != msg.ResultNoOp {
		t.Errorf("no-op instance = %s/%s", n.log[1].Status(), n.log[1].Result)
	}
	if n.balances["A"] != 8 || n.balances["B"] != 12 {
		t.Errorf("balances = A:%d B:%d, want A:8 B:12", n.balances["A"], n.balances["B"])
	}
}

// TestExecutionWaitsForLowerSequences checks that a committed instance is only
// executed once every lower sequence number has been executed.
func TestExecutionWaitsForLowerSequences(t *testing.T) {
	n := newTestNode(t, "n1")
	b := msg.Ballot{Round: 1, Node: 1}
	n.commitValue(b, 2, req("A", 1, "A", "B", 2))
	n.tryExecute()
	if n.lastExec != 0 {
		t.Fatalf("lastExec = %d, want 0 while seq 1 is missing", n.lastExec)
	}
	if n.log[2].Status() != msg.StatusCommitted {
		t.Errorf("seq 2 status = %s, want C", n.log[2].Status())
	}
	n.commitValue(b, 1, req("C", 1, "C", "D", 1))
	n.tryExecute()
	if n.lastExec != 2 {
		t.Errorf("lastExec = %d, want 2 once the gap is filled", n.lastExec)
	}
}

// TestStaleAcceptIsNacked checks that a leader from an old view is told about
// the higher ballot instead of being obeyed.
func TestStaleAcceptIsNacked(t *testing.T) {
	n := newTestNode(t, "n2")
	var sent []msg.Envelope
	n.SetTransport(captureTransport{&sent})
	n.promised = msg.Ballot{Round: 5, Node: 3}

	n.Deliver(msg.Envelope{
		Kind: msg.KAccept, From: "n1", Ballot: msg.Ballot{Round: 4, Node: 1},
		Seq: 1, Req: req("A", 1, "A", "B", 1),
	})
	if got := n.SeqStatus(1); got != msg.StatusNone {
		t.Errorf("a stale accept must not be accepted; status = %s", got)
	}
	if len(sent) != 1 || sent[0].Kind != msg.KNack {
		t.Fatalf("expected one NACK, got %v", sent)
	}
	if sent[0].High != (msg.Ballot{Round: 5, Node: 3}) {
		t.Errorf("NACK carried %s, want (5,n3)", sent[0].High)
	}
}

// TestIdlePromiseAndDefend checks the prepare-acceptance rule: an idle node
// promises immediately, while a node with an outstanding request buffers the
// prepare until its own timer expires.
func TestIdlePromiseAndDefend(t *testing.T) {
	idle := newTestNode(t, "n2")
	var sent []msg.Envelope
	idle.SetTransport(captureTransport{&sent})
	idle.Deliver(msg.Envelope{Kind: msg.KPrepare, From: "n3", Ballot: msg.Ballot{Round: 1, Node: 3}})
	if len(sent) != 1 || sent[0].Kind != msg.KAck {
		t.Fatalf("an idle node should promise immediately, got %v", sent)
	}

	busy := newTestNode(t, "n4")
	var sent2 []msg.Envelope
	busy.SetTransport(captureTransport{&sent2})
	busy.view = msg.Ballot{Round: 1, Node: 1}
	busy.leader = "n1"
	busy.Deliver(msg.Envelope{Kind: msg.KRequest, From: msg.ClientID, Req: req("A", 1, "A", "B", 1)})
	sent2 = nil
	busy.Deliver(msg.Envelope{Kind: msg.KPrepare, From: "n3", Ballot: msg.Ballot{Round: 2, Node: 3}})
	for _, e := range sent2 {
		if e.Kind == msg.KAck {
			t.Fatal("a node defending a live leader should buffer the prepare, not promise")
		}
	}
	if len(busy.bufPrepare) != 1 {
		t.Fatalf("expected the prepare to be buffered, got %d", len(busy.bufPrepare))
	}
	// Once its timer expires the node stops defending and answers the highest
	// buffered prepare.
	busy.mu.Lock()
	busy.onTimerExpired(busy.deadline)
	busy.mu.Unlock()
	found := false
	for _, e := range sent2 {
		if e.Kind == msg.KAck && e.Ballot == (msg.Ballot{Round: 2, Node: 3}) {
			found = true
		}
	}
	if !found {
		t.Errorf("expected an ACK for the buffered prepare, got %v", sent2)
	}
}

// TestBackupRedirectsTheClient checks the hint-repair path: a backup handed a
// request straight from a client relays it to the leader and tells the client
// which view it is in, so that client's next request skips the extra hop.
func TestBackupRedirectsTheClient(t *testing.T) {
	n := newTestNode(t, "n3")
	var sent []addressed
	n.SetTransport(addrCapture{&sent})
	n.view = msg.Ballot{Round: 4, Node: 2}
	n.leader = "n2"

	n.Deliver(msg.Envelope{Kind: msg.KRequest, From: msg.ClientID, Req: req("A", 1, "A", "B", 1)})

	var relayed, redirect *addressed
	for i := range sent {
		switch {
		case sent[i].to == "n2" && sent[i].e.Kind == msg.KRequest:
			relayed = &sent[i]
		case sent[i].to == msg.ClientID && sent[i].e.Kind == msg.KNack:
			redirect = &sent[i]
		}
	}
	if relayed == nil {
		t.Errorf("the request should still be relayed to the leader, got %v", sent)
	}
	if redirect == nil {
		t.Fatalf("the client should be redirected to the leader, got %v", sent)
	}
	if redirect.e.High != (msg.Ballot{Round: 4, Node: 2}) {
		t.Errorf("redirect carried %s, want the current view (4,n2)", redirect.e.High)
	}
	if redirect.e.Client != "A" {
		t.Errorf("redirect addressed client %q, want A", redirect.e.Client)
	}

	// A request relayed by a peer is not redirected: that client never
	// addressed this node, so its hint is not the one that is stale.
	sent = nil
	n.Deliver(msg.Envelope{Kind: msg.KRequest, From: "n4", Req: req("B", 1, "B", "C", 1)})
	for _, s := range sent {
		if s.e.Kind == msg.KNack {
			t.Errorf("a relayed request must not produce a client redirect, got %v", sent)
		}
	}
}

type captureTransport struct{ out *[]msg.Envelope }

func (c captureTransport) Send(_ string, e msg.Envelope) { *c.out = append(*c.out, e) }
func (c captureTransport) Close() error                  { return nil }

// addressed is one send, with the destination the plain captureTransport
// throws away.
type addressed struct {
	to string
	e  msg.Envelope
}

type addrCapture struct{ out *[]addressed }

func (c addrCapture) Send(to string, e msg.Envelope) { *c.out = append(*c.out, addressed{to, e}) }
func (c addrCapture) Close() error                   { return nil }
