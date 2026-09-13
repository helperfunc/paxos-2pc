package client

import (
	"testing"
	"time"

	"pbftbank/internal/keys"
	"pbftbank/internal/msg"
	"pbftbank/internal/transport"
)

// replicaSide stands in for the seven replicas: it records the requests the
// client sends and lets the test answer them one reply at a time, so that a
// reply can be held back across a flush.
type replicaSide struct {
	tr   transport.Transport
	reqs chan *msg.Request
}

func newReplicaSide(net *transport.Network) *replicaSide {
	r := &replicaSide{tr: net.Endpoint("n1"), reqs: make(chan *msg.Request, 64)}
	// Every replica endpoint funnels into the same channel; the client's first
	// attempt goes to n1 and a retransmission goes to all seven.
	for _, id := range msg.NodeIDs() {
		ep := net.Endpoint(id)
		ep.SetHandler(func(e *msg.Envelope) {
			if e.Request != nil {
				select {
				case r.reqs <- e.Request:
				default:
				}
			}
		})
	}
	return r
}

func (r *replicaSide) waitForRequest(t *testing.T) *msg.Request {
	t.Helper()
	select {
	case req := <-r.reqs:
		return req
	case <-time.After(2 * time.Second):
		t.Fatal("the client sent no request")
		return nil
	}
}

// reply builds the reply replica id would send for req.
func reply(id string, req *msg.Request, result string, balance int) *msg.Envelope {
	r := &msg.Reply{
		Epoch: req.Epoch, View: 1, Timestamp: req.Timestamp, Client: req.Client,
		From: id, Result: result, Balance: balance,
	}
	r.Sig = keys.SignAs(id, r)
	return &msg.Envelope{Kind: msg.KindReply, From: id, Reply: r}
}

func (r *replicaSide) deliver(envs ...*msg.Envelope) {
	for _, e := range envs {
		r.tr.Send(msg.ClientEndpoint, e)
	}
}

// TestStaleReplyIsDroppedAfterTheFlush holds back three of set N's replies and
// delivers them after the flush that starts set N+1. The flush restarts every
// client's timestamp counter at zero, so the new set's first request from A
// carries timestamp 1 again — exactly the value the held-back replies answer.
func TestStaleReplyIsDroppedAfterTheFlush(t *testing.T) {
	net := transport.NewNetwork()
	defer net.Close()
	rs := newReplicaSide(net)
	h := New(net.Endpoint(msg.ClientEndpoint), 30*time.Second, 4)

	// --- set N -------------------------------------------------------------
	h.Reset(false, 1)
	doneN := make(chan Outcome, 1)
	go func() { doneN <- h.Submit("A", msg.OpTransfer, "A", "B", 1) }()
	reqN := rs.waitForRequest(t)
	if reqN.Timestamp != 1 {
		t.Fatalf("set N timestamp = %d, want 1", reqN.Timestamp)
	}
	// Three replies finish the request; the other three are still in an
	// outbound queue when the set ends, and are held back here.
	rs.deliver(reply("n1", reqN, "SUCCESS", 9), reply("n2", reqN, "SUCCESS", 9), reply("n3", reqN, "SUCCESS", 9))
	if o := <-doneN; !o.OK || o.Balance != 9 {
		t.Fatalf("set N outcome = %+v, want a reply with balance 9", o)
	}
	held := []*msg.Envelope{
		reply("n4", reqN, "SUCCESS", 9),
		reply("n5", reqN, "SUCCESS", 9),
		reply("n6", reqN, "SUCCESS", 9),
	}

	// --- the flush that starts set N+1 -------------------------------------
	h.Reset(false, 2)

	// --- set N+1 -----------------------------------------------------------
	doneNext := make(chan Outcome, 1)
	go func() { doneNext <- h.Submit("A", msg.OpTransfer, "A", "C", 5) }()
	reqNext := rs.waitForRequest(t)
	if reqNext.Timestamp != 1 {
		t.Fatalf("set N+1 timestamp = %d, want 1: the flush is supposed to restart the counter", reqNext.Timestamp)
	}
	if reqNext.Digest() == reqN.Digest() {
		t.Fatal("the two sets' requests are indistinguishable")
	}

	// The held-back replies from set N arrive. They carry the timestamp the new
	// request is waiting on and answer a transfer that never happened.
	rs.deliver(held...)

	select {
	case o := <-doneNext:
		t.Fatalf("the client accepted the previous set's replies: %+v", o)
	case <-time.After(300 * time.Millisecond):
	}
	if got := h.ForeignEpochDrops(); got != len(held) {
		t.Errorf("foreign-epoch drops = %d, want %d", got, len(held))
	}

	// The new request still completes normally on its own replies.
	rs.deliver(reply("n1", reqNext, "SUCCESS", 5), reply("n2", reqNext, "SUCCESS", 5),
		reply("n3", reqNext, "SUCCESS", 5))
	o := <-doneNext
	if !o.OK || o.Balance != 5 {
		t.Fatalf("set N+1 outcome = %+v, want a reply with balance 5", o)
	}
}
