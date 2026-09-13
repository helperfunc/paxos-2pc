package client_test

import (
	"testing"
	"time"

	"paxosbank/internal/client"
	"paxosbank/internal/msg"
)

// sent is one call the client set made to the network.
type sent struct {
	node string
	env  msg.Envelope
}

// newSet builds a client set whose sends are captured on a channel. The timer
// is long enough that nothing in these tests ever expires: every request is
// finished by an explicit Deliver.
func newSet(t *testing.T, clients ...string) (*client.Set, chan sent) {
	t.Helper()
	ch := make(chan sent, 64)
	s := client.New(client.Config{
		Clients:  clients,
		Nodes:    []string{"n1", "n2", "n3", "n4", "n5"},
		Timeout:  30 * time.Second,
		MaxSends: 5,
		Send:     func(node string, e msg.Envelope) { ch <- sent{node, e} },
	})
	t.Cleanup(s.Close)
	return s, ch
}

// nextSend waits for the next transmission the client set makes.
func nextSend(t *testing.T, ch chan sent) sent {
	t.Helper()
	select {
	case s := <-ch:
		return s
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the client to send a request")
	}
	return sent{}
}

// reply answers the request captured in s, carrying ballot b.
func reply(set *client.Set, s sent, b msg.Ballot) {
	set.Deliver(msg.Envelope{
		Kind: msg.KReply, Ballot: b, TS: s.env.Req.TS,
		Client: s.env.Req.Client, Result: msg.ResultSuccess,
	})
}

// TestPerClientLeaderHint checks that each client tracks the leader on its own:
// a reply to client A moves A's hint and leaves B's alone.
func TestPerClientLeaderHint(t *testing.T) {
	s, ch := newSet(t, "A", "B")

	if got := s.Hints(); got["A"] != client.FirstLeader || got["B"] != client.FirstLeader {
		t.Fatalf("initial hints = %v, want both %s", got, client.FirstLeader)
	}

	// A's first request goes to n1, and its reply names n2 as the leader.
	doneA := s.Submit(msg.Txn{From: "A", To: "B", Amt: 1})
	first := nextSend(t, ch)
	if first.node != "n1" {
		t.Errorf("A's first request went to %s, want n1", first.node)
	}
	reply(s, first, msg.Ballot{Round: 3, Node: 2})
	if o := <-doneA; o.Result != msg.ResultSuccess {
		t.Fatalf("A's outcome = %q, want success", o.Result)
	}

	if got := s.Hints(); got["A"] != "n2" {
		t.Errorf("A's hint = %s, want n2 after a reply carrying (3,n2)", got["A"])
	} else if got["B"] != client.FirstLeader {
		t.Errorf("B's hint = %s, want n1: one client's reply must not move another's hint",
			got["B"])
	}

	// B has heard nothing, so it still addresses n1.
	doneB := s.Submit(msg.Txn{From: "B", To: "A", Amt: 1})
	bFirst := nextSend(t, ch)
	if bFirst.node != "n1" {
		t.Errorf("B's request went to %s, want n1", bFirst.node)
	}
	reply(s, bFirst, msg.Ballot{Round: 3, Node: 2})
	<-doneB

	// A's next request goes straight to the leader it learned about.
	doneA2 := s.Submit(msg.Txn{From: "A", To: "B", Amt: 1})
	second := nextSend(t, ch)
	if second.node != "n2" {
		t.Errorf("A's second request went to %s, want n2", second.node)
	}
	reply(s, second, msg.Ballot{Round: 3, Node: 2})
	<-doneA2
}

// TestHintFollowsRedirect checks that a NACK from a backup updates the hint
// without being mistaken for the reply.
func TestHintFollowsRedirect(t *testing.T) {
	s, ch := newSet(t, "A")

	done := s.Submit(msg.Txn{From: "A", To: "B", Amt: 1})
	first := nextSend(t, ch)

	// n1 is not the leader any more and says so. The client must keep waiting.
	s.Deliver(msg.Envelope{
		Kind: msg.KNack, From: "n1", High: msg.Ballot{Round: 7, Node: 4}, Client: "A",
	})
	// The inbox is one ordered channel, so by the time the reply below has
	// been consumed the redirect above has been processed too. A zero ballot
	// on the reply leaves the hint exactly where the redirect put it.
	reply(s, first, msg.Ballot{})
	if o := <-done; o.Result != msg.ResultSuccess || o.Sends != 1 {
		t.Fatalf("outcome = %+v, want one send and success: a redirect is not a reply", o)
	}
	if got := s.Hints()["A"]; got != "n4" {
		t.Errorf("hint = %s, want n4 after a redirect naming ballot (7,n4)", got)
	}

	// A redirect carrying an older ballot must not undo that.
	done2 := s.Submit(msg.Txn{From: "A", To: "B", Amt: 1})
	second := nextSend(t, ch)
	if second.node != "n4" {
		t.Errorf("request went to %s, want n4", second.node)
	}
	s.Deliver(msg.Envelope{
		Kind: msg.KNack, From: "n3", High: msg.Ballot{Round: 2, Node: 3}, Client: "A",
	})
	reply(s, second, msg.Ballot{})
	<-done2
	if got := s.Hints()["A"]; got != "n4" {
		t.Errorf("hint = %s, want n4: a stale ballot must not move the hint back", got)
	}
}
