package node

import (
	"strings"
	"testing"

	"paxosbank/internal/msg"
)

func newTestNodeWithPeriod(t *testing.T, id string, period int) *Node {
	t.Helper()
	return New(Config{
		ID:               id,
		Peers:            []string{"n1", "n2", "n3", "n4", "n5"},
		Clients:          testClients,
		CheckpointPeriod: period,
	})
}

// TestStateDigestCoversTheWholeState checks that the checkpoint digest agrees
// between two replicas that executed the same log, and that it changes if
// either half of the state - the datastore or the last-reply table - differs.
func TestStateDigestCoversTheWholeState(t *testing.T) {
	a := newTestNode(t, "n1")
	b := newTestNode(t, "n2")
	bal := msg.Ballot{Round: 1, Node: 1}
	for i, r := range []msg.Request{req("A", 1, "A", "B", 2), req("B", 2, "B", "C", 1)} {
		a.commitValue(bal, i+1, r)
		b.commitValue(bal, i+1, r)
	}
	a.tryExecute()
	b.tryExecute()
	if a.stateDigest() != b.stateDigest() {
		t.Fatalf("two replicas with the same state disagree: %s vs %s",
			a.stateDigest(), b.stateDigest())
	}
	if len(a.stateDigest()) != 64 {
		t.Errorf("digest = %q, want a 64 character SHA-256 hex string", a.stateDigest())
	}

	b.balances["A"]++
	if a.stateDigest() == b.stateDigest() {
		t.Error("the digest must cover the datastore")
	}
	b.balances["A"]--
	b.lastRep["A"] = msg.Envelope{Kind: msg.KReply, Client: "A", TS: 99, Result: msg.ResultSuccess}
	if a.stateDigest() == b.stateDigest() {
		t.Error("the digest must cover the last-reply table")
	}
}

// TestLeaderCheckpointsAndDiscards checks the leader side: after a whole
// period of executed requests it broadcasts <CHECKPOINT, n, d>, and installing
// its own checkpoint discards the log entries the checkpoint covers while
// PrintStatus still reports them as executed.
func TestLeaderCheckpointsAndDiscards(t *testing.T) {
	n := newTestNodeWithPeriod(t, "n1", 2)
	var sent []msg.Envelope
	n.SetTransport(captureTransport{&sent})
	n.isLeader = true
	n.view = msg.Ballot{Round: 1, Node: 1}
	n.commitValue(n.view, 1, req("A", 1, "A", "B", 1))
	n.commitValue(n.view, 2, req("B", 2, "B", "C", 1))
	n.tryExecute()

	if n.chkSeq != 2 {
		t.Fatalf("checkpoint sequence = %d, want 2", n.chkSeq)
	}
	var cp *msg.Envelope
	for i := range sent {
		if sent[i].Kind == msg.KCheckpoint {
			cp = &sent[i]
		}
	}
	if cp == nil {
		t.Fatalf("no CHECKPOINT was broadcast, got %v", sent)
	}
	if cp.Seq != 2 || cp.Digest != n.chkDigest {
		t.Errorf("CHECKPOINT = %+v, want seq 2 and digest %s", cp, n.chkDigest)
	}
	if len(n.log) != 0 {
		t.Errorf("log still holds %d entries at or below the checkpoint", len(n.log))
	}
	if got := n.SeqStatus(1); got != msg.StatusExecuted {
		t.Errorf("status of a checkpointed sequence number = %s, want E", got)
	}
	if len(n.Checkpoints()) != 1 || n.Checkpoints()[0].How != "made" {
		t.Errorf("checkpoint record = %v", n.Checkpoints())
	}
	// A third request checkpoints again only after another full period.
	n.commitValue(n.view, 3, req("C", 3, "C", "D", 1))
	n.tryExecute()
	if n.chkSeq != 2 {
		t.Errorf("checkpoint sequence = %d after one more request, want it to wait for 4", n.chkSeq)
	}
}

// TestCheckpointDigestMismatchRequestsState checks the verification path: a
// checkpoint for a sequence number this replica has executed, but with a
// digest that does not match its own state, is not installed - the replica
// asks for a state transfer instead.
func TestCheckpointDigestMismatchRequestsState(t *testing.T) {
	n := newTestNode(t, "n2")
	var sent []addressed
	n.SetTransport(addrCapture{&sent})
	b := msg.Ballot{Round: 1, Node: 1}
	n.commitValue(b, 1, req("A", 1, "A", "B", 1))
	n.tryExecute()

	n.Deliver(msg.Envelope{
		Kind: msg.KCheckpoint, From: "n1", Seq: 1,
		Digest: strings.Repeat("f", 64),
	})
	if n.chkSeq != 0 {
		t.Errorf("a checkpoint whose digest does not match must not be installed")
	}
	if !hasStateRequest(sent, "n1", 1) {
		t.Errorf("expected a STATE-REQUEST for seq 1 to n1, got %v", sent)
	}

	// The matching digest is installed.
	sent = nil
	n.Deliver(msg.Envelope{Kind: msg.KCheckpoint, From: "n1", Seq: 1, Digest: n.stateDigest()})
	if n.chkSeq != 1 {
		t.Errorf("checkpoint sequence = %d, want 1 once the digest matches", n.chkSeq)
	}
	if n.Checkpoints()[len(n.Checkpoints())-1].How != "verified" {
		t.Errorf("checkpoint record = %v, want it marked verified", n.Checkpoints())
	}
}

// TestStateTransferCatchesUp checks the other side of a checkpoint: a replica
// that is behind the checkpoint fetches the state instead of the log, installs
// it and continues from n+1.
func TestStateTransferCatchesUp(t *testing.T) {
	n := newTestNode(t, "n3")
	var sent []addressed
	n.SetTransport(addrCapture{&sent})

	n.Deliver(msg.Envelope{Kind: msg.KCheckpoint, From: "n1", Seq: 4, Digest: "d4"})
	if !hasStateRequest(sent, "n1", 4) {
		t.Fatalf("a replica behind the checkpoint must ask for the state, got %v", sent)
	}
	if n.chkSeq != 0 || n.lastExec != 0 {
		t.Fatalf("nothing may be installed before the state arrives (chk=%d lastExec=%d)",
			n.chkSeq, n.lastExec)
	}

	n.Deliver(msg.Envelope{
		Kind: msg.KStateResp, From: "n1", Seq: 4, Digest: "d4",
		Balances: map[string]int{"A": 6, "B": 14, "C": 10, "D": 10, "E": 10},
		Replies: []msg.ReplyRecord{
			{Client: "A", TS: 2, Result: msg.ResultSuccess},
			{Client: "B", TS: 3, Result: msg.ResultFailed},
		},
	})
	if n.lastExec != 4 {
		t.Errorf("lastExec = %d, want 4 after installing the state", n.lastExec)
	}
	if n.chkSeq != 4 {
		t.Errorf("checkpoint sequence = %d, want 4", n.chkSeq)
	}
	if n.balances["A"] != 6 || n.balances["B"] != 14 {
		t.Errorf("balances = %v, want the transferred state", n.balances)
	}
	if n.lastRep["A"].TS != 2 || n.lastRep["B"].Result != msg.ResultFailed {
		t.Errorf("last-reply table = %v, want the transferred one", n.lastRep)
	}
	// It continues from n+1: the next committed instance executes.
	n.commitValue(msg.Ballot{Round: 1, Node: 1}, 5, req("C", 9, "C", "D", 2))
	n.tryExecute()
	if n.lastExec != 5 || n.balances["C"] != 8 {
		t.Errorf("lastExec = %d, C = %d; want the replica to carry on from the checkpoint",
			n.lastExec, n.balances["C"])
	}
}

// TestServesStateAndRedirectsOldSyncs checks the serving side: a replica that
// has executed far enough answers a STATE-REQUEST with its state, and answers
// a SYNC for instances it has checkpointed away with the checkpoint, so that
// the node behind fetches the state rather than the log.
func TestServesStateAndRedirectsOldSyncs(t *testing.T) {
	n := newTestNodeWithPeriod(t, "n1", 2)
	var sent []addressed
	n.SetTransport(addrCapture{&sent})
	n.isLeader = true
	n.view = msg.Ballot{Round: 1, Node: 1}
	n.commitValue(n.view, 1, req("A", 1, "A", "B", 1))
	n.commitValue(n.view, 2, req("B", 2, "B", "C", 1))
	n.tryExecute()
	sent = nil

	n.Deliver(msg.Envelope{Kind: msg.KStateReq, From: "n4", Seq: 2})
	var resp *msg.Envelope
	for i := range sent {
		if sent[i].e.Kind == msg.KStateResp && sent[i].to == "n4" {
			resp = &sent[i].e
		}
	}
	if resp == nil {
		t.Fatalf("expected a STATE-RESPONSE to n4, got %v", sent)
	}
	if resp.Seq != 2 || resp.Balances["A"] != 9 || len(resp.Replies) != 2 {
		t.Errorf("STATE-RESPONSE = %+v, want the state at seq 2", resp)
	}

	sent = nil
	n.Deliver(msg.Envelope{Kind: msg.KSync, From: "n4", FromSeq: 1})
	found := false
	for _, s := range sent {
		if s.e.Kind == msg.KCheckpoint && s.e.Seq == 2 {
			found = true
		}
		if s.e.Kind == msg.KSyncResp {
			t.Errorf("a SYNC below the checkpoint cannot be served from the log: %v", s.e)
		}
	}
	if !found {
		t.Errorf("expected the checkpoint to be offered instead, got %v", sent)
	}
}

// TestNewViewStartsAboveTheCheckpoint checks the election side: promises carry
// the sender's checkpoint, the new leader takes the highest one in its quorum,
// builds the new-view only above it, and fetches that state itself if it is
// behind.
func TestNewViewStartsAboveTheCheckpoint(t *testing.T) {
	n := newTestNode(t, "n3")
	var sent []addressed
	n.SetTransport(addrCapture{&sent})
	old := msg.Ballot{Round: 1, Node: 2}
	n.electB = msg.Ballot{Round: 2, Node: 3}
	n.electing = true
	n.acks = map[string]ackInfo{
		"n1": {entries: []msg.LogEntry{{Ballot: old, Seq: 6, Req: req("A", 1, "A", "B", 1)}}, chk: 5},
		"n2": {chk: 5},
		"n3": {chk: 0},
	}
	n.becomeLeader()

	if len(n.views) != 1 {
		t.Fatalf("got %d new-views, want 1", len(n.views))
	}
	v := n.views[0]
	if len(v.Entries) != 1 || v.Entries[0].Seq != 6 {
		t.Fatalf("new-view entries = %v, want just sequence number 6", v.Entries)
	}
	if v.ChkSeq != 5 {
		t.Errorf("new-view checkpoint = %d, want 5", v.ChkSeq)
	}
	if n.nextSeq != 7 {
		t.Errorf("nextSeq = %d, want 7", n.nextSeq)
	}
	if !hasStateRequestAny(sent, 5) {
		t.Errorf("the new leader is behind the quorum's checkpoint and must fetch it, got %v", sent)
	}
	for _, s := range sent {
		if s.e.Kind == msg.KNewView && s.e.ChkSeq != 5 {
			t.Errorf("the NEW-VIEW must carry the checkpoint, got %+v", s.e)
		}
	}
}

func hasStateRequest(sent []addressed, to string, seq int) bool {
	for _, s := range sent {
		if s.to == to && s.e.Kind == msg.KStateReq && s.e.Seq == seq {
			return true
		}
	}
	return false
}

func hasStateRequestAny(sent []addressed, seq int) bool {
	for _, s := range sent {
		if s.e.Kind == msg.KStateReq && s.e.Seq == seq {
			return true
		}
	}
	return false
}
