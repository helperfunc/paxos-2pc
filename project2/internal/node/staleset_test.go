package node

import (
	"testing"

	"pbftbank/internal/keys"
	"pbftbank/internal/msg"
	"pbftbank/internal/transport"
)

// flushFor puts the replica into the state the driver's per-set flush leaves it
// in: view 1, empty log, ten units each, and the given set epoch.
func flushFor(n *Node, epoch int) {
	n.Control(msg.ControlReq{Op: msg.OpFlush, Cfg: msg.SetConfig{
		Alive: true, ReplicaTimeoutMs: 60000, Epoch: epoch,
	}})
}

// heldViewChanges builds the view-change messages a set produces while it falls
// over, signed for the given epoch. They stand in for messages that were still
// in an outbound queue, or in a TCP frame, when the set ended.
func heldViewChanges(epoch, target int, from ...string) []*msg.Envelope {
	var out []*msg.Envelope
	for _, id := range from {
		vc := &msg.ViewChange{Epoch: epoch, NewView: target, MinS: 0, From: id}
		vc.Sig = keys.SignAs(id, vc)
		out = append(out, &msg.Envelope{Kind: msg.KindViewChange, From: id, ViewChange: vc})
	}
	return out
}

// TestStaleViewChangeIsDroppedAfterTheFlush holds back the view-change messages
// of set N and delivers them after the flush that starts set N+1. n2 leads view
// 2, so a quorum of stale view-change messages is all it takes to make it build
// a NEW-VIEW and install a view the new set never asked for.
func TestStaleViewChangeIsDroppedAfterTheFlush(t *testing.T) {
	net := transport.NewNetwork()
	defer net.Close()
	n := New("n2", net.Endpoint("n2"), false)

	// --- set N: the messages are produced but held back --------------------
	flushFor(n, 1)
	held := heldViewChanges(1, 2, "n1", "n3", "n4", "n5", "n6")

	// --- the flush that starts set N+1 -------------------------------------
	flushFor(n, 2)

	// --- set N+1: the held-back messages finally arrive --------------------
	for _, e := range held {
		n.Deliver(e)
	}

	n.mu.Lock()
	view, changing, nvSent, foreign := n.view, n.viewChanging, n.stats.NewViewsSent, n.stats.ForeignEpoch
	rounds := len(n.vcRounds)
	n.mu.Unlock()

	if view != 1 {
		t.Errorf("view = %d, want 1: view-change messages from the previous set moved the replica", view)
	}
	if changing {
		t.Error("the replica started a view change on the strength of the previous set's messages")
	}
	if nvSent != 0 {
		t.Errorf("new-views-sent = %d, want 0", nvSent)
	}
	if rounds != 0 {
		t.Errorf("view-change rounds = %d, want 0", rounds)
	}
	if foreign != len(held) {
		t.Errorf("foreign-epoch drops = %d, want %d", foreign, len(held))
	}
}

// TestStalePrePrepareIsDroppedAfterTheFlush delivers a pre-prepare from the
// previous set after the flush. Its view is 1 and the new set is in view 1 too,
// so nothing in the normal-case checks tells the two apart: without the epoch
// it occupies sequence number 1 of the new set.
func TestStalePrePrepareIsDroppedAfterTheFlush(t *testing.T) {
	net := transport.NewNetwork()
	defer net.Close()
	n := New("n2", net.Endpoint("n2"), false)

	flushFor(n, 1)
	old := transferRequestIn(1, "A", "A", "B", 3, 1)
	held := &msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: prePrepareIn(1, "n1", 1, 1, old)}

	flushFor(n, 2)
	n.Deliver(held)

	if statusOf(n, 1) != StatusNone {
		t.Errorf("status of seq 1 = %s, want X: the previous set's pre-prepare took the slot",
			statusOf(n, 1))
	}
	n.mu.Lock()
	pending, foreign := len(n.pending), n.stats.ForeignEpoch
	n.mu.Unlock()
	if pending != 0 {
		t.Errorf("pending = %d, want 0: the previous set's request is waiting on the new set's timer", pending)
	}
	if foreign != 1 {
		t.Errorf("foreign-epoch drops = %d, want 1", foreign)
	}
}

// TestCurrentEpochMessagesStillWork is the other half of the check above: the
// same exchange within one set must be unaffected.
func TestCurrentEpochMessagesStillWork(t *testing.T) {
	net := transport.NewNetwork()
	defer net.Close()
	n := New("n2", net.Endpoint("n2"), false)
	flushFor(n, 2)

	req := transferRequestIn(2, "A", "A", "B", 3, 1)
	pp := prePrepareIn(2, "n1", 1, 1, req)
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp})
	n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: prepareCert("n1", pp, quorumIDs()...)})
	n.Deliver(&msg.Envelope{Kind: msg.KindCommitCert,
		CommitCert: commitCertIn(2, "n1", 1, 1, pp.Digest, quorumIDs()...)})

	if statusOf(n, 1) != StatusE {
		t.Fatalf("status = %s, want E", statusOf(n, 1))
	}
	if balanceOf(n, "A") != 7 || balanceOf(n, "B") != 13 {
		t.Fatalf("A=%d B=%d, want 7 and 13", balanceOf(n, "A"), balanceOf(n, "B"))
	}
	n.mu.Lock()
	foreign := n.stats.ForeignEpoch
	n.mu.Unlock()
	if foreign != 0 {
		t.Errorf("foreign-epoch drops = %d, want 0", foreign)
	}
}
