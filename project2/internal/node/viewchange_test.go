package node

import (
	"testing"
	"time"

	"pbftbank/internal/keys"
	"pbftbank/internal/msg"
	"pbftbank/internal/transport"
)

// newView builds a NEW-VIEW for view that a replica will accept: a quorum of
// view-change messages carrying P, and the O set recomputed from them.
func newView(view int, leader string, P []*msg.Prepared) *msg.NewView {
	var V []*msg.ViewChange
	for _, id := range quorumIDs() {
		vc := &msg.ViewChange{NewView: view, From: id}
		if id == "n5" {
			vc.P = P
		}
		vc.Sig = keys.SignAs(id, vc)
		V = append(V, vc)
	}
	nv := &msg.NewView{View: view, V: V, From: leader,
		O: buildO(0, view, V, leader, func(m msg.Signable) []byte { return keys.SignAs(leader, m) })}
	nv.Sig = keys.SignAs(leader, nv)
	return nv
}

// TestPreparedCertificateSurvivesAViewChange is the regression test for the
// view-change storm. A replica prepares seq 1 in view 1, then enters view 2,
// which re-proposes the same slot and puts the status back to PP. If the
// replica now has to call a third view change before it has prepared the slot
// again, the certificate from view 1 must still be in the P set it sends.
// Losing it is how a second round comes up with an empty O set and discards
// everything the first round had already agreed on -- and it is a safety hole
// as well, because the new leader is then free to put a no-op where a quorum
// had prepared a request.
func TestPreparedCertificateSurvivesAViewChange(t *testing.T) {
	n, net := newLiveNode(t, "n3")
	req := transferRequest("A", "A", "B", 1, 1)
	pp := prePrepare("n1", 1, 1, req)
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp})
	n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: prepareCert("n1", pp, quorumIDs()...)})
	if got := statusOf(n, 1); got != StatusP {
		t.Fatalf("status = %s after a prepare certificate, want P", got)
	}

	n.mu.Lock()
	P := n.preparedSetLocked(0)
	n.mu.Unlock()
	if len(P) != 1 || P[0].Seq != 1 || P[0].View != 1 || P[0].Digest != req.Digest() {
		t.Fatalf("P after preparing in view 1 = %+v", P)
	}

	// View 2 re-proposes seq 1. The replica votes again but nothing makes it
	// prepared in view 2, so its status drops back to PP.
	n.Deliver(&msg.Envelope{Kind: msg.KindNewView, NewView: newView(2, "n2", P)})
	n.mu.Lock()
	view, status := n.view, n.log[1].status
	P2 := n.preparedSetLocked(0)
	n.mu.Unlock()
	if view != 2 {
		t.Fatalf("view = %d, want 2", view)
	}
	if status != StatusPP {
		t.Fatalf("status = %s after view 2 re-proposed seq 1, want PP", status)
	}
	if len(P2) != 1 || P2[0].Seq != 1 || P2[0].View != 1 || P2[0].Digest != req.Digest() {
		t.Fatalf("the certificate prepared in view 1 is missing from the P set of the next "+
			"view change: %+v", P2)
	}
	if len(P2[0].Prepares) < msg.Quorum || P2[0].PrePrep == nil {
		t.Fatalf("the retained certificate is not a proof: %+v", P2[0])
	}
	_ = net
}

// TestExecutingRestartsTheViewChangeTimer pins PBFT's timer rule: the timer is
// for the earliest request the replica is waiting to execute, so executing one
// while others are still pending restarts it. Before this, the timer was armed
// once when the pending set became non-empty and ran to expiry however much
// progress the leader made, which is what deposed a healthy leader in the
// middle of set 10's burst.
func TestExecutingRestartsTheViewChangeTimer(t *testing.T) {
	net := transport.NewNetwork()
	defer net.Close()
	n := New("n3", net.Endpoint("n3"), false)
	n.Control(msg.ControlReq{Op: msg.OpFlush, Cfg: msg.SetConfig{Alive: true, ReplicaTimeoutMs: 400}})

	first := transferRequest("A", "A", "B", 1, 1)
	second := transferRequest("C", "C", "D", 1, 1)
	pp1 := prePrepare("n1", 1, 1, first)
	pp2 := prePrepare("n1", 1, 2, second)
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp1})
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp2})

	// Keep executing seq 1 just before the timer would expire. The replica is
	// still waiting for seq 2 the whole time, so under the old rule the timer
	// would fire regardless; under PBFT's it is restarted by the execution.
	time.Sleep(300 * time.Millisecond)
	n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: prepareCert("n1", pp1, quorumIDs()...)})
	n.Deliver(&msg.Envelope{Kind: msg.KindCommitCert,
		CommitCert: commitCert("n1", 1, 1, pp1.Digest, quorumIDs()...)})
	if got := statusOf(n, 1); got != StatusE {
		t.Fatalf("seq 1 status = %s, want E", got)
	}
	time.Sleep(250 * time.Millisecond) // 550ms after the first request arrived

	n.mu.Lock()
	sent, view := n.stats.ViewChangesSent, n.view
	n.mu.Unlock()
	if sent != 0 {
		t.Fatalf("the replica called a view change (view %d) although the leader executed a "+
			"request inside every timeout", view)
	}

	// And the timer still works: stop executing and it fires.
	time.Sleep(600 * time.Millisecond)
	n.mu.Lock()
	sent = n.stats.ViewChangesSent
	n.mu.Unlock()
	if sent == 0 {
		t.Fatal("the timer never fired even though seq 2 stayed pending")
	}
}

// TestTheBackOffSurvivesAnInstalledView is the other half of the storm. Every
// round of the storm did install its view, so clearing the back-off on
// installation kept the timeout at its shortest value round after round. The
// back-off may only be cleared by an execution.
func TestTheBackOffSurvivesAnInstalledView(t *testing.T) {
	n, _ := newLiveNode(t, "n3")
	req := transferRequest("A", "A", "B", 1, 1)
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: prePrepare("n1", 1, 1, req)})

	n.mu.Lock()
	n.beginViewChange(2)
	n.mu.Unlock()
	// Joining a target does not increase the timeout. A quorum must first
	// join that round and its interval must expire.
	for _, id := range []string{"n1", "n2", "n4", "n5"} {
		vc := &msg.ViewChange{NewView: 2, From: id}
		vc.Sig = keys.SignAs(id, vc)
		n.Deliver(&msg.Envelope{Kind: msg.KindViewChange, ViewChange: vc})
	}
	n.mu.Lock()
	epoch, gen := n.epoch, n.timerGen
	n.mu.Unlock()
	n.onTimeout(epoch, gen)
	n.mu.Lock()
	consecutive := n.consecutive
	n.mu.Unlock()
	if consecutive != 1 {
		t.Fatalf("consecutive = %d after one view-change round, want 1", consecutive)
	}

	n.Deliver(&msg.Envelope{Kind: msg.KindNewView, NewView: newView(3, "n3", nil)})
	n.mu.Lock()
	view, consecutive := n.view, n.consecutive
	n.mu.Unlock()
	if view != 3 {
		t.Fatalf("view = %d, want 3", view)
	}
	if consecutive != 1 {
		t.Fatalf("consecutive = %d: installing a view that has executed nothing cleared the "+
			"back-off, so the next round gets the same short timeout again", consecutive)
	}

	// Executing something in the new view is the evidence that clears it.
	pp := prePrepare("n3", 3, 1, req)
	n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: prepareCert("n3", pp, quorumIDs()...)})
	n.Deliver(&msg.Envelope{Kind: msg.KindCommitCert,
		CommitCert: commitCert("n3", 3, 1, pp.Digest, quorumIDs()...)})
	n.mu.Lock()
	status, consecutive := n.log[1].status, n.consecutive
	n.mu.Unlock()
	if status != StatusE {
		t.Fatalf("seq 1 status = %s, want E", status)
	}
	if consecutive != 0 {
		t.Fatalf("consecutive = %d after the new view executed a request, want 0", consecutive)
	}
}

// TestAStaleTimestampDoesNotStrandTheRequest covers the pending-set leak: an
// instance whose request the replica refuses to execute because the client has
// already moved past it still has to leave the pending set. Leaving it there
// keeps the view-change timer running for a request that can never complete,
// which is an endless supply of view changes.
func TestAStaleTimestampDoesNotStrandTheRequest(t *testing.T) {
	n, _ := newLiveNode(t, "n3")
	newer := transferRequest("A", "A", "B", 1, 2)
	older := transferRequest("A", "A", "B", 1, 1)

	for seq, req := range map[int]*msg.Request{1: newer, 2: older} {
		pp := prePrepare("n1", 1, seq, req)
		n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp})
		n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: prepareCert("n1", pp, quorumIDs()...)})
		n.Deliver(&msg.Envelope{Kind: msg.KindCommitCert,
			CommitCert: commitCert("n1", 1, seq, pp.Digest, quorumIDs()...)})
	}
	if got := statusOf(n, 2); got != StatusE {
		t.Fatalf("seq 2 status = %s, want E", got)
	}
	n.mu.Lock()
	pending := len(n.pending)
	n.mu.Unlock()
	if pending != 0 {
		t.Fatalf("%d request(s) still pending; the one the replica refused to re-execute is "+
			"stranded and will keep firing the view-change timer", pending)
	}
}
