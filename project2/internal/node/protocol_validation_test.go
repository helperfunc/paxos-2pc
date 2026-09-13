package node

import (
	"testing"
	"time"

	"pbftbank/internal/keys"
	"pbftbank/internal/msg"
)

func TestCertificatesCountOnlyConfiguredReplicas(t *testing.T) {
	req := transferRequest("A", "A", "B", 1, 1)
	pp := prePrepare("n1", 1, 1, req)
	// A has a registered signing key, but it is a client, not a replica.
	ids := []string{"n1", "n2", "n3", "n4", "A"}
	vote := prepares(1, 1, pp.Digest, "A")[0]
	if !keys.Verify(vote, vote.Sig) {
		t.Fatal("fixture must have a valid registered client signature")
	}
	n, _ := newLiveNode(t, "n7")
	n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: prepareCert("n1", pp, ids...)})
	if statusOf(n, 1) != StatusNone {
		t.Fatal("a non-replica completed a prepare quorum")
	}
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp})
	n.Deliver(&msg.Envelope{Kind: msg.KindCommitCert, CommitCert: commitCert("n1", 1, 1, pp.Digest, ids...)})
	if statusOf(n, 1) != StatusPP {
		t.Fatal("a non-replica completed a commit quorum")
	}
	vc := &msg.ViewChange{NewView: 2, From: "A"}
	vc.Sig = keys.SignAs(vc.From, vc)
	n.Deliver(&msg.Envelope{Kind: msg.KindViewChange, ViewChange: vc})
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(n.vcMsgs[2]) != 0 {
		t.Fatal("a non-replica joined view change")
	}
}

func TestCertificateRequiresMatchingLocalPrePrepare(t *testing.T) {
	for _, fast := range []bool{false, true} {
		for _, mismatch := range []string{"missing", "seq", "digest", "matching"} {
			t.Run(mismatch+map[bool]string{false: "/normal", true: "/fast"}[fast], func(t *testing.T) {
				n, _ := newFastPathNode(t, "n7", time.Second)
				req := transferRequest("A", "A", "B", 1, 1)
				pp := prePrepare("n1", 1, 1, req)
				local := pp
				if mismatch == "seq" {
					local = prePrepare("n1", 1, 2, req)
				} else if mismatch == "digest" {
					local = prePrepare("n1", 1, 1, transferRequest("B", "B", "C", 1, 1))
				}
				if mismatch != "missing" {
					n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: local})
				}
				if fast {
					cert := fullPrepareCert("n1", pp, allIDs()...)
					n.Deliver(&msg.Envelope{Kind: msg.KindFullPrepareCert, FullPrepareCert: cert})
				} else {
					cert := prepareCert("n1", pp, quorumIDs()...)
					n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: cert})
				}
				n.mu.Lock()
				defer n.mu.Unlock()
				if mismatch == "missing" {
					if len(n.log) != 0 || len(n.pending) != 0 || len(n.preparedSetLocked(0)) != 0 {
						t.Fatal("certificate supplied a request or prepared evidence without a local pre-prepare")
					}
				} else if mismatch == "matching" {
					want := StatusP
					if fast {
						want = StatusE
					}
					if n.log[1].status != want || len(n.preparedSetLocked(0)) != 1 {
						t.Fatal("matching local pre-prepare did not progress with its certificate")
					}
				} else if len(n.log) != 1 || n.log[local.Seq].digest != local.Digest || n.log[local.Seq].status != StatusPP || len(n.preparedSetLocked(0)) != 0 {
					t.Fatal("unmatched certificate changed the independently accepted entry")
				}
			})
		}
	}
}

func TestDisabledFastPathRejectsFullCertificate(t *testing.T) {
	n, _ := newLiveNode(t, "n7")
	pp := prePrepare("n1", 1, 1, transferRequest("A", "A", "B", 1, 1))
	n.Deliver(&msg.Envelope{Kind: msg.KindFullPrepareCert, FullPrepareCert: fullPrepareCert("n1", pp, allIDs()...)})
	if statusOf(n, 1) != StatusNone {
		t.Fatal("disabled fast path accepted a full certificate")
	}
}

func TestNewViewRejectsWrongOViewAndMissingEntries(t *testing.T) {
	pp := prePrepare("n1", 1, 1, transferRequest("A", "A", "B", 1, 1))
	P := []*msg.Prepared{{Seq: 1, View: 1, Digest: pp.Digest, PrePrep: pp, Prepares: prepares(1, 1, pp.Digest, quorumIDs()...)}}
	for _, variant := range []string{"wrong-view", "nil-O", "nil-V"} {
		t.Run(variant, func(t *testing.T) {
			n, _ := newLiveNode(t, "n7")
			nv := newView(2, "n2", P)
			switch variant {
			case "wrong-view":
				nv.O[0] = pp
			case "nil-O":
				nv.O[0] = nil
			case "nil-V":
				nv.V[0] = nil
			}
			nv.Sig = keys.SignAs("n2", nv)
			n.Deliver(&msg.Envelope{Kind: msg.KindNewView, NewView: nv})
			n.mu.Lock()
			defer n.mu.Unlock()
			if n.view != 1 || len(n.log) != 0 {
				t.Fatal("invalid new view changed protocol state")
			}
		})
	}
}

func TestViewChangeTimerWaitsForQuorum(t *testing.T) {
	n, _ := newLiveNode(t, "n7")
	n.mu.Lock()
	n.beginViewChange(2)
	if n.timer != nil || n.consecutive != 0 {
		t.Fatal("a lone view-change sender started a timer or doubled it")
	}
	n.mu.Unlock()
	for _, id := range []string{"n1", "n2", "n3", "n4"} {
		vc := &msg.ViewChange{NewView: 2, From: id}
		vc.Sig = keys.SignAs(id, vc)
		n.Deliver(&msg.Envelope{Kind: msg.KindViewChange, ViewChange: vc})
	}
	n.mu.Lock()
	if n.timer == nil {
		t.Fatal("a quorum did not start the round timer")
	}
	epoch, gen := n.epoch, n.timerGen
	n.mu.Unlock()
	n.onTimeout(epoch, gen)
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.vcTarget != 3 || n.consecutive != 1 || n.timer != nil {
		t.Fatal("timeout did not double and wait for the next quorum")
	}
	if backedOffTimeout(time.Second, 6) != 64*time.Second {
		t.Fatal("backoff is capped below the growing network delay")
	}
}

func TestViewChangeJoinCombinesDifferentHigherTargets(t *testing.T) {
	n, _ := newLiveNode(t, "n7")
	for i, id := range []string{"n1", "n2", "n3"} {
		vc := &msg.ViewChange{NewView: 2 + i, From: id}
		vc.Sig = keys.SignAs(id, vc)
		n.Deliver(&msg.Envelope{Kind: msg.KindViewChange, ViewChange: vc})
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.viewChanging || n.vcTarget != 2 {
		t.Fatal("three distinct higher-view senders did not trigger joining the minimum target")
	}
}

func TestLiveSequenceWindowAdvancesWithoutCheckpointing(t *testing.T) {
	n, _ := newLiveNode(t, "n7")
	far := prePrepare("n1", 1, sequenceWindow+1, transferRequest("A", "A", "B", 0, 1))
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: far})
	if statusOf(n, far.Seq) != StatusNone {
		t.Fatal("out-of-window slot was admitted")
	}
	for seq := 1; seq <= sequenceWindow+2; seq++ {
		pp := prePrepare("n1", 1, seq, transferRequest("A", "A", "B", 0, int64(seq)))
		n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp})
		n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: prepareCert("n1", pp, quorumIDs()...)})
		n.Deliver(&msg.Envelope{Kind: msg.KindCommitCert, CommitCert: commitCert("n1", 1, seq, pp.Digest, quorumIDs()...)})
		if statusOf(n, seq) != StatusE {
			t.Fatalf("checkpoint-free execution stopped at %d", seq)
		}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(n.log) != sequenceWindow+2 {
		t.Fatal("admission window discarded retained logs")
	}
}

func TestRecoveredRequestsAreNotAssignedAgainWhenWindowDrains(t *testing.T) {
	n, _ := newLiveNode(t, "n2")
	pp := prePrepare("n1", 1, 1, transferRequest("A", "A", "B", 1, 1))
	P := []*msg.Prepared{{Seq: 1, View: 1, Digest: pp.Digest, PrePrep: pp,
		Prepares: prepares(1, 1, pp.Digest, quorumIDs()...)}}
	n.Deliver(&msg.Envelope{Kind: msg.KindNewView, NewView: newView(2, "n2", P)})
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.seqCounter != 1 || n.assigned[pp.Digest] != 1 || len(n.log) != 1 {
		t.Fatalf("recovered request was reassigned: seqCounter=%d assigned=%v slots=%d", n.seqCounter, n.assigned, len(n.log))
	}
}

func TestNewLeaderDoesNotKeepAbandonedSequenceCounter(t *testing.T) {
	n, _ := newLiveNode(t, "n2")
	req := transferRequest("A", "A", "B", 1, 1)
	n.Deliver(&msg.Envelope{Kind: msg.KindRequest, Request: req})
	n.mu.Lock()
	n.seqCounter = 100 // allocations from an earlier leadership, with no prepared evidence
	n.mu.Unlock()
	n.Deliver(&msg.Envelope{Kind: msg.KindNewView, NewView: newView(2, "n2", nil)})
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.seqCounter != 1 || n.assigned[req.Digest()] != 1 {
		t.Fatal("an abandoned counter left a gap before the first new-view request")
	}
}

func TestCompletedInstanceStillRecordsLateReplicaVotes(t *testing.T) {
	n, _ := newLiveNode(t, "n1")
	req := transferRequest("A", "A", "B", 1, 1)
	n.Deliver(&msg.Envelope{Kind: msg.KindRequest, Request: req})
	for _, pr := range prepares(1, 1, req.Digest(), "n2", "n3", "n4", "n5", "n6", "n7") {
		n.Deliver(&msg.Envelope{Kind: msg.KindPrepare, Prepare: pr})
	}
	cc := commitCert("n1", 1, 1, req.Digest(), "n2", "n3", "n4", "n5", "n6", "n7")
	for _, cm := range cc.Commits {
		n.Deliver(&msg.Envelope{Kind: msg.KindCommit, Commit: cm})
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.log[1].status != StatusE || len(n.log[1].commits) != msg.N || n.stats.Executed != 1 {
		t.Fatalf("late vote recording lost acknowledgements or repeated execution: commits=%d executed=%d", len(n.log[1].commits), n.stats.Executed)
	}
}
