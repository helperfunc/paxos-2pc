package node

import (
	"testing"
	"time"

	"pbftbank/internal/keys"
	"pbftbank/internal/msg"
)

func deliverTimerViewChange(n *Node, id string, view int) {
	vc := &msg.ViewChange{NewView: view, From: id}
	vc.Sig = keys.SignAs(id, vc)
	n.Deliver(&msg.Envelope{Kind: msg.KindViewChange, ViewChange: vc})
}

func commitTimerRequest(n *Node, leader string, view, seq int, req *msg.Request) {
	pp := prePrepare(leader, view, seq, req)
	n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: prepareCert(leader, pp, quorumIDs()...)})
	n.Deliver(&msg.Envelope{Kind: msg.KindCommitCert, CommitCert: commitCert(leader, view, seq, pp.Digest, quorumIDs()...)})
}

func TestOrdinaryRequestTimeoutBelongsToBackups(t *testing.T) {
	for _, equiv := range []bool{false, true} {
		name := "normal-primary"
		if equiv {
			name = "equivocating-primary"
		}
		t.Run(name, func(t *testing.T) {
			primary, _ := newLiveNode(t, "n1")
			backup, _ := newLiveNode(t, "n3")
			t.Cleanup(func() { primary.Control(msg.ControlReq{Op: msg.OpShutdown}) })
			t.Cleanup(func() { backup.Control(msg.ControlReq{Op: msg.OpShutdown}) })
			cfg := msg.SetConfig{Alive: true, ReplicaTimeoutMs: 30}
			if equiv {
				cfg.Attacks.Equiv = []string{"n6", "n7"}
			}
			primary.Control(msg.ControlReq{Op: msg.OpFlush, Cfg: cfg})
			backup.Control(msg.ControlReq{Op: msg.OpFlush, Cfg: msg.SetConfig{Alive: true, ReplicaTimeoutMs: 30}})
			req := transferRequest("A", "A", "B", 1, 1)
			primary.Deliver(&msg.Envelope{Kind: msg.KindRequest, Request: req})
			backup.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: prePrepare("n1", 1, 1, req)})
			deadline := time.Now().Add(time.Second)
			for {
				backup.mu.Lock()
				sent := backup.stats.ViewChangesSent
				backup.mu.Unlock()
				if sent != 0 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("backup did not initiate view change for its unexecuted request")
				}
				time.Sleep(5 * time.Millisecond)
			}
			primary.mu.Lock()
			defer primary.mu.Unlock()
			if len(primary.pending) != 1 || primary.timer != nil || primary.stats.ViewChangesSent != 0 || primary.viewChanging {
				t.Fatal("stable primary used the ordinary backup request timeout")
			}
		})
	}
}

func TestPrimaryJoinsPeerViewChangeAndRetainsRoundTimer(t *testing.T) {
	n, _ := newLiveNode(t, "n1")
	t.Cleanup(func() { n.Control(msg.ControlReq{Op: msg.OpShutdown}) })
	for _, id := range []string{"n3", "n4"} {
		deliverTimerViewChange(n, id, 2)
	}
	n.mu.Lock()
	if n.viewChanging || n.stats.ViewChangesSent != 0 {
		n.mu.Unlock()
		t.Fatal("two peer messages were enough to make the primary join")
	}
	n.mu.Unlock()
	deliverTimerViewChange(n, "n5", 2)
	n.mu.Lock()
	if !n.viewChanging || n.vcTarget != 2 || n.stats.ViewChangesSent != 1 || n.timer != nil {
		n.mu.Unlock()
		t.Fatal("primary must join after three peers, then wait for the fifth round member")
	}
	n.mu.Unlock()
	deliverTimerViewChange(n, "n6", 2)
	n.mu.Lock()
	if n.timer == nil {
		n.mu.Unlock()
		t.Fatal("primary did not arm the quorum-paced round timer")
	}
	epoch, gen := n.epoch, n.timerGen
	n.mu.Unlock()
	n.onTimeout(epoch, gen)
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.vcTarget != 3 || n.consecutive != 1 || n.timer != nil {
		t.Fatal("primary could not advance to the next round and wait for its quorum")
	}
}

func TestNewPrimaryWatchdogExpiresWithoutPendingRequests(t *testing.T) {
	n, _ := newLiveNode(t, "n2")
	t.Cleanup(func() { n.Control(msg.ControlReq{Op: msg.OpShutdown}) })
	n.Deliver(&msg.Envelope{Kind: msg.KindNewView, NewView: newView(2, "n2", nil)})
	n.mu.Lock()
	if !n.awaitingViewProgress || n.timer == nil || len(n.pending) != 0 {
		n.mu.Unlock()
		t.Fatal("empty NEW-VIEW disabled the new primary's progress watchdog")
	}
	epoch, gen := n.epoch, n.timerGen
	n.mu.Unlock()
	n.onTimeout(epoch, gen)
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.vcTarget != 3 || !n.viewChanging || n.awaitingViewProgress || n.consecutive != 1 {
		t.Fatal("new primary without progress did not advance the view-change round")
	}
}

func TestFreshExecutionStopsPrimaryWatchdogWithOtherPendingWork(t *testing.T) {
	n, _ := newLiveNode(t, "n2")
	t.Cleanup(func() { n.Control(msg.ControlReq{Op: msg.OpShutdown}) })
	n.Deliver(&msg.Envelope{Kind: msg.KindNewView, NewView: newView(2, "n2", nil)})
	first := transferRequest("A", "A", "B", 1, 1)
	second := transferRequest("C", "C", "D", 1, 1)
	n.Deliver(&msg.Envelope{Kind: msg.KindRequest, Request: first})
	n.Deliver(&msg.Envelope{Kind: msg.KindRequest, Request: second})
	n.mu.Lock()
	epoch, gen := n.epoch, n.timerGen
	n.mu.Unlock()
	commitTimerRequest(n, "n2", 2, 1, first)
	n.mu.Lock()
	if n.awaitingViewProgress || n.timer != nil || len(n.pending) != 1 || n.log[1].status != StatusE {
		n.mu.Unlock()
		t.Fatal("fresh progress did not return the primary to stable-role timer behavior")
	}
	n.mu.Unlock()
	// A callback queued before execution must not revive the finished watchdog.
	n.onTimeout(epoch, gen)
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.viewChanging || n.stats.ViewChangesSent != 0 {
		t.Fatal("an obsolete progress callback initiated another view change")
	}
}

func TestNoOpDuplicateAndStaleRecoveryPreserveWatchdogDeadline(t *testing.T) {
	n, _ := newLiveNode(t, "n1")
	t.Cleanup(func() { n.Control(msg.ControlReq{Op: msg.OpShutdown}) })
	old := transferRequest("A", "A", "B", 1, 2)
	stale := transferRequest("A", "A", "B", 1, 1)
	n.Deliver(&msg.Envelope{Kind: msg.KindRequest, Request: old})
	commitTimerRequest(n, "n1", 1, 1, old)
	var proof []*msg.Prepared
	for _, item := range []struct {
		seq int
		req *msg.Request
	}{{1, old}, {3, old}, {5, stale}} {
		pp := prePrepare("n1", 1, item.seq, item.req)
		proof = append(proof, &msg.Prepared{Seq: pp.Seq, View: 1, Digest: pp.Digest, PrePrep: pp, Prepares: prepares(1, pp.Seq, pp.Digest, quorumIDs()...)})
	}
	nv := newView(8, "n1", proof)
	n.Deliver(&msg.Envelope{Kind: msg.KindNewView, NewView: nv})
	n.mu.Lock()
	watchdog, gen := n.timer, n.timerGen
	if watchdog == nil || !n.awaitingViewProgress || len(n.pending) != 1 {
		n.mu.Unlock()
		t.Fatal("recovery fixture did not start the progress watchdog with the stale pending entry")
	}
	n.mu.Unlock()
	for _, pp := range nv.O {
		if pp.Seq == 1 {
			continue // already executed before this view
		}
		commitTimerRequest(n, "n1", 8, pp.Seq, pp.Req)
		n.mu.Lock()
		unchanged := n.awaitingViewProgress && n.timer == watchdog && n.timerGen == gen
		n.mu.Unlock()
		if !unchanged {
			t.Fatalf("non-progress recovery at seq %d cleared or restarted the watchdog", pp.Seq)
		}
	}
	n.mu.Lock()
	if len(n.pending) != 0 || n.stats.Executed != 1 || n.lastExec != 5 {
		n.mu.Unlock()
		t.Fatal("recovery did not consume only no-op, duplicate and stale entries")
	}
	n.mu.Unlock()
	n.Control(msg.ControlReq{Op: msg.OpFlush, Cfg: msg.SetConfig{Alive: true, ReplicaTimeoutMs: 60000}})
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.awaitingViewProgress || n.timer != nil || n.viewChanging {
		t.Fatal("flush retained the previous view's watchdog state")
	}
}
