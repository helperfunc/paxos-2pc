package node

import (
	"sync"
	"testing"

	"pbftbank/internal/keys"
	"pbftbank/internal/msg"
	"pbftbank/internal/transport"
)

type equivocationDelivery struct {
	to string
	pp *msg.PrePrepare
}

type equivocationRecorder struct {
	mu  sync.Mutex
	pps []equivocationDelivery
}

func (*equivocationRecorder) ID() string                   { return "n1" }
func (*equivocationRecorder) SetHandler(transport.Handler) {}
func (*equivocationRecorder) Close()                       {}
func (r *equivocationRecorder) Send(to string, env *msg.Envelope) {
	if env.PrePrepare != nil {
		r.mu.Lock()
		r.pps = append(r.pps, equivocationDelivery{to, env.PrePrepare})
		r.mu.Unlock()
	}
}
func (r *equivocationRecorder) snapshot() []equivocationDelivery {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]equivocationDelivery(nil), r.pps...)
}

func newEquivocatingPrimary(t *testing.T) (*Node, *equivocationRecorder) {
	t.Helper()
	r := &equivocationRecorder{}
	n := New("n1", r, false)
	n.Control(msg.ControlReq{Op: msg.OpFlush, Cfg: msg.SetConfig{
		Alive: true, ReplicaTimeoutMs: 60000, Attacks: msg.AttackSpec{Equiv: []string{"n6", "n7"}},
	}})
	t.Cleanup(func() { n.Control(msg.ControlReq{Op: msg.OpShutdown}) })
	return n, r
}

func equivocationRequests() []*msg.Request {
	return []*msg.Request{
		transferRequest("A", "A", "J", 1, 1),
		transferRequest("B", "B", "I", 1, 1),
		transferRequest("C", "C", "H", 1, 1),
		transferRequest("D", "D", "G", 1, 1),
	}
}

func TestEquivocationOverlapsSuccessiveRequests(t *testing.T) {
	n, tr := newEquivocatingPrimary(t)
	reqs := equivocationRequests()
	for _, req := range reqs {
		n.Deliver(&msg.Envelope{Kind: msg.KindRequest, Request: req})
	}
	sent := tr.snapshot()
	if len(sent) != 24 {
		t.Fatalf("sent %d pre-prepares, want four to each of six backups", len(sent))
	}
	for i, req := range reqs {
		seen := map[string]bool{}
		for _, delivery := range sent[i*6 : (i+1)*6] {
			wantSeq := i + 2
			if delivery.to == "n6" || delivery.to == "n7" {
				wantSeq = i + 1
			}
			pp := delivery.pp
			if seen[delivery.to] || pp.Seq != wantSeq || pp.View != 1 || pp.Digest != req.Digest() || !keys.Verify(pp, pp.Sig) {
				t.Fatalf("request %d sent invalid variant to %s: %+v", i, delivery.to, pp)
			}
			seen[delivery.to] = true
		}
	}
	// A duplicate request and a successful local read do not allocate slots.
	n.Deliver(&msg.Envelope{Kind: msg.KindRequest, Request: reqs[0]})
	read := &msg.Request{Client: "G", Type: msg.OpRead, Sender: "G", Timestamp: 1}
	read.Sig = keys.Sign(read)
	n.Deliver(&msg.Envelope{Kind: msg.KindReadRequest, Request: read})
	if len(tr.snapshot()) != len(sent) {
		t.Fatal("duplicate/read-only request allocated another sequence")
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.seqCounter != 5 || n.equivNextBase != 5 || len(n.log) != 4 || n.log[1] != nil {
		t.Fatalf("unexpected allocation state: max=%d next-base=%d log=%d", n.seqCounter, n.equivNextBase, len(n.log))
	}
	for i, req := range reqs {
		inst := n.log[i+2]
		if inst == nil || inst.digest != req.Digest() || n.assigned[req.Digest()] != i+2 || len(inst.prepares) != 1 {
			t.Fatalf("primary did not retain only its higher variant for request %d", i)
		}
	}
}

func TestEquivocationConflictingCertificateCannotReplaceFirstValue(t *testing.T) {
	for _, certificateFirst := range []bool{false, true} {
		name := "lower-pre-prepare-first"
		if certificateFirst {
			name = "higher-certificate-first"
		}
		t.Run(name, func(t *testing.T) {
			n, _ := newLiveNode(t, "n6")
			t.Cleanup(func() { n.Control(msg.ControlReq{Op: msg.OpShutdown}) })
			reqs := equivocationRequests()
			low := prePrepare("n1", 1, 2, reqs[1])  // B at the overlapping slot
			high := prePrepare("n1", 1, 2, reqs[0]) // A at the same slot
			ppEnv := &msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: low}
			certEnv := &msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: prepareCert("n1", high, quorumIDs()...)}
			if certificateFirst {
				n.Deliver(certEnv)
				if statusOf(n, 2) != StatusNone {
					t.Fatal("certificate assigned a slot before a pre-prepare arrived")
				}
				n.Deliver(ppEnv)
			} else {
				n.Deliver(ppEnv)
				n.Deliver(certEnv)
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			wantDigest, wantStatus := low.Digest, StatusPP
			if n.log[2].digest != wantDigest || n.log[2].status != wantStatus || n.stats.Rejected != 1 {
				t.Fatalf("same-view conflict replaced the first value: %+v rejected=%d", n.log[2], n.stats.Rejected)
			}
		})
	}
}

func TestEquivocationLowerVariantsRecoverInNewView(t *testing.T) {
	n, _ := newLiveNode(t, "n6")
	t.Cleanup(func() { n.Control(msg.ControlReq{Op: msg.OpShutdown}) })
	var proof []*msg.Prepared
	for i, req := range equivocationRequests() {
		high := prePrepare("n1", 1, i+2, req)
		// Even an early certificate cannot populate the higher branch before
		// the next conflicting lower pre-prepare arrives.
		n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: prepareCert("n1", high, quorumIDs()...)})
		n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: prePrepare("n1", 1, i+1, req)})
		proof = append(proof, &msg.Prepared{Seq: high.Seq, View: 1, Digest: high.Digest, PrePrep: high, Prepares: prepares(1, high.Seq, high.Digest, quorumIDs()...)})
	}
	for seq := 1; seq <= 4; seq++ {
		if statusOf(n, seq) != StatusPP {
			t.Fatalf("old-view slot %d should still be PP", seq)
		}
	}
	n.mu.Lock()
	invalidLowerState := len(n.pending) != 4 || len(n.preparedSetLocked(0)) != 0 || n.log[5] != nil
	n.mu.Unlock()
	if invalidLowerState {
		t.Fatal("lower-branch recipient must have four pending requests and no prepared certificates")
	}
	nv := newView(2, "n2", proof)
	if len(nv.O) != 5 || nv.O[0].Req.Type != msg.OpNoOp {
		t.Fatal("recovery must fill only slot 1 with a no-op")
	}
	n.Deliver(&msg.Envelope{Kind: msg.KindNewView, NewView: nv})
	for _, pp := range nv.O {
		n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: prepareCert("n2", pp, quorumIDs()...)})
		n.Deliver(&msg.Envelope{Kind: msg.KindCommitCert, CommitCert: commitCert("n2", 2, pp.Seq, pp.Digest, quorumIDs()...)})
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.lastExec != 5 || n.stats.Executed != 4 || len(n.log) != 5 {
		t.Fatalf("unexpected recovered state: lastExec=%d transfers=%d slots=%d", n.lastExec, n.stats.Executed, len(n.log))
	}
	for i, req := range equivocationRequests() {
		if n.log[i+2].digest != req.Digest() || n.log[i+2].status != StatusE || n.balances[req.Sender] != 9 || n.balances[req.Receiver] != 11 {
			t.Fatalf("request %d was not recovered/executed exactly once", i)
		}
	}
}

func TestEquivocationCursorResetsAtNewViewAndFlush(t *testing.T) {
	n, tr := newEquivocatingPrimary(t)
	reqs := equivocationRequests()
	var proof []*msg.Prepared
	for i, req := range reqs[:2] {
		n.Deliver(&msg.Envelope{Kind: msg.KindRequest, Request: req})
		pp := prePrepare("n1", 1, i+2, req)
		proof = append(proof, &msg.Prepared{Seq: pp.Seq, View: 1, Digest: pp.Digest, PrePrep: pp, Prepares: prepares(1, pp.Seq, pp.Digest, quorumIDs()...)})
	}
	n.Deliver(&msg.Envelope{Kind: msg.KindNewView, NewView: newView(8, "n1", proof)})
	n.Deliver(&msg.Envelope{Kind: msg.KindRequest, Request: reqs[2]})
	sent := tr.snapshot()
	for _, delivery := range sent[len(sent)-6:] {
		want := 5
		if delivery.to == "n6" || delivery.to == "n7" {
			want = 4
		}
		if delivery.pp.View != 8 || delivery.pp.Seq != want {
			t.Fatal("new view reused the old attack cursor")
		}
	}
	n.Control(msg.ControlReq{Op: msg.OpFlush, Cfg: msg.SetConfig{Alive: true, ReplicaTimeoutMs: 60000, Attacks: msg.AttackSpec{Equiv: []string{"n6", "n7"}}}})
	n.Deliver(&msg.Envelope{Kind: msg.KindRequest, Request: reqs[0]})
	sent = tr.snapshot()
	for _, delivery := range sent[len(sent)-6:] {
		want := 2
		if delivery.to == "n6" || delivery.to == "n7" {
			want = 1
		}
		if delivery.pp.View != 1 || delivery.pp.Seq != want {
			t.Fatal("flush did not restart sequence allocation")
		}
	}
}

func TestEquivocationWindowBoundsBothVariants(t *testing.T) {
	n, _ := newEquivocatingPrimary(t)
	for i := 1; i <= sequenceWindow; i++ {
		req := transferRequest("A", "A", "B", 1, int64(i))
		n.Deliver(&msg.Envelope{Kind: msg.KindRequest, Request: req})
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.seqCounter != sequenceWindow || n.equivNextBase != sequenceWindow || len(n.assigned) != sequenceWindow-1 || n.log[sequenceWindow+1] != nil {
		t.Fatalf("allocation crossed the window: max=%d cursor=%d assigned=%d", n.seqCounter, n.equivNextBase, len(n.assigned))
	}
}
