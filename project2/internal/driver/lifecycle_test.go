package driver

import (
	"io"
	"sync"
	"testing"
	"time"

	"pbftbank/internal/client"
	"pbftbank/internal/msg"
	"pbftbank/internal/testcase"
	"pbftbank/internal/transport"
)

type lifecycleObserver struct {
	transport.Transport
	mu        sync.Mutex
	requests  []*msg.Request
	dropReply string
}

func (o *lifecycleObserver) Send(to string, env *msg.Envelope) {
	if env.Request != nil {
		o.mu.Lock()
		o.requests = append(o.requests, env.Request)
		o.mu.Unlock()
	}
	o.Transport.Send(to, env)
}

func (o *lifecycleObserver) SetHandler(h transport.Handler) {
	o.Transport.SetHandler(func(env *msg.Envelope) {
		if env.Reply != nil && env.Reply.Client == o.dropReply {
			return
		}
		h(env)
	})
}

func (o *lifecycleObserver) snapshot() []*msg.Request {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]*msg.Request(nil), o.requests...)
}

func TestDeadlineJoinsQueuedAndStaggeredWorkersBeforeNextSet(t *testing.T) {
	cl := NewMemCluster(false)
	defer cl.Close()
	observer := &lifecycleObserver{Transport: cl.ClientTransport()}
	cfg := DefaultConfig()
	cfg.Stagger = 100 * time.Millisecond
	cfg.SetDeadline = 80 * time.Millisecond
	cfg.ClientTimeout = time.Minute
	cfg.ReplicaTimeout = time.Minute
	hub := client.New(observer, cfg.ClientTimeout, cfg.MinAttempts)
	defer hub.Reset(false, 3)
	d := New(cfg, cl, hub, io.Discard)
	first := testcase.Set{Number: 1, Txns: []testcase.Txn{
		{Type: msg.OpTransfer, Sender: "A", Receiver: "B", Amount: 1},
		{Type: msg.OpTransfer, Sender: "A", Receiver: "C", Amount: 2},
		{Type: msg.OpTransfer, Sender: "B", Receiver: "D", Amount: 1},
		{Type: msg.OpRead, Sender: "A"},
		{Type: msg.OpTransfer, Sender: "C", Receiver: "D", Amount: 1},
	}}
	res, err := d.RunSet(first)
	if err != nil {
		t.Fatal(err)
	}
	if res.NoReply != 5 || res.Skipped != 4 || res.Elapsed > time.Second {
		t.Fatalf("deadline did not stop the complete set promptly: %+v", res)
	}
	for i, out := range res.Outcomes {
		if out.Req == nil || out.GaveUp == "" || out.Skipped != (i != 0) {
			t.Errorf("row %d has no explicit completed/abandoned/skipped outcome: %+v", i, out)
		}
	}
	if got := observer.snapshot(); len(got) != 1 || got[0].Receiver != "B" {
		t.Fatalf("deadline allowed another queued, staggered or later-segment request: %+v", got)
	}
	d.cfg.Stagger = 0
	d.cfg.SetDeadline = 5 * timeScale * time.Second
	next := testcase.Set{Number: 2, Live: msg.NodeIDs(), Txns: []testcase.Txn{
		{Type: msg.OpTransfer, Sender: "A", Receiver: "D", Amount: 3},
	}}
	res, err = d.RunSet(next)
	if err != nil {
		t.Fatal(err)
	}
	if res.Executed != 1 || res.NoReply != 0 {
		t.Fatalf("fresh set did not complete: %+v", res.Outcomes)
	}
	for _, req := range observer.snapshot() {
		if req.Epoch == 2 && (req.Receiver != "D" || req.Amount != 3 || req.Timestamp != 1) {
			t.Fatalf("old producer submitted into the fresh epoch: %+v", req)
		}
	}
	for id, got := range res.Balances {
		if !equalInts(got, []int{7, 10, 10, 13, 10, 10, 10, 10, 10, 10}) {
			t.Errorf("%s executed something other than the new set: %v", id, got)
		}
	}
}

func TestNoReplySkipsSameClientAcrossSegments(t *testing.T) {
	cl := NewMemCluster(false)
	defer cl.Close()
	observer := &lifecycleObserver{Transport: cl.ClientTransport(), dropReply: "A"}
	cfg := DefaultConfig()
	cfg.Stagger = 0
	cfg.ClientTimeout = 150 * timeScale * time.Millisecond
	cfg.ClientStallWindow = time.Minute
	cfg.MaxAttempts = 2
	cfg.SetDeadline = 5 * timeScale * time.Second
	cfg.ReplicaTimeout = time.Minute
	hub := client.New(observer, cfg.ClientTimeout, cfg.MinAttempts)
	defer hub.Reset(false, 2)
	d := New(cfg, cl, hub, io.Discard)
	set := testcase.Set{Number: 1, Live: msg.NodeIDs(), Txns: []testcase.Txn{
		{Type: msg.OpTransfer, Sender: "A", Receiver: "B", Amount: 1},
		{Type: msg.OpTransfer, Sender: "A", Receiver: "C", Amount: 2},
		{Type: msg.OpTransfer, Sender: "B", Receiver: "D", Amount: 1},
		{Type: msg.OpRead, Sender: "A"},
		{Type: msg.OpTransfer, Sender: "B", Receiver: "D", Amount: 1},
	}}
	res, err := d.RunSet(set)
	if err != nil {
		t.Fatal(err)
	}
	if res.Executed != 2 || res.NoReply != 3 || res.Skipped != 2 {
		t.Fatalf("clients did not remain independent: %+v", res.Outcomes)
	}
	for _, req := range observer.snapshot() {
		if req.Client == "A" && (req.Timestamp != 1 || req.Type != msg.OpTransfer || req.Receiver != "B") {
			t.Fatalf("client A submitted another row after no replica response: %+v", req)
		}
	}
	for _, idx := range []int{1, 3} {
		if out := res.Outcomes[idx]; !out.Skipped || out.Attempts != 0 || out.Req.Timestamp != 0 {
			t.Errorf("row %d was not explicitly skipped: %+v", idx, out)
		}
	}
	for _, idx := range []int{2, 4} {
		if !res.Outcomes[idx].OK {
			t.Errorf("independent client B's row %d was stopped", idx)
		}
	}
}
