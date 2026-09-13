package client

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"pbftbank/internal/keys"
	"pbftbank/internal/msg"
	"pbftbank/internal/transport"
)

// requestRecorder observes dispatch synchronously, without network scheduling
// obscuring whether a rejected submission actually sent anything.
type requestRecorder struct {
	mu   sync.Mutex
	sent []*msg.Request
	reqs chan *msg.Request
}

func (r *requestRecorder) ID() string                   { return msg.ClientEndpoint }
func (r *requestRecorder) SetHandler(transport.Handler) {}
func (r *requestRecorder) Close()                       {}
func (r *requestRecorder) Send(_ string, env *msg.Envelope) {
	if env.Request == nil {
		return
	}
	r.mu.Lock()
	r.sent = append(r.sent, env.Request)
	r.mu.Unlock()
	r.reqs <- env.Request
}
func (r *requestRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.sent)
}
func (r *requestRecorder) next(t *testing.T) *msg.Request {
	t.Helper()
	select {
	case req := <-r.reqs:
		return req
	case <-time.After(2 * time.Second):
		t.Fatal("no request dispatched")
		return nil
	}
}

func lifecycleHub(t *testing.T) (*Hub, *requestRecorder) {
	t.Helper()
	r := &requestRecorder{reqs: make(chan *msg.Request, 256)}
	h := New(r, time.Minute, 1)
	h.Reset(false, 1)
	t.Cleanup(func() { h.Reset(false, 2) })
	return h, r
}

func completeRequest(h *Hub, req *msg.Request) {
	for _, id := range msg.NodeIDs() {
		e := reply(id, req, "SUCCESS", 9)
		e.Reply.ReadOnly = req.Type.IsReadOnly()
		e.Reply.Sig = keys.SignAs(id, e.Reply)
		h.deliver(e)
	}
}

func receiveOutcome(t *testing.T, done <-chan Outcome) Outcome {
	t.Helper()
	select {
	case out := <-done:
		return out
	case <-time.After(2 * time.Second):
		t.Fatal("submission did not finish")
		return Outcome{}
	}
}

func TestRepliesMustBeFromReplicas(t *testing.T) {
	for _, typ := range []msg.ReqType{msg.OpTransfer, msg.OpRead} {
		t.Run(strconv.Itoa(int(typ)), func(t *testing.T) {
			h, r := lifecycleHub(t)
			done := make(chan Outcome, 1)
			go func() { done <- h.Submit("A", typ, "A", "B", 1) }()
			req := r.next(t)
			h.mu.Lock()
			lastReply := h.lastReply
			h.mu.Unlock()
			for _, id := range msg.ClientIDs()[:msg.Quorum] {
				e := reply(id, req, "SUCCESS", 9)
				e.Reply.ReadOnly = typ.IsReadOnly()
				e.Reply.Sig = keys.SignAs(id, e.Reply)
				h.deliver(e)
			}
			h.mu.Lock()
			if !h.lastReply.Equal(lastReply) || h.clients["A"].cur == nil || len(h.clients["A"].cur.replies) != 0 {
				t.Error("signed client identities counted as replica replies or progress")
			}
			h.mu.Unlock()
			select {
			case out := <-done:
				t.Fatalf("client signatures answered request: %+v", out)
			default:
			}
			completeRequest(h, req)
			if out := receiveOutcome(t, done); !out.OK {
				t.Fatalf("replica replies did not complete request: %+v", out)
			}
		})
	}
}

func TestNoReplyHaltsOnlyThatClientUntilReset(t *testing.T) {
	h, r := lifecycleHub(t)
	h.SetTimings(10*time.Millisecond, 1, time.Hour, 1)
	first := h.Submit("A", msg.OpTransfer, "A", "B", 1)
	if first.OK || first.Skipped || first.Attempts != 1 || first.GaveUp == "" {
		t.Fatalf("unexpected abandonment: %+v", first)
	}
	r.next(t)
	before := r.count()
	out := h.Submit("A", msg.OpTransfer, "A", "C", 2)
	if !out.Skipped || out.Req.Timestamp != 0 || out.Attempts != 0 || r.count() != before {
		t.Fatalf("next row was submitted after local abandonment: %+v", out)
	}
	h.SetTimings(time.Minute, 1, time.Hour, 1)
	done := make(chan Outcome, 1)
	go func() { done <- h.Submit("B", msg.OpTransfer, "B", "C", 1) }()
	completeRequest(h, r.next(t))
	if out := receiveOutcome(t, done); !out.OK {
		t.Fatalf("unanswered A prevented independent B from completing: %+v", out)
	}
	h.Reset(false, 2)
	go func() { done <- h.Submit("A", msg.OpTransfer, "A", "C", 2) }()
	req := r.next(t)
	if req.Epoch != 2 || req.Timestamp != 1 {
		t.Fatalf("reset did not restart client: %+v", req)
	}
	completeRequest(h, req)
	if out := receiveOutcome(t, done); !out.OK {
		t.Fatalf("reset did not unblock client: %+v", out)
	}
}

func TestCancellationAndGenerationBoundSubmission(t *testing.T) {
	h, r := lifecycleHub(t)
	generation := h.Generation()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan Outcome, 1)
	go func() { done <- h.SubmitContext(ctx, generation, "A", msg.OpTransfer, "A", "B", 1) }()
	r.next(t)
	if out := h.Submit("A", msg.OpTransfer, "A", "C", 2); !out.Skipped {
		t.Fatalf("concurrent same-client submission replaced active request: %+v", out)
	}
	cancel()
	if out := receiveOutcome(t, done); out.OK || out.Skipped || out.GaveUp != context.Canceled.Error() {
		t.Fatalf("cancellation did not report the active request: %+v", out)
	}
	h.mu.Lock()
	if h.clients["A"].cur != nil {
		t.Error("cancellation left a retransmission active")
	}
	h.mu.Unlock()
	// Even reusing the external set epoch must invalidate the producer token.
	h.Reset(false, 1)
	out := h.SubmitContext(context.Background(), generation, "A", msg.OpTransfer, "A", "C", 2)
	if !out.Skipped || out.Attempts != 0 || r.count() != 1 {
		t.Fatalf("old producer submitted into the new reset: %+v", out)
	}
	go func() {
		done <- h.SubmitContext(context.Background(), h.Generation(), "A", msg.OpTransfer, "A", "D", 3)
	}()
	req := r.next(t)
	if req.Timestamp != 1 {
		t.Fatalf("rejected submission consumed the next generation's timestamp: %+v", req)
	}
	completeRequest(h, req)
	if out := receiveOutcome(t, done); !out.OK {
		t.Fatal("fresh generation did not complete")
	}
}

func TestOldTimerCannotRetryTheNextRequest(t *testing.T) {
	h, r := lifecycleHub(t)
	done := make(chan Outcome, 1)
	go func() { done <- h.Submit("A", msg.OpTransfer, "A", "B", 1) }()
	req := r.next(t)
	h.mu.Lock()
	old := h.clients["A"].cur
	gen, epoch := old.gen, h.epoch
	h.mu.Unlock()
	completeRequest(h, req)
	receiveOutcome(t, done)
	go func() { done <- h.Submit("A", msg.OpTransfer, "A", "C", 1) }()
	req = r.next(t)
	h.onTimeout("A", old, gen, epoch)
	if r.count() != 2 {
		t.Fatal("an old timer retransmitted the next request")
	}
	completeRequest(h, req)
	if out := receiveOutcome(t, done); !out.OK || out.Attempts != 1 {
		t.Fatalf("old timer changed the new request: %+v", out)
	}
}
