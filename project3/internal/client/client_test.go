package client_test

import (
	"sync"
	"testing"
	"time"

	"shardbank/internal/client"
	"shardbank/internal/msg"
)

// stub is a replica that answers every request immediately with a scripted
// status, so the retry logic can be exercised without a cluster.
type stub struct {
	mu    sync.Mutex
	cl    *client.Client
	sent  []msg.Txn
	reply func(attempt int) (status, reason string)
}

func (s *stub) Send(to string, m *msg.Message) {
	if m.Kind != msg.Request {
		return
	}
	s.mu.Lock()
	n := len(s.sent)
	s.sent = append(s.sent, m.Txn)
	status, reason := s.reply(n)
	s.mu.Unlock()
	// The pending entry is registered before Send is called, so answering on
	// this goroutine is safe and keeps the test deterministic.
	s.cl.Handle(&msg.Message{
		Kind: msg.Reply, From: to, To: client.Endpoint,
		Txn: m.Txn, Status: status, Reason: reason,
	})
}

func (s *stub) Addr() string { return "" }
func (s *stub) Close() error { return nil }
func (s *stub) count() int   { s.mu.Lock(); defer s.mu.Unlock(); return len(s.sent) }
func (s *stub) txns() []msg.Txn {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]msg.Txn(nil), s.sent...)
}

func newStub(t *testing.T, retryLocked int, reply func(int) (string, string)) (*client.Client, *stub) {
	t.Helper()
	cl := client.New(client.Options{
		Config:      msg.Config{Clusters: 3, PerCluster: 3, Items: 9000, Start: 10},
		Retries:     2,
		Timeout:     200 * time.Millisecond,
		RetryLocked: retryLocked,
	})
	s := &stub{cl: cl, reply: reply}
	cl.SetTransport(s)
	return cl, s
}

func TestNewClientIncarnationDoesNotReusePersistedRequestID(t *testing.T) {
	first := client.New(client.Options{Incarnation: "first-process"})
	resumed := client.New(client.Options{Incarnation: "second-process"})
	a := first.NextTxnAt(1, 2, 3, false, "")
	b := resumed.NextTxnAt(1, 2, 3, false, "")
	if a.ID == b.ID || a.TS != b.TS {
		t.Fatalf("equal local sequence numbers must have different process identities: %s / %s", a.ID, b.ID)
	}
	if next := resumed.NextTxnAt(1, 2, 3, false, ""); next.ID == b.ID || next.TS <= b.TS {
		t.Fatal("new requests reused an ID within an incarnation")
	}
}

func TestSubmitRetriesATransferSkippedOnALock(t *testing.T) {
	cl, s := newStub(t, 8, func(n int) (string, string) {
		if n == 0 {
			return msg.StatusAborted, msg.ReasonLocked
		}
		return msg.StatusSuccess, ""
	})
	r := cl.Submit(1, 2, 1, false)
	if r.Status != msg.StatusSuccess {
		t.Fatalf("status = %q, want %q", r.Status, msg.StatusSuccess)
	}
	if r.Retries != 1 {
		t.Errorf("retries = %d, want 1", r.Retries)
	}
	if got := s.count(); got != 2 {
		t.Errorf("%d request(s) sent, want 2", got)
	}
	// Every re-submission must be a new request, or the replicas would answer
	// it from their exactly-once cache instead of executing it.
	sent := s.txns()
	if sent[0].ID == sent[1].ID || sent[1].TS <= sent[0].TS {
		t.Errorf("the retry reused the first request: %+v then %+v", sent[0], sent[1])
	}
	// The latency covers the whole sequence, not just the last attempt.
	if r.Latency < 5*time.Millisecond {
		t.Errorf("latency = %v, want at least one backoff", r.Latency)
	}
	// One transaction was submitted, however many attempts it took.
	if st := cl.Snapshot(time.Second); st.Total != 1 || st.Commits != 1 {
		t.Errorf("stats = %d submitted / %d committed, want 1 / 1", st.Total, st.Commits)
	}
}

func TestSubmitDoesNotRetryAnInsufficientBalance(t *testing.T) {
	cl, s := newStub(t, 8, func(int) (string, string) {
		return msg.StatusFailed, ""
	})
	r := cl.Submit(1, 2, 1000, false)
	if r.Status != msg.StatusFailed || r.Retries != 0 {
		t.Errorf("result = %q after %d retries, want %q after 0",
			r.Status, r.Retries, msg.StatusFailed)
	}
	if got := s.count(); got != 1 {
		t.Errorf("%d request(s) sent, want 1: a failed transfer must not be retried", got)
	}
}

func TestSubmitDoesNotRetryAnAbortThatNoLockCaused(t *testing.T) {
	cl, s := newStub(t, 8, func(int) (string, string) {
		return msg.StatusAborted, "" // e.g. the coordinator's 2PC timeout
	})
	r := cl.Submit(1, 3001, 1, false)
	if r.Retries != 0 || s.count() != 1 {
		t.Errorf("%d request(s) sent after %d retries, want 1 after 0", s.count(), r.Retries)
	}
}

func TestSubmitRespectsTheRetryBudget(t *testing.T) {
	const budget = 3
	cl, s := newStub(t, budget, func(int) (string, string) {
		return msg.StatusAborted, msg.ReasonLocked
	})
	r := cl.Submit(1, 2, 1, false)
	if r.Status != msg.StatusAborted {
		t.Errorf("status = %q, want %q", r.Status, msg.StatusAborted)
	}
	if r.Retries != budget {
		t.Errorf("retries = %d, want %d", r.Retries, budget)
	}
	if got := s.count(); got != budget+1 {
		t.Errorf("%d request(s) sent, want %d", got, budget+1)
	}
}

func TestSubmitWithoutABudgetKeepsTheOldBehaviour(t *testing.T) {
	cl, s := newStub(t, 0, func(int) (string, string) {
		return msg.StatusAborted, msg.ReasonLocked
	})
	r := cl.Submit(1, 2, 1, false)
	if r.Retries != 0 || s.count() != 1 {
		t.Errorf("--retry-locked 0 sent %d request(s) after %d retries, want 1 after 0",
			s.count(), r.Retries)
	}
}
