package bench

import (
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"pbftbank/internal/client"
	"pbftbank/internal/msg"
	"pbftbank/internal/node"
)

// TestAccountNamesAgreeWithTheReplica pins the one thing the two halves of the
// benchmark have to agree on: the generator names an account and the replica
// seeds it, and if those names diverge every operation reads zeroes.
func TestAccountNamesAgreeWithTheReplica(t *testing.T) {
	for i := 0; i < 5; i++ {
		if AccountName(i) != node.BenchAccountName(i) {
			t.Fatalf("the workload calls account %d %q and the replica calls it %q",
				i, AccountName(i), node.BenchAccountName(i))
		}
	}
}

// TestTheMixIsHonoured checks that the generator produces the six types in the
// configured proportions.
func TestTheMixIsHonoured(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Ops = 12000
	g := NewGenerator(cfg)
	counts := map[string]int{}
	for i := 0; i < cfg.Ops; i++ {
		counts[g.Next().Name]++
	}
	want := map[string]int{
		"Amalgamate": cfg.Mix.Amalgamate, "Balance": cfg.Mix.Balance,
		"DepositChecking": cfg.Mix.DepositChecking, "SendPayment": cfg.Mix.SendPayment,
		"TransactSavings": cfg.Mix.TransactSavings, "WriteCheck": cfg.Mix.WriteCheck,
	}
	total := 0
	for _, w := range want {
		total += w
	}
	for name, weight := range want {
		got := float64(counts[name]) / float64(cfg.Ops)
		expect := float64(weight) / float64(total)
		if math.Abs(got-expect) > 0.02 {
			t.Errorf("%s is %.1f%% of the workload, want %.1f%%", name, got*100, expect*100)
		}
	}
	if len(counts) != 6 {
		t.Errorf("the workload contains %d transaction types, want 6", len(counts))
	}
}

// TestTheHotSetTakesItsShare is the skew, which is what makes SmallBank
// contend: a small set of accounts has to receive most of the accesses.
func TestTheHotSetTakesItsShare(t *testing.T) {
	for _, skew := range []float64{0.5, 0.9, 1.0} {
		cfg := DefaultConfig()
		cfg.Ops = 20000
		cfg.HotFraction = skew
		g := NewGenerator(cfg)
		hot, inHotSet := 0, 0
		for i := 0; i < cfg.Ops; i++ {
			op := g.Next()
			if op.Hot {
				hot++
			}
			// The flag has to mean what it says: a hot access really does name
			// one of the first cfg.Hot accounts.
			named := false
			for j := 0; j < cfg.Hot; j++ {
				if op.Sender == AccountName(j) {
					named = true
				}
			}
			if named {
				inHotSet++
			}
			if op.Hot != named {
				t.Fatalf("operation on %s is marked hot=%v but the hot set is acct0..acct%d",
					op.Sender, op.Hot, cfg.Hot-1)
			}
		}
		got := float64(hot) / float64(cfg.Ops)
		if math.Abs(got-skew) > 0.02 {
			t.Errorf("%.0f%% of accesses were hot, want %.0f%%", got*100, skew*100)
		}
		if hot != inHotSet {
			t.Errorf("%d accesses marked hot but %d actually named a hot account", hot, inHotSet)
		}
	}
}

// TestTheGeneratorIsDeterministic records that a run can be replayed exactly,
// which is what makes two measurements comparable.
func TestTheGeneratorIsDeterministic(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Ops = 500
	a, b := NewGenerator(cfg), NewGenerator(cfg)
	for i := 0; i < cfg.Ops; i++ {
		x, y := a.Next(), b.Next()
		if x != y {
			t.Fatalf("operation %d differs between two runs of the same seed: %+v vs %+v", i, x, y)
		}
	}
	cfg.Seed = 2
	c := NewGenerator(cfg)
	d := NewGenerator(DefaultConfig())
	same := true
	for i := 0; i < 100; i++ {
		if c.Next() != d.Next() {
			same = false
			break
		}
	}
	if same {
		t.Error("two different seeds produced the same first hundred operations")
	}
}

// TestTransfersNeverExceedTheirBounds checks the amounts the generator emits.
func TestTransfersNeverExceedTheirBounds(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Ops = 5000
	cfg.MaxAmount = 7
	g := NewGenerator(cfg)
	for i := 0; i < cfg.Ops; i++ {
		op := g.Next()
		switch op.Type {
		case msg.OpBalance, msg.OpAmalgamate:
			if op.Amount != 0 {
				t.Fatalf("%s carries an amount of %d", op.Name, op.Amount)
			}
		case msg.OpTransactSavings:
			// Signed: SmallBank's savings transaction goes both ways.
			if op.Amount < -cfg.MaxAmount || op.Amount > cfg.MaxAmount {
				t.Fatalf("%s carries %d, outside +/-%d", op.Name, op.Amount, cfg.MaxAmount)
			}
		default:
			if op.Amount < 1 || op.Amount > cfg.MaxAmount {
				t.Fatalf("%s carries %d, outside 1..%d", op.Name, op.Amount, cfg.MaxAmount)
			}
		}
		if op.Type == msg.OpAmalgamate || op.Type == msg.OpSendPayment {
			if op.Receiver == "" || op.Receiver == op.Sender {
				t.Fatalf("%s from %s to %q", op.Name, op.Sender, op.Receiver)
			}
		}
	}
}

// stubSubmitter answers every operation the way a healthy cluster would, so
// that Run's accounting can be checked without a cluster.
type stubSubmitter struct {
	mu       sync.Mutex
	seen     int
	failEach int // every n'th operation comes back FAILED
	dropEach int // every n'th operation gets no reply at all
}

func (s *stubSubmitter) Submit(id string, t msg.ReqType, sender, receiver string, amount int) client.Outcome {
	s.mu.Lock()
	s.seen++
	n := s.seen
	s.mu.Unlock()
	time.Sleep(time.Millisecond)
	req := &msg.Request{Client: id, Type: t, Sender: sender, Receiver: receiver, Amount: amount}
	if s.dropEach > 0 && n%s.dropEach == 0 {
		return client.Outcome{Req: req, OK: false, GaveUp: "stub", Latency: time.Millisecond}
	}
	if s.failEach > 0 && n%s.failEach == 0 {
		return client.Outcome{Req: req, OK: true, Result: "FAILED (insufficient checking)", Latency: time.Millisecond}
	}
	return client.Outcome{Req: req, OK: true, Result: "SUCCESS", Latency: time.Millisecond}
}

// TestRunAccountsForEveryOutcome checks the measurement itself: every operation
// lands in exactly one bucket, the per-type rows add up to the totals, and the
// failure rate counts both refusals and give-ups.
func TestRunAccountsForEveryOutcome(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Ops = 300
	sub := &stubSubmitter{failEach: 5, dropEach: 25}
	res := Run(cfg, sub)

	if res.Issued+res.Skipped != cfg.Ops {
		t.Errorf("issued %d and skipped %d, want %d total", res.Issued, res.Skipped, cfg.Ops)
	}
	if got := res.Succeeded + res.Failed + res.NoReply; got != res.Issued {
		t.Errorf("the outcomes add up to %d, want %d issued", got, res.Issued)
	}
	if res.Failed == 0 || res.NoReply == 0 {
		t.Errorf("the stub refused every fifth and dropped every twenty-fifth, but the result "+
			"has %d failed and %d unanswered", res.Failed, res.NoReply)
	}
	wantRate := float64(res.Failed+res.NoReply) / float64(res.Issued)
	if math.Abs(res.FailureRate()-wantRate) > 1e-9 {
		t.Errorf("failure rate = %v, want %v", res.FailureRate(), wantRate)
	}

	var issued, ok, failed, noreply, skipped int
	for _, st := range res.ByType {
		issued += st.Issued
		ok += st.Succeeded
		failed += st.Failed
		noreply += st.NoReply
		skipped += st.Skipped
		if st.Issued != st.Succeeded+st.Failed+st.NoReply {
			t.Errorf("%s: %d issued but %d+%d+%d accounted for",
				st.Name, st.Issued, st.Succeeded, st.Failed, st.NoReply)
		}
	}
	if issued != res.Issued || ok != res.Succeeded || failed != res.Failed || noreply != res.NoReply || skipped != res.Skipped {
		t.Errorf("the per-type rows do not add up to the totals")
	}
	if res.Mean <= 0 || res.Median <= 0 || res.P99 < res.Median {
		t.Errorf("latency summary is nonsense: mean %s median %s p99 %s",
			res.Mean, res.Median, res.P99)
	}
	if res.Throughput <= 0 {
		t.Errorf("throughput = %v", res.Throughput)
	}
	if hf := res.HotFraction(); hf < 0.85 || hf > 0.95 {
		t.Errorf("measured hot-set share %.2f, want about the configured 0.90", hf)
	}
}

func TestNoReplyStopsOnlyTheAffectedBenchmarkClient(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Clients = 2
	cfg.Ops = 8
	seen := map[string]int{}
	var mu sync.Mutex
	sub := submitterFunc(func(id string, typ msg.ReqType, sender, receiver string, amount int) client.Outcome {
		mu.Lock()
		seen[id]++
		mu.Unlock()
		if id == "A" {
			return client.Outcome{GaveUp: "no reply", Latency: time.Millisecond}
		}
		return client.Outcome{OK: true, Result: "SUCCESS", Latency: time.Millisecond}
	})
	res := Run(cfg, sub)
	if seen["A"] != 1 || seen["B"] != 4 {
		t.Fatalf("closed-loop clients issued the wrong rows: %v", seen)
	}
	if res.Issued != 5 || res.Succeeded != 4 || res.NoReply != 1 || res.Skipped != 3 {
		t.Fatalf("incomplete workload was not accounted for: %+v", res)
	}
}

// TestRunUsesTheConfiguredConcurrency checks that the workload really is spread
// over the requested number of client identities.
func TestRunUsesTheConfiguredConcurrency(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Ops = 60
	cfg.Clients = 3
	seen := map[string]int{}
	var mu sync.Mutex
	sub := submitterFunc(func(id string, t msg.ReqType, s, r string, a int) client.Outcome {
		mu.Lock()
		seen[id]++
		mu.Unlock()
		return client.Outcome{Req: &msg.Request{Client: id}, OK: true, Result: "SUCCESS", Latency: time.Millisecond}
	})
	Run(cfg, sub)
	if len(seen) != 3 {
		t.Errorf("%d client identities issued operations, want 3: %v", len(seen), seen)
	}
	for id, n := range seen {
		if n == 0 {
			t.Errorf("client %s issued nothing", id)
		}
		if !strings.Contains(strings.Join(msg.ClientIDs(), ""), id) {
			t.Errorf("unknown client identity %q", id)
		}
	}
}

func TestRunUsesOutcomeLatencyAndOnlyAnsweredOperations(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Clients, cfg.Ops = 1, 5
	cfg.Mix = Mix{DepositChecking: 100}
	const failedLatency = 2*time.Millisecond + 875*time.Nanosecond
	const successLatency = 9*time.Millisecond + 250*time.Nanosecond
	wantMean := (failedLatency + successLatency) / 3
	for _, delay := range []time.Duration{0, 3 * time.Millisecond} {
		t.Run(delay.String(), func(t *testing.T) {
			outcomes := []client.Outcome{
				{OK: true, Result: "SUCCESS", Latency: 0},
				{OK: true, Result: "FAILED (insufficient checking)", Latency: failedLatency},
				{OK: true, Result: "SUCCESS", Latency: successLatency},
				{GaveUp: "no quorum", Latency: time.Hour},
			}
			calls := 0
			sub := submitterFunc(func(string, msg.ReqType, string, string, int) client.Outcome {
				// Scheduling/adapter delay belongs to workload elapsed, while
				// the hub's reported latency already ends at the reply quorum.
				time.Sleep(delay)
				out := outcomes[calls]
				calls++
				return out
			})
			res := Run(cfg, sub)
			if calls != 4 || res.Issued != 4 || res.Succeeded != 2 || res.Failed != 1 || res.NoReply != 1 || res.Skipped != 1 {
				t.Fatalf("answered, abandoned and skipped operations were miscounted: calls=%d result=%+v", calls, res)
			}
			if res.Mean != wantMean || res.Median != failedLatency || res.P99 != successLatency {
				t.Errorf("latencies must use exact Outcome values, including zero: mean=%s median=%s p99=%s", res.Mean, res.Median, res.P99)
			}
			if len(res.ByType) != 1 {
				t.Fatalf("got %d type rows, want one", len(res.ByType))
			}
			st := res.ByType[0]
			if len(st.latencies) != 3 || st.Mean != wantMean || st.P99 != successLatency || st.Issued != 4 || st.Succeeded != 2 || st.Failed != 1 || st.NoReply != 1 || st.Skipped != 1 {
				t.Errorf("per-type accounting differs from the same answered samples: %+v", st)
			}
			if res.Elapsed < time.Duration(calls)*delay {
				t.Errorf("elapsed %s excluded part of the %s submit-wrapper delay", res.Elapsed, time.Duration(calls)*delay)
			}
			wantThroughput := 0.0
			if res.Elapsed > 0 {
				wantThroughput = 3 / res.Elapsed.Seconds()
			}
			if res.Throughput != wantThroughput {
				t.Errorf("throughput = %v, want replied operations / unrounded elapsed = %v", res.Throughput, wantThroughput)
			}
			if res.FailureRate() != 0.5 {
				t.Errorf("failure rate = %v, want both the refusal and no reply / issued", res.FailureRate())
			}
		})
	}
}

type submitterFunc func(id string, t msg.ReqType, sender, receiver string, amount int) client.Outcome

func (f submitterFunc) Submit(id string, t msg.ReqType, sender, receiver string, amount int) client.Outcome {
	return f(id, t, sender, receiver, amount)
}
