package node

import (
	"testing"
	"time"

	"pbftbank/internal/keys"
	"pbftbank/internal/msg"
	"pbftbank/internal/transport"
)

// The SmallBank state machine, one transaction type at a time. Each of these
// drives a real consensus instance to execution, so what is checked is the
// effect the replicated state machine actually applies, not a direct call.

// newBenchNode returns a live replica with accounts seeded.
func newBenchNode(t *testing.T, accounts, checking, savings int) *Node {
	t.Helper()
	net := transport.NewNetwork()
	n := New("n2", net.Endpoint("n2"), false)
	n.Control(msg.ControlReq{Op: msg.OpFlush, Cfg: msg.SetConfig{
		Alive: true, ReplicaTimeoutMs: 60000,
		BenchAccounts: accounts, BenchChecking: checking, BenchSavings: savings,
	}})
	t.Cleanup(net.Close)
	return n
}

func benchRequest(t msg.ReqType, client, sender, receiver string, amount int, ts int64) *msg.Request {
	r := &msg.Request{Client: client, Type: t, Sender: sender, Receiver: receiver,
		Amount: amount, Timestamp: ts}
	r.Sig = keys.Sign(r)
	return r
}

// acct returns the two balances of a benchmark account.
func acct(n *Node, name string) (checking, savings int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.balances[msg.CheckingKey(name)], n.balances[msg.SavingsKey(name)]
}

// TestSeedingFundsTheAccounts checks the starting state a flush installs. It is
// the one piece of benchmark state that does not arrive through consensus, and
// every replica is handed the identical instruction, so it is an initial
// snapshot rather than an unordered write.
func TestSeedingFundsTheAccounts(t *testing.T) {
	n := newBenchNode(t, 3, 1000, 500)
	for i := 0; i < 3; i++ {
		c, s := acct(n, BenchAccountName(i))
		if c != 1000 || s != 500 {
			t.Errorf("%s = (%d, %d), want (1000, 500)", BenchAccountName(i), c, s)
		}
	}
	// And nothing was created for an account outside the population.
	if c, s := acct(n, BenchAccountName(9)); c != 0 || s != 0 {
		t.Errorf("acct9 = (%d, %d), want (0, 0)", c, s)
	}
	// The ten CSV clients are untouched by the seeding.
	if balanceOf(n, "A") != 10 {
		t.Errorf("client A = %d, want its usual 10", balanceOf(n, "A"))
	}
}

// TestEachTransactionTypesEffect walks the six types. The expectations are
// SmallBank's definitions, including the overdraft penalty, which is the one
// place the benchmark deliberately destroys money.
func TestEachTransactionTypesEffect(t *testing.T) {
	type want struct{ c0, s0, c1, s1 int }
	cases := []struct {
		name   string
		op     msg.ReqType
		amount int
		want   want
		result string
	}{
		{"DepositChecking", msg.OpDepositChecking, 40, want{1040, 500, 1000, 500}, "SUCCESS"},
		{"TransactSavings deposit", msg.OpTransactSavings, 40, want{1000, 540, 1000, 500}, "SUCCESS"},
		{"TransactSavings withdrawal", msg.OpTransactSavings, -40, want{1000, 460, 1000, 500}, "SUCCESS"},
		{"TransactSavings overdraw", msg.OpTransactSavings, -900, want{1000, 500, 1000, 500},
			"FAILED (insufficient savings)"},
		{"Amalgamate", msg.OpAmalgamate, 0, want{0, 0, 2500, 500}, "SUCCESS"},
		{"SendPayment", msg.OpSendPayment, 300, want{700, 500, 1300, 500}, "SUCCESS"},
		{"SendPayment beyond checking", msg.OpSendPayment, 2000, want{1000, 500, 1000, 500},
			"FAILED (insufficient checking)"},
		{"WriteCheck", msg.OpWriteCheck, 400, want{600, 500, 1000, 500}, "SUCCESS"},
		// 1600 is more than the 1500 the customer holds, so the cheque bounces
		// and costs an extra unit: 1000 - 1601.
		{"WriteCheck overdrawn", msg.OpWriteCheck, 1600, want{-601, 500, 1000, 500},
			"SUCCESS (overdrawn, penalty applied)"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n := newBenchNode(t, 2, 1000, 500)
			req := benchRequest(tc.op, "A", BenchAccountName(0), BenchAccountName(1), tc.amount, 1)
			drive(t, n, 1, req)
			if got := statusOf(n, 1); got != StatusE {
				t.Fatalf("status = %s, want E", got)
			}
			c0, s0 := acct(n, BenchAccountName(0))
			c1, s1 := acct(n, BenchAccountName(1))
			if c0 != tc.want.c0 || s0 != tc.want.s0 || c1 != tc.want.c1 || s1 != tc.want.s1 {
				t.Errorf("balances = (%d, %d) and (%d, %d), want (%d, %d) and (%d, %d)",
					c0, s0, c1, s1, tc.want.c0, tc.want.s0, tc.want.c1, tc.want.s1)
			}
			n.mu.Lock()
			res := n.applied[req.Digest()]
			n.mu.Unlock()
			if res.result != tc.result {
				t.Errorf("result = %q, want %q", res.result, tc.result)
			}
			if res.balance != tc.want.c0 {
				t.Errorf("the reply carries balance %d, want the sender's checking balance %d",
					res.balance, tc.want.c0)
			}
		})
	}
}

// TestBalanceReadsTotalHoldings covers the read-only type, on both the
// read-only path and the consensus fallback, which must agree.
func TestBalanceReadsTotalHoldings(t *testing.T) {
	net := transport.NewNetwork()
	defer net.Close()
	n := New("n2", net.Endpoint("n2"), false)
	n.Control(msg.ControlReq{Op: msg.OpFlush, Cfg: msg.SetConfig{
		Alive: true, ReplicaTimeoutMs: 60000,
		BenchAccounts: 2, BenchChecking: 700, BenchSavings: 300,
	}})
	replies := make(chan *msg.Reply, 8)
	net.Endpoint(msg.ClientEndpoint).SetHandler(func(e *msg.Envelope) {
		if e.Reply != nil {
			replies <- e.Reply
		}
	})

	req := benchRequest(msg.OpBalance, "A", BenchAccountName(0), "", 0, 1)
	n.Deliver(&msg.Envelope{Kind: msg.KindReadRequest, Request: req})
	select {
	case r := <-replies:
		if !r.ReadOnly {
			t.Error("the reply is not marked read-only")
		}
		if r.Balance != 1000 {
			t.Errorf("Balance = %d, want the total holdings 1000", r.Balance)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no reply to the read-only Balance")
	}

	// The same request through consensus has to give the same answer.
	drive(t, n, 1, benchRequest(msg.OpBalance, "B", BenchAccountName(0), "", 0, 1))
	n.mu.Lock()
	var got int
	for _, r := range n.applied {
		if r.client == "B" {
			got = r.balance
		}
	}
	n.mu.Unlock()
	if got != 1000 {
		t.Errorf("Balance through consensus = %d, want 1000", got)
	}
}

// TestAmalgamateAndSendPaymentConserveMoney is the invariant that does hold: the
// two transaction types that only move money leave the total alone, however
// many of them run.
func TestAmalgamateAndSendPaymentConserveMoney(t *testing.T) {
	const accounts = 6
	n := newBenchNode(t, accounts, 1000, 500)
	total := func() int {
		sum := 0
		for i := 0; i < accounts; i++ {
			c, s := acct(n, BenchAccountName(i))
			sum += c + s
		}
		return sum
	}
	start := total()
	if start != accounts*1500 {
		t.Fatalf("the accounts start with %d, want %d", start, accounts*1500)
	}
	seq := 0
	next := func(op msg.ReqType, from, to int, amount int) {
		seq++
		drive(t, n, seq, benchRequest(op, "A", BenchAccountName(from), BenchAccountName(to),
			amount, int64(seq)))
	}
	next(msg.OpSendPayment, 0, 1, 300)
	next(msg.OpAmalgamate, 1, 2, 0)
	next(msg.OpSendPayment, 2, 3, 900)
	next(msg.OpSendPayment, 3, 0, 5000) // refused, so it moves nothing
	next(msg.OpAmalgamate, 4, 5, 0)
	if got := total(); got != start {
		t.Errorf("the accounts hold %d after five conserving operations, want %d", got, start)
	}
}

// TestDepositsAndChequesMoveTheTotalDeliberately is the other half: the
// remaining types change the total, by exactly the amounts SmallBank defines,
// so a benchmark run is not checked for conservation.
func TestDepositsAndChequesMoveTheTotalDeliberately(t *testing.T) {
	n := newBenchNode(t, 1, 1000, 500)
	total := func() int {
		c, s := acct(n, BenchAccountName(0))
		return c + s
	}
	start := total()
	drive(t, n, 1, benchRequest(msg.OpDepositChecking, "A", BenchAccountName(0), "", 250, 1))
	if got := total() - start; got != 250 {
		t.Errorf("DepositChecking moved the total by %d, want 250", got)
	}
	drive(t, n, 2, benchRequest(msg.OpTransactSavings, "B", BenchAccountName(0), "", -100, 1))
	if got := total() - start; got != 150 {
		t.Errorf("after the savings withdrawal the total moved by %d, want 150", got)
	}
	// The customer holds 1650; a cheque for 2000 bounces and costs one extra.
	drive(t, n, 3, benchRequest(msg.OpWriteCheck, "C", BenchAccountName(0), "", 2000, 1))
	if got := total() - start; got != 150-2001 {
		t.Errorf("after the bounced cheque the total moved by %d, want %d", got, 150-2001)
	}
}
