// Package bench generates and measures the SmallBank workload. Every operation
// it issues is an ordinary signed client request that goes through the same
// consensus path as a transaction from a CSV test set; this package supplies
// the workload -- which accounts, which operations, in what proportions -- and
// the measurement of what came back. The state machine itself lives in
// internal/node/smallbank.go.
//
// SmallBank (Cahill, Rohm and Fekete, "Serializable isolation for snapshot
// databases", TODS 2009) models a retail bank. Each customer has a checking and
// a savings balance and six transaction types touch them:
//
//	Balance(N)              read-only: the customer's total holdings
//	DepositChecking(N, V)   add V to checking
//	TransactSavings(N, V)   add or remove V from savings, refusing to overdraw
//	Amalgamate(N1, N2)      move everything N1 holds into N2's checking
//	SendPayment(N1, N2, V)  move V from N1's checking to N2's, if it is there
//	WriteCheck(N, V)        take V out of checking, with a one unit penalty if
//	                        V exceeds the customer's total holdings
//
// Its defining feature is skew: a small hot set of accounts receives most of the
// accesses, so the leader is ordering conflicting operations rather than an
// embarrassingly parallel stream.
package bench

import (
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"time"

	"pbftbank/internal/client"
	"pbftbank/internal/msg"
)

// Config describes one benchmark run.
type Config struct {
	// Accounts is how many customers exist, Hot how many of them form the hot
	// set, and HotFraction the probability that an account access lands in it.
	Accounts    int
	Hot         int
	HotFraction float64
	// Checking and Savings are what each account is funded with before the run.
	Checking int
	Savings  int
	// Ops is how many operations to issue and Clients how many of the ten
	// client identities issue them concurrently. Each client is closed-loop, so
	// Clients is the offered concurrency.
	Ops     int
	Clients int
	// Mix is the operation mix in percent. It is normalised, so the weights do
	// not have to add up to a hundred.
	Mix Mix
	// MaxAmount bounds the value of a single operation.
	MaxAmount int
	Seed      int64
}

// Mix is the proportion of each transaction type.
type Mix struct {
	Amalgamate      int
	Balance         int
	DepositChecking int
	SendPayment     int
	TransactSavings int
	WriteCheck      int
}

// DefaultMix is the proportion SmallBank is usually run with: an even spread
// over the six types with the payment path weighted more heavily, because it is
// the one that both reads and writes two accounts.
func DefaultMix() Mix {
	return Mix{
		Amalgamate: 15, Balance: 15, DepositChecking: 15, SendPayment: 25,
		TransactSavings: 15, WriteCheck: 15,
	}
}

// DefaultConfig is a hundred accounts with a hot set of ten taking 90% of the
// accesses, which is the skew SmallBank is usually quoted at.
func DefaultConfig() Config {
	return Config{
		Accounts: 100, Hot: 10, HotFraction: 0.9,
		Checking: 1000, Savings: 1000,
		Ops: 200, Clients: msg.NumClients,
		Mix: DefaultMix(), MaxAmount: 50, Seed: 1,
	}
}

// Normalise fills in anything left at zero and clamps the rest.
func (c *Config) Normalise() {
	if c.Accounts <= 0 {
		c.Accounts = 100
	}
	if c.Hot <= 0 || c.Hot > c.Accounts {
		c.Hot = min(10, c.Accounts)
	}
	if c.HotFraction < 0 || c.HotFraction > 1 {
		c.HotFraction = 0.9
	}
	if c.Ops <= 0 {
		c.Ops = 200
	}
	if c.Clients <= 0 || c.Clients > msg.NumClients {
		c.Clients = msg.NumClients
	}
	if c.MaxAmount <= 0 {
		c.MaxAmount = 50
	}
	if c.Checking <= 0 {
		c.Checking = 1000
	}
	if c.Savings <= 0 {
		c.Savings = 1000
	}
	if c.Mix == (Mix{}) {
		c.Mix = DefaultMix()
	}
	if c.Seed == 0 {
		c.Seed = 1
	}
}

// Op is one generated operation.
type Op struct {
	Type     msg.ReqType
	Name     string
	Sender   string
	Receiver string
	Amount   int
	// Hot is true when the operation's primary account is in the hot set.
	Hot bool
}

// TypeStat is the per-transaction-type outcome.
type TypeStat struct {
	Name      string
	Issued    int
	Succeeded int
	Failed    int
	NoReply   int
	Skipped   int
	latencies []time.Duration
	Mean      time.Duration
	P99       time.Duration
}

// Result is what a run produced.
type Result struct {
	Cfg        Config
	Elapsed    time.Duration
	Issued     int
	Succeeded  int
	Failed     int
	NoReply    int
	Skipped    int // planned operations never issued after this client's NoReply
	Throughput float64
	Mean       time.Duration
	Median     time.Duration
	P99        time.Duration
	HotHits    int
	ByType     []TypeStat
}

// FailureRate is the share of operations that did not come back successful --
// both the ones the state machine refused, such as an overdraft, and the ones
// no quorum answered.
func (r Result) FailureRate() float64 {
	if r.Issued == 0 {
		return 0
	}
	return float64(r.Failed+r.NoReply) / float64(r.Issued)
}

// HotFraction is the measured share of operations whose primary account was
// hot, which should come out near the configured skew.
func (r Result) HotFraction() float64 {
	if r.Issued == 0 {
		return 0
	}
	return float64(r.HotHits) / float64(r.Issued)
}

// Generator produces the operation stream. It is deterministic given the seed.
type Generator struct {
	cfg     Config
	rnd     *rand.Rand
	weights []weighted
	total   int
}

type weighted struct {
	t    msg.ReqType
	name string
	w    int
}

// NewGenerator builds the workload generator.
func NewGenerator(cfg Config) *Generator {
	cfg.Normalise()
	g := &Generator{cfg: cfg, rnd: rand.New(rand.NewSource(cfg.Seed))}
	add := func(t msg.ReqType, name string, w int) {
		if w <= 0 {
			return
		}
		g.weights = append(g.weights, weighted{t, name, w})
		g.total += w
	}
	add(msg.OpAmalgamate, "Amalgamate", cfg.Mix.Amalgamate)
	add(msg.OpBalance, "Balance", cfg.Mix.Balance)
	add(msg.OpDepositChecking, "DepositChecking", cfg.Mix.DepositChecking)
	add(msg.OpSendPayment, "SendPayment", cfg.Mix.SendPayment)
	add(msg.OpTransactSavings, "TransactSavings", cfg.Mix.TransactSavings)
	add(msg.OpWriteCheck, "WriteCheck", cfg.Mix.WriteCheck)
	return g
}

// account picks an account, hot with probability HotFraction.
func (g *Generator) account() (int, bool) {
	if g.cfg.Hot > 0 && g.rnd.Float64() < g.cfg.HotFraction {
		return g.rnd.Intn(g.cfg.Hot), true
	}
	cold := g.cfg.Accounts - g.cfg.Hot
	if cold <= 0 {
		// Every account is hot, so the skew is trivially satisfied.
		return g.rnd.Intn(g.cfg.Accounts), true
	}
	return g.cfg.Hot + g.rnd.Intn(cold), false
}

// Next generates one operation.
func (g *Generator) Next() Op {
	pick := g.rnd.Intn(g.total)
	chosen := g.weights[0]
	for _, w := range g.weights {
		if pick < w.w {
			chosen = w
			break
		}
		pick -= w.w
	}
	a, hot := g.account()
	op := Op{Type: chosen.t, Name: chosen.name, Sender: accountName(a), Hot: hot}
	if chosen.t == msg.OpAmalgamate || chosen.t == msg.OpSendPayment {
		b := a
		for tries := 0; b == a && tries < 8 && g.cfg.Accounts > 1; tries++ {
			b, _ = g.account()
		}
		if b == a && g.cfg.Accounts > 1 {
			b = (a + 1) % g.cfg.Accounts
		}
		op.Receiver = accountName(b)
	}
	switch chosen.t {
	case msg.OpBalance, msg.OpAmalgamate:
		// No amount.
	case msg.OpTransactSavings:
		// SmallBank's savings transaction goes both ways, so the amount is
		// signed; a withdrawal that would overdraw the account is refused by
		// the state machine, which is where the benchmark's failures come from.
		op.Amount = g.rnd.Intn(2*g.cfg.MaxAmount+1) - g.cfg.MaxAmount
	default:
		op.Amount = 1 + g.rnd.Intn(g.cfg.MaxAmount)
	}
	return op
}

// accountName has to agree with internal/node's BenchAccountName; the test
// AccountNamesAgree pins them together.
func accountName(i int) string { return fmt.Sprintf("acct%d", i) }

// AccountName is the exported form, for callers that need to name an account.
func AccountName(i int) string { return accountName(i) }

// Submitter is the part of the client hub the benchmark needs. The driver
// passes the real hub; the tests pass a stub.
type Submitter interface {
	Submit(id string, t msg.ReqType, sender, receiver string, amount int) client.Outcome
}

// Run issues cfg.Ops operations through sub and measures what came back. The
// operations are generated up front, so the generator's determinism is not
// disturbed by how the workers interleave. Latency samples come from the
// client's verified reply quorum; elapsed includes the complete dispatch and
// outcome-collection interval, including work outside each client's timer.
// Statistics are aggregated after that interval.
func Run(cfg Config, sub Submitter) Result {
	cfg.Normalise()
	gen := NewGenerator(cfg)
	ops := make([]Op, cfg.Ops)
	for i := range ops {
		ops[i] = gen.Next()
	}

	outcomes := make([]client.Outcome, len(ops))
	res := Result{Cfg: cfg}
	ids := msg.ClientIDs()[:cfg.Clients]

	start := time.Now()
	var wg sync.WaitGroup
	for w, id := range ids {
		wg.Add(1)
		go func(worker int, cl string) {
			defer wg.Done()
			halted := false
			for i := worker; i < len(ops); i += cfg.Clients {
				op := ops[i]
				out := client.Outcome{Skipped: true}
				if !halted {
					out = sub.Submit(cl, op.Type, op.Sender, op.Receiver, op.Amount)
					halted = !out.OK
				}
				// Each worker owns distinct indexes; collection needs no
				// statistics lock between this reply and its next request.
				outcomes[i] = out
			}
		}(w, id)
	}
	wg.Wait()
	res.Elapsed = time.Since(start)

	byType := map[string]*TypeStat{}
	for i, op := range ops {
		out := outcomes[i]
		st, ok := byType[op.Name]
		if !ok {
			st = &TypeStat{Name: op.Name}
			byType[op.Name] = st
		}
		if !out.Skipped {
			st.Issued++
			res.Issued++
			if op.Hot {
				res.HotHits++
			}
		}
		switch {
		case out.Skipped:
			st.Skipped++
			res.Skipped++
		case !out.OK:
			st.NoReply++
			res.NoReply++
		case strings.HasPrefix(out.Result, "FAILED"):
			st.Failed++
			res.Failed++
			st.latencies = append(st.latencies, out.Latency)
		default:
			st.Succeeded++
			res.Succeeded++
			st.latencies = append(st.latencies, out.Latency)
		}
	}

	var all []time.Duration
	names := make([]string, 0, len(byType))
	for n := range byType {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		st := byType[n]
		all = append(all, st.latencies...)
		st.Mean, _, st.P99 = summarise(st.latencies)
		res.ByType = append(res.ByType, *st)
	}
	res.Mean, res.Median, res.P99 = summarise(all)
	if res.Elapsed > 0 {
		res.Throughput = float64(res.Succeeded+res.Failed) / res.Elapsed.Seconds()
	}
	return res
}

// summarise returns the mean, median and 99th percentile of a latency sample.
func summarise(xs []time.Duration) (mean, median, p99 time.Duration) {
	if len(xs) == 0 {
		return 0, 0, 0
	}
	sorted := append([]time.Duration(nil), xs...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	var sum time.Duration
	for _, x := range sorted {
		sum += x
	}
	mean = sum / time.Duration(len(sorted))
	median = sorted[len(sorted)/2]
	idx := len(sorted) * 99 / 100
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	p99 = sorted[idx]
	return
}
