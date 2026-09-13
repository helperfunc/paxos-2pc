package driver

import (
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"paxosbank/internal/client"
	"paxosbank/internal/hrtime"
	"paxosbank/internal/msg"
)

// This file implements the spec's second bonus part: a SmallBank benchmark
// driven through the same consensus path as the CSV transactions.

// BenchOptions configures one benchmark run.
type BenchOptions struct {
	Accounts    int     // SmallBank accounts, named sb0..sbN-1
	Hot         int     // how many of them make up the hot set
	Skew        float64 // fraction of account picks that land in the hot set
	Ops         int     // operations to measure
	Concurrency int     // client threads submitting in parallel
	Initial     int     // checking and savings each account is funded with
	Seed        int64
}

// Defaults fills in the standard workload for any field left at zero.
func (o *BenchOptions) Defaults() {
	if o.Accounts <= 0 {
		o.Accounts = 100
	}
	if o.Hot <= 0 {
		o.Hot = 10
	}
	if o.Hot > o.Accounts {
		o.Hot = o.Accounts
	}
	if o.Skew <= 0 {
		o.Skew = 0.9
	}
	if o.Ops <= 0 {
		o.Ops = 500
	}
	if o.Concurrency <= 0 {
		o.Concurrency = 10
	}
	if o.Initial <= 0 {
		o.Initial = 1000
	}
	if o.Seed == 0 {
		o.Seed = 1
	}
}

// BenchResult is what one benchmark run measured.
type BenchResult struct {
	Opts        BenchOptions
	Ops         int // operations submitted
	Committed   int // replied success
	Aborted     int // replied failed: the account did not cover the transaction
	NoReply     int // the client gave up
	Elapsed     time.Duration
	Throughput  float64 // committed operations per second
	Mean        time.Duration
	Median      time.Duration
	P99         time.Duration
	HotFraction float64        // measured share of operations addressing the hot set
	ByType      map[string]int // operations generated of each type
	WarmupFail  int
}

// AbortRate is the share of operations that did not commit.
func (b BenchResult) AbortRate() float64 {
	if b.Ops == 0 {
		return 0
	}
	return float64(b.Aborted+b.NoReply) / float64(b.Ops)
}

// benchGen generates the SmallBank operation mix. The account picks are
// skewed: a Skew share of them address the hot set, which is what makes the
// workload contend.
type benchGen struct {
	opts BenchOptions
	rng  *rand.Rand
	hot  int // operations whose account was drawn from the hot set
	n    int
}

func newBenchGen(o BenchOptions) *benchGen {
	return &benchGen{opts: o, rng: rand.New(rand.NewSource(o.Seed))}
}

// account draws one account, honouring the skew.
func (g *benchGen) account(hot *bool) string {
	if g.opts.Hot >= g.opts.Accounts || g.rng.Float64() < g.opts.Skew {
		if hot != nil {
			*hot = true
		}
		return acctName(g.rng.Intn(g.opts.Hot))
	}
	cold := g.opts.Accounts - g.opts.Hot
	return acctName(g.opts.Hot + g.rng.Intn(cold))
}

func acctName(i int) string { return fmt.Sprintf("sb%d", i) }

// other draws a second, different account.
func (g *benchGen) other(not string) string {
	for i := 0; i < 8; i++ {
		if a := g.account(nil); a != not {
			return a
		}
	}
	return acctName((g.rng.Intn(g.opts.Accounts) + 1) % g.opts.Accounts)
}

// Next returns the next transaction of the workload. The mix is SmallBank's
// usual one: SendPayment 25 %, the other five 15 % each.
func (g *benchGen) Next() msg.Txn {
	g.n++
	isHot := false
	a := g.account(&isHot)
	if isHot {
		g.hot++
	}
	amt := 1 + g.rng.Intn(50)
	switch p := g.rng.Intn(100); {
	case p < 15:
		return msg.Txn{Op: msg.OpAmalgamate, From: a, To: g.other(a)}
	case p < 30:
		return msg.Txn{Op: msg.OpBalance, From: a}
	case p < 45:
		return msg.Txn{Op: msg.OpDepositChecking, From: a, Amt: amt}
	case p < 60:
		return msg.Txn{Op: msg.OpTransactSavings, From: a, Amt: amt - 25}
	case p < 75:
		return msg.Txn{Op: msg.OpWriteCheck, From: a, Amt: amt}
	default:
		return msg.Txn{Op: msg.OpSendPayment, From: a, To: g.other(a), Amt: amt}
	}
}

// HotFraction is the share of the transactions generated so far whose account
// came from the hot set.
func (g *benchGen) HotFraction() float64 {
	if g.n == 0 {
		return 0
	}
	return float64(g.hot) / float64(g.n)
}

// Bench runs the SmallBank benchmark against the cluster: it reconnects every
// replica, funds the accounts through consensus, and then drives Ops
// operations through the leader from Concurrency closed-loop client threads.
func (r *Runner) Bench(o BenchOptions) (BenchResult, error) {
	o.Defaults()
	res := BenchResult{Opts: o, ByType: map[string]int{}}
	if r.runningSet {
		return res, fmt.Errorf("set %d is unfinished; finish or skip it before running a benchmark", r.lastSet)
	}

	for _, id := range r.cluster.Nodes() {
		if err := r.setLive(id, true); err != nil {
			return res, err
		}
	}
	time.Sleep(r.opts.SettleAfterLive)

	ids := r.opts.Clients
	if o.Concurrency < len(ids) {
		ids = ids[:o.Concurrency]
	}
	if len(ids) == 0 {
		return res, nil
	}

	// Fund the accounts. This goes through the log like everything else, so
	// that the benchmark measures a system holding real state; it is not part
	// of the measurement.
	r.printf("\nbenchmark: funding %d accounts with %d in checking and in savings\n",
		o.Accounts, o.Initial)
	warmup := make([]msg.Txn, 0, 2*o.Accounts)
	for i := 0; i < o.Accounts; i++ {
		warmup = append(warmup,
			msg.Txn{Op: msg.OpDepositChecking, From: acctName(i), Amt: o.Initial},
			msg.Txn{Op: msg.OpTransactSavings, From: acctName(i), Amt: o.Initial})
	}
	res.WarmupFail = r.runBenchOps(ids, warmup, nil)

	gen := newBenchGen(o)
	ops := make([]msg.Txn, 0, o.Ops)
	for i := 0; i < o.Ops; i++ {
		t := gen.Next()
		ops = append(ops, t)
		res.ByType[t.Op]++
	}
	res.HotFraction = gen.HotFraction()
	res.Ops = len(ops)

	lat := make([]time.Duration, 0, len(ops))
	var mu sync.Mutex
	// hrtime, not time.Now: in process the whole measured phase can finish
	// inside one tick of the Windows system timer, which reads as zero.
	start := hrtime.Now()
	r.runBenchOps(ids, ops, func(out client.Outcome) {
		mu.Lock()
		defer mu.Unlock()
		switch out.Result {
		case msg.ResultSuccess:
			res.Committed++
			lat = append(lat, out.Latency)
		case client.NoReply:
			res.NoReply++
		default:
			res.Aborted++
			lat = append(lat, out.Latency)
		}
	})
	res.Elapsed = hrtime.Since(start)

	// The measurement stops at the last reply; let the backups catch up before
	// anyone prints the datastore, exactly as a test set does.
	r.waitConverge(r.opts.ConvergeTimeout)

	if res.Elapsed > 0 {
		res.Throughput = float64(res.Committed) / res.Elapsed.Seconds()
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	if len(lat) > 0 {
		var sum time.Duration
		for _, d := range lat {
			sum += d
		}
		res.Mean = sum / time.Duration(len(lat))
		res.Median = lat[len(lat)/2]
		// floor(99n/100) is always a valid index for n >= 1.
		res.P99 = lat[(len(lat)*99)/100]
	}
	return res, nil
}

// runBenchOps submits ops from len(ids) closed-loop client threads and returns
// how many did not commit. Each thread takes the next operation as soon as its
// previous one has been answered, which is what keeps the leader busy.
func (r *Runner) runBenchOps(ids []string, ops []msg.Txn, each func(client.Outcome)) int {
	var next, failed int64
	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			for {
				i := int(atomic.AddInt64(&next, 1)) - 1
				if i >= len(ops) {
					return
				}
				out := <-r.clients.SubmitAs(id, ops[i])
				if out.Result != msg.ResultSuccess {
					atomic.AddInt64(&failed, 1)
				}
				if each != nil {
					each(out)
				}
			}
		}(id)
	}
	wg.Wait()
	return int(failed)
}

// PrintBench prints the benchmark report.
func (r *Runner) PrintBench(res BenchResult) {
	o := res.Opts
	r.printf("\n-- SmallBank benchmark --\n")
	r.printf("  %d accounts (%d hot), skew %.2f, %d operations, %d client threads\n",
		o.Accounts, o.Hot, o.Skew, res.Ops, o.Concurrency)
	if res.WarmupFail > 0 {
		r.printf("  WARNING: %d of the %d funding operations did not commit\n",
			res.WarmupFail, 2*o.Accounts)
	}
	types := make([]string, 0, len(res.ByType))
	for k := range res.ByType {
		types = append(types, k)
	}
	sort.Strings(types)
	r.printf("  mix:")
	for _, k := range types {
		r.printf(" %s=%d", k, res.ByType[k])
	}
	r.printf("\n  hot-set share of operations: %.1f%% (asked for %.1f%%)\n",
		100*res.HotFraction, 100*o.Skew)
	r.printf("  wall %.2fs, throughput %.1f committed ops/s\n",
		res.Elapsed.Seconds(), res.Throughput)
	r.printf("  latency mean %.2f ms, median %.2f ms, p99 %.2f ms\n",
		benchMS(res.Mean), benchMS(res.Median), benchMS(res.P99))
	r.printf("  committed %d, aborted %d, no reply %d, abort rate %.1f%%\n",
		res.Committed, res.Aborted, res.NoReply, 100*res.AbortRate())
}

func benchMS(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
