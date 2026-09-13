package driver

import (
	"fmt"
	"time"

	"pbftbank/internal/bench"
	"pbftbank/internal/msg"
	"pbftbank/internal/testcase"
)

// The driver side of the SmallBank benchmark: bring the cluster up with seven
// honest replicas and a funded account population, run the workload through the
// ordinary client hub, and report what came back.

// benchSet is the "test set" a benchmark run happens in. It exists so that the
// benchmark goes through exactly the same flush as a CSV set -- same epoch, same
// per-set reset, same liveness configuration -- rather than through a second
// path that could drift away from it.
func benchSet() testcase.Set {
	return testcase.Set{Number: 0, Live: msg.NodeIDs(), AttackRaw: "[]"}
}

// RunBench funds the accounts, runs the workload and returns the measurement.
func (d *Driver) RunBench(cfg bench.Config) (bench.Result, error) {
	cfg.Normalise()
	// The accounts are seeded by the flush rather than by a warm-up workload.
	// Every replica is handed the identical instruction, so they all start from
	// the identical datastore -- which is what an initial snapshot is, and it
	// keeps the funding out of the measurement.
	prev := d.cfg.BenchAccounts
	prevC, prevS := d.cfg.BenchChecking, d.cfg.BenchSavings
	d.cfg.BenchAccounts, d.cfg.BenchChecking, d.cfg.BenchSavings = cfg.Accounts, cfg.Checking, cfg.Savings
	defer func() {
		d.cfg.BenchAccounts, d.cfg.BenchChecking, d.cfg.BenchSavings = prev, prevC, prevS
	}()

	if err := d.Flush(benchSet()); err != nil {
		return bench.Result{}, fmt.Errorf("setting the cluster up for the benchmark: %w", err)
	}
	res := bench.Run(cfg, d.hub)
	// Let the last certificates settle before anything reads the datastore.
	time.Sleep(250 * time.Millisecond)
	return res, nil
}

// BenchTotals sums the checking and savings balances of every benchmark account
// at one replica. It is what the money-conservation check is drawn from.
func (d *Driver) BenchTotals(id string) (checking, savings int, err error) {
	r, err := d.cluster.Control(id, msg.ControlReq{Op: msg.OpPrintBench})
	if err != nil {
		return 0, 0, err
	}
	for _, v := range r.BenchChecking {
		checking += v
	}
	for _, v := range r.BenchSavings {
		savings += v
	}
	return checking, savings, nil
}

// PrintBench renders a benchmark result.
func (d *Driver) PrintBench(res bench.Result) {
	c := res.Cfg
	d.printf("\n-- SmallBank benchmark --\n")
	d.printf("%d accounts (%d hot, %.0f%% of accesses), funded with %d checking and %d savings\n",
		c.Accounts, c.Hot, c.HotFraction*100, c.Checking, c.Savings)
	d.printf("%d operations from %d concurrent closed-loop clients, seed %d\n",
		c.Ops, c.Clients, c.Seed)
	d.printf("mix: Amalgamate %d, Balance %d, DepositChecking %d, SendPayment %d, "+
		"TransactSavings %d, WriteCheck %d\n",
		c.Mix.Amalgamate, c.Mix.Balance, c.Mix.DepositChecking, c.Mix.SendPayment,
		c.Mix.TransactSavings, c.Mix.WriteCheck)
	d.printf("\n")
	d.printf("elapsed:      %s\n", ms(res.Elapsed))
	d.printf("throughput:   %.1f operations/s\n", res.Throughput)
	d.printf("latency:      mean %s, median %s, p99 %s\n",
		ms(res.Mean), ms(res.Median), ms(res.P99))
	d.printf("outcomes:     %d succeeded, %d failed, %d unanswered (failure rate %.1f%%)\n",
		res.Succeeded, res.Failed, res.NoReply, res.FailureRate()*100)
	if res.Skipped > 0 {
		d.printf("              %d issued, %d skipped after a client received no reply\n", res.Issued, res.Skipped)
	}
	d.printf("hot-set share: %.1f%% of operations addressed the hot set (configured %.0f%%)\n",
		res.HotFraction()*100, c.HotFraction*100)

	d.printf("\n%-18s %7s %7s %7s %7s %7s %10s %10s\n",
		"transaction", "issued", "ok", "failed", "noreply", "skipped", "mean", "p99")
	for _, st := range res.ByType {
		d.printf("%-18s %7d %7d %7d %7d %7d %10s %10s\n",
			st.Name, st.Issued, st.Succeeded, st.Failed, st.NoReply, st.Skipped, ms(st.Mean), ms(st.P99))
	}

	// Money is only conserved over the transactions that move it; the deposits
	// and the cheque penalty change the total on purpose, so the report states
	// the totals rather than claiming an invariant that does not hold.
	d.printf("\n%-6s %12s %12s %12s\n", "node", "checking", "savings", "total")
	for _, id := range msg.NodeIDs() {
		ch, sa, err := d.BenchTotals(id)
		if err != nil {
			d.printf("%-6s <unreachable: %v>\n", id, err)
			continue
		}
		d.printf("%-6s %12d %12d %12d\n", id, ch, sa, ch+sa)
	}
	d.printf("(DepositChecking and TransactSavings add money and WriteCheck removes it, " +
		"so the total is not an invariant of a SmallBank run; the seven rows must agree " +
		"with each other, which is the property that matters.)\n")
}

func ms(d time.Duration) string {
	return fmt.Sprintf("%.1fms", float64(d)/float64(time.Millisecond))
}
