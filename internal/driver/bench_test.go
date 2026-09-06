package driver

import (
	"bytes"
	"strings"
	"testing"

	"pbftbank/internal/bench"
	"pbftbank/internal/client"
	"pbftbank/internal/msg"
)

// The benchmark end to end: a real seven-replica cluster, the real client hub,
// and the real consensus path. internal/bench pins the workload and
// internal/node the state machine; these check that the two meet.

func benchDriver(t *testing.T, tune func(*Config)) (*Driver, Cluster, *bytes.Buffer) {
	t.Helper()
	cfg := testTune()
	if tune != nil {
		tune(&cfg)
	}
	cl := NewMemCluster(false)
	t.Cleanup(cl.Close)
	hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
	var out bytes.Buffer
	return New(cfg, cl, hub, &out), cl, &out
}

// TestTheBenchmarkRunsThroughConsensus is the whole claim of this item: the
// SmallBank operations are ordinary requests, so they are ordered and executed
// like everything else and every replica ends with the identical accounts.
func TestTheBenchmarkRunsThroughConsensus(t *testing.T) {
	if testing.Short() {
		t.Skip("the benchmark drives a few hundred consensus instances")
	}
	d, cl, _ := benchDriver(t, nil)
	cfg := bench.DefaultConfig()
	cfg.Ops = 120
	cfg.Accounts = 40
	res, err := d.RunBench(cfg)
	if err != nil {
		t.Fatal(err)
	}

	if res.Issued != cfg.Ops {
		t.Errorf("issued %d operations, want %d", res.Issued, cfg.Ops)
	}
	if res.NoReply != 0 {
		t.Errorf("%d operations went unanswered on a healthy cluster", res.NoReply)
	}
	if res.Throughput <= 0 || res.Mean <= 0 {
		t.Errorf("throughput %v, mean latency %v", res.Throughput, res.Mean)
	}
	if hf := res.HotFraction(); hf < 0.85 || hf > 0.95 {
		t.Errorf("hot-set share %.2f, want about the configured %.2f", hf, cfg.HotFraction)
	}
	if len(res.ByType) != 6 {
		t.Errorf("the run covered %d transaction types, want 6", len(res.ByType))
	}

	// Every replica has to end with the identical accounts: that is the point
	// of running the workload through consensus rather than against one node.
	type totals struct{ c, s int }
	var ref totals
	for i, id := range msg.NodeIDs() {
		c, s, err := d.BenchTotals(id)
		if err != nil {
			t.Fatalf("%s: %v", id, err)
		}
		if i == 0 {
			ref = totals{c, s}
			continue
		}
		if (totals{c, s}) != ref {
			t.Errorf("%s holds (%d, %d) but n1 holds (%d, %d)", id, c, s, ref.c, ref.s)
		}
	}
	if ref.c+ref.s == 0 {
		t.Error("the accounts are empty, so nothing was executed")
	}

	// Per-account agreement, not just the totals -- two replicas could sum to
	// the same figure from different states.
	first, err := cl.Control("n1", msg.ControlReq{Op: msg.OpPrintBench})
	if err != nil {
		t.Fatal(err)
	}
	if len(first.BenchChecking) != cfg.Accounts {
		t.Fatalf("n1 reports %d accounts, want %d", len(first.BenchChecking), cfg.Accounts)
	}
	for _, id := range msg.NodeIDs()[1:] {
		r, err := cl.Control(id, msg.ControlReq{Op: msg.OpPrintBench})
		if err != nil {
			t.Fatal(err)
		}
		if !equalInts(r.BenchChecking, first.BenchChecking) || !equalInts(r.BenchSavings, first.BenchSavings) {
			t.Errorf("%s disagrees with n1 about the accounts", id)
		}
	}
}

// TestTheConservingMixConservesMoney runs the benchmark restricted to the two
// transaction types that only move money, and requires that the total is
// exactly what the accounts were funded with. The full mix deliberately creates
// and destroys money, so this is the subset the invariant applies to.
func TestTheConservingMixConservesMoney(t *testing.T) {
	if testing.Short() {
		t.Skip("the benchmark drives a few hundred consensus instances")
	}
	d, _, _ := benchDriver(t, nil)
	cfg := bench.DefaultConfig()
	cfg.Ops = 120
	cfg.Accounts = 30
	cfg.Checking, cfg.Savings = 500, 500
	cfg.Mix = bench.Mix{Amalgamate: 50, SendPayment: 50}
	res, err := d.RunBench(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if res.NoReply != 0 {
		t.Errorf("%d operations went unanswered", res.NoReply)
	}
	want := cfg.Accounts * (cfg.Checking + cfg.Savings)
	for _, id := range msg.NodeIDs() {
		c, s, err := d.BenchTotals(id)
		if err != nil {
			t.Fatalf("%s: %v", id, err)
		}
		if c+s != want {
			t.Errorf("%s holds %d after a workload of Amalgamate and SendPayment only, want %d",
				id, c+s, want)
		}
	}
}

// TestPrintBenchReportsTheMeasurement covers the report the prompt command and
// the subcommand both print.
func TestPrintBenchReportsTheMeasurement(t *testing.T) {
	if testing.Short() {
		t.Skip("the benchmark drives a few hundred consensus instances")
	}
	d, _, out := benchDriver(t, nil)
	cfg := bench.DefaultConfig()
	cfg.Ops = 40
	cfg.Accounts = 20
	res, err := d.RunBench(cfg)
	if err != nil {
		t.Fatal(err)
	}
	d.PrintBench(res)
	got := out.String()
	for _, want := range []string{
		"-- SmallBank benchmark --",
		"throughput:", "latency:", "mean", "median", "p99",
		"failure rate", "hot-set share",
		"Amalgamate", "Balance", "DepositChecking", "SendPayment", "TransactSavings", "WriteCheck",
		"checking", "savings",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("the benchmark report does not contain %q:\n%s", want, got)
		}
	}
}

// TestTheBenchmarkLeavesTheClusterUsable checks the one operational property
// the prompt command needs: the benchmark flushes the cluster like any set, so
// a CSV set run afterwards is unaffected by it.
func TestTheBenchmarkLeavesTheClusterUsable(t *testing.T) {
	if testing.Short() {
		t.Skip("the benchmark drives a few hundred consensus instances")
	}
	d, _, _ := benchDriver(t, nil)
	cfg := bench.DefaultConfig()
	cfg.Ops = 40
	cfg.Accounts = 20
	if _, err := d.RunBench(cfg); err != nil {
		t.Fatal(err)
	}
	set := loadSet(t, "../../tests/testcases.csv", 1)
	res, err := d.RunSet(set)
	if err != nil {
		t.Fatal(err)
	}
	want := testcasesExpected[1].balances["n1"]
	for _, id := range msg.NodeIDs() {
		if got := res.Balances[id]; !equalInts(got, want) {
			t.Errorf("after the benchmark, set 1 leaves %s with %v, want %v", id, got, want)
		}
	}
	// And the benchmark's accounts are gone: the flush cleared them.
	for _, id := range msg.NodeIDs() {
		c, s, err := d.BenchTotals(id)
		if err != nil {
			t.Fatal(err)
		}
		if c != 0 || s != 0 {
			t.Errorf("%s still holds benchmark accounts (%d, %d) after a CSV set", id, c, s)
		}
	}
}
