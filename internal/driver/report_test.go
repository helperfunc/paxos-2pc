package driver

// The report tests. A set's report is rendered once, when the set completes,
// into an ordered list of (section, text); every mode then prints a selection
// of those bytes. --auto prints all of them, --auto --summary the result block
// and the datastore table, the prompt the result block, and the printall
// command all of them again. These tests pin the three ends of that: that
// printall really is the --auto block for the set -- byte for byte, driven
// through the --auto path itself rather than through a second call to the same
// formatting function -- that a benchmark run between the set and the command
// cannot change one byte of it, because nothing is queried a second time, and
// that --summary is a selection from the very same rendering rather than a
// second format.

import (
	"bytes"
	"strings"
	"testing"

	"pbftbank/internal/bench"
	"pbftbank/internal/client"
	"pbftbank/internal/testcase"
)

// demoSet loads one set of the demo file. Set 1 is the cheap one: five
// transfers and five reads, no faulty replica and no view change, so both
// tests get a full report for a fraction of a second of consensus.
func demoSet(t *testing.T, n int) testcase.Set {
	t.Helper()
	sets, err := testcase.Load("../../tests/demo.csv")
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range sets {
		if s.Number == n {
			return s
		}
	}
	t.Fatalf("demo.csv has no set %d", n)
	return testcase.Set{}
}

// set1Header is what Run prints before the report of the first demo set. The
// tests strip it to get at the report itself, and the fact that it matches at
// all says that nothing else was printed in between.
const set1Header = "\n#############################################################\n" +
	"Running set 1 (10 transactions)\n"

// reportOf strips the set header from a run's output and returns the report.
func reportOf(t *testing.T, out string) string {
	t.Helper()
	if !strings.HasPrefix(out, set1Header) {
		t.Fatalf("the run did not start with the set header:\n%s", out)
	}
	return strings.TrimPrefix(out, set1Header)
}

// TestPrintallRepeatsTheAutoReport holds the printall prompt command to its
// contract: for the set that finished most recently it prints exactly what
// --auto printed for that set.
//
// The comparison is against a real --auto run and not against a second call to
// the rendering function, which would only prove that the function is
// deterministic. The driver is run through Driver.Run with Auto set -- the path
// the command line takes -- so what it prints is the report as --auto prints
// it, whitespace, section order and all; printall is then asked for the same
// set and the two texts have to be identical, because both are the bytes that
// were rendered when the set completed.
func TestPrintallRepeatsTheAutoReport(t *testing.T) {
	cfg := testTune()
	cfg.Auto = true
	cl := NewMemCluster(false)
	defer cl.Close()
	hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
	var buf bytes.Buffer
	d := New(cfg, cl, hub, &buf)

	// Before any set has completed there is nothing to repeat, and printall
	// says so in one line rather than printing an empty report.
	d.PrintAll()
	if got := buf.String(); got != "no set has completed yet\n" {
		t.Fatalf("printall before the first set printed %q", got)
	}

	buf.Reset()
	if err := d.Run([]testcase.Set{demoSet(t, 1)}, strings.NewReader("")); err != nil {
		t.Fatal(err)
	}
	auto := reportOf(t, buf.String()) // what --auto printed after the set

	buf.Reset()
	d.PrintAll() // what the prompt prints when asked for it
	all := buf.String()

	if all != auto {
		t.Errorf("printall is not the --auto report\n--- auto ---\n%s\n--- printall ---\n%s", auto, all)
	}
	// And it really is the whole report, not an empty one that happens to
	// match: every section --auto prints is in it.
	for _, want := range []string{
		"=== Set 1 ===",
		"-- PrintDB --",
		"-- PrintStatus (all sequence numbers) --",
		"-- PrintView --",
		"-- PrintLog(n1) --",
		"-- PrintLog(n7) --",
	} {
		if !strings.Contains(all, want) {
			t.Errorf("printall printed no %q section", want)
		}
	}
}

// TestABenchmarkDoesNotChangeThePrintallReport is the reason the report is
// rendered when the set ends rather than when it is asked for. The bench prompt
// command flushes all seven replicas and seeds them with SmallBank accounts, so
// a printall that went back to the replicas would answer with the set's stored
// transaction results above a datastore, a status table and seven logs
// belonging to the benchmark -- a report whose two halves contradict each
// other. Replaying the rendering cannot do that, and the test holds it to the
// stronger statement: not one byte moves.
func TestABenchmarkDoesNotChangeThePrintallReport(t *testing.T) {
	if testing.Short() {
		t.Skip("the benchmark drives a few dozen consensus instances")
	}
	cfg := testTune()
	cl := NewMemCluster(false)
	defer cl.Close()
	hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
	var buf bytes.Buffer
	d := New(cfg, cl, hub, &buf)

	if _, err := d.RunSet(demoSet(t, 1)); err != nil {
		t.Fatal(err)
	}
	buf.Reset()
	d.PrintAll()
	before := buf.String()
	if !strings.Contains(before, "-- PrintLog(n7) --") {
		t.Fatalf("printall printed no report to compare against:\n%s", before)
	}

	bcfg := bench.DefaultConfig()
	bcfg.Ops, bcfg.Accounts, bcfg.Clients = 20, 8, 2
	if _, err := d.RunBench(bcfg); err != nil {
		t.Fatal(err)
	}

	buf.Reset()
	d.PrintAll()
	if after := buf.String(); after != before {
		t.Errorf("the benchmark changed the printall report\n--- before ---\n%s\n--- after ---\n%s",
			before, after)
	}

	// And the deployment really did move on, so the equality above is a
	// property of the replay and not of a benchmark that changed nothing:
	// printdb, which does ask the replicas, no longer answers with the table
	// the set's report holds.
	buf.Reset()
	d.PrintDB()
	live := buf.String()
	if strings.Contains(before, live) {
		t.Errorf("the benchmark left the datastore as the set had it, so the test proves nothing:\n%s", live)
	}
}

// TestSummaryPrintsTheResultBlockAndTheDatastoreOnly runs a set the way
// 'run --auto --summary' does and checks that what comes out is the result
// block and PrintDB, that none of the per-replica sections came with it, and
// that it is a selection from the same rendering printall replays rather than a
// second format: what --summary printed is the first two sections of that
// report, byte for byte, and the sections it left out are what follows them.
func TestSummaryPrintsTheResultBlockAndTheDatastoreOnly(t *testing.T) {
	cfg := testTune()
	cfg.Auto = true
	cfg.Summary = true
	cfg.Sets = []int{1}
	cl := NewMemCluster(false)
	defer cl.Close()
	hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
	var buf bytes.Buffer
	d := New(cfg, cl, hub, &buf)
	if err := d.Run([]testcase.Set{demoSet(t, 1)}, strings.NewReader("")); err != nil {
		t.Fatal(err)
	}
	out := buf.String()

	for _, want := range []string{
		"=== Set 1 ===",
		"(A, B, 1)", // the per-transaction result lines
		"transactions: 10, replied: 10, no reply: 0",
		"money conserved on every live replica: true",
		"-- PrintDB --",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("--auto --summary printed no %q", want)
		}
	}
	for _, unwanted := range []string{
		"-- PrintStatus",
		"PrintStatus(",
		"-- PrintView --",
		"-- PrintLog(",
		"-- PrintCheckpoints --",
	} {
		if strings.Contains(out, unwanted) {
			t.Errorf("--auto --summary printed %q, which it is supposed to leave out", unwanted)
		}
	}

	// The section list, exactly: the result block and one further section,
	// which is PrintDB.
	summary := reportOf(t, out)
	if n := strings.Count(summary, "\n-- "); n != 1 {
		t.Errorf("--auto --summary printed %d sections after the result block, want 1 (PrintDB)", n)
	}

	// The selection: the whole report, which printall replays, starts with
	// exactly what --summary printed and carries on with PrintStatus.
	buf.Reset()
	d.PrintAll()
	full := buf.String()
	if !strings.HasPrefix(full, summary) {
		t.Fatalf("--auto --summary is not the beginning of the report printall replays"+
			"\n--- summary ---\n%s\n--- full ---\n%s", summary, full)
	}
	if rest := strings.TrimPrefix(full, summary); !strings.HasPrefix(rest, "\n-- PrintStatus (all sequence numbers) --\n") {
		t.Errorf("the report does not carry on with PrintStatus where --summary stopped:\n%.200s", rest)
	}
}

// TestSummaryDoesNothingWithoutAuto is the other half of the flag's meaning.
// --auto is the only mode that prints a report without being asked to, so
// --summary on its own must leave the prompt's report exactly as it was: the
// result block before the prompt, and the whole report from printall.
func TestSummaryDoesNothingWithoutAuto(t *testing.T) {
	cfg := testTune()
	cfg.Summary = true
	cl := NewMemCluster(false)
	defer cl.Close()
	hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
	var buf bytes.Buffer
	d := New(cfg, cl, hub, &buf)
	if err := d.Run([]testcase.Set{demoSet(t, 1)}, strings.NewReader("printall\nquit\n")); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if strings.Count(out, "=== Set 1 ===") != 2 {
		t.Errorf("want the result block twice (before the prompt and from printall), got %d",
			strings.Count(out, "=== Set 1 ==="))
	}
	for _, want := range []string{"-- PrintStatus (all sequence numbers) --", "-- PrintView --", "-- PrintLog(n7) --"} {
		if !strings.Contains(out, want) {
			t.Errorf("printall printed no %q section with --summary set", want)
		}
	}
}
