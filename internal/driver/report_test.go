package driver

// The two report tests. Driver.Report is the single place a set's report is
// rendered: --auto asks it for every section, --auto --summary asks it for the
// result block and the datastore table, and the printall prompt command asks
// it for every section again. These tests pin both ends of that -- that
// printall really is the --auto block, and that --summary really does leave
// out everything it says it leaves out -- so neither can drift away from the
// other by being formatted twice.

import (
	"bytes"
	"strings"
	"testing"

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

// TestPrintallRepeatsTheAutoReport holds the printall prompt command to its
// contract: for the set that finished most recently it prints exactly what
// --auto prints for that set. The replicas are quiesced before the report is
// collected, so a second pass over them has to render the same text, and the
// two are compared byte for byte.
func TestPrintallRepeatsTheAutoReport(t *testing.T) {
	cfg := testTune()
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

	res, err := d.RunSet(demoSet(t, 1))
	if err != nil {
		t.Fatal(err)
	}
	buf.Reset()
	d.Report(res, AllSections) // what --auto prints after the set
	auto := buf.String()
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

// TestSummaryPrintsTheResultBlockAndTheDatastoreOnly runs a set the way
// 'run --auto --summary' does and checks that what comes out is the result
// block and PrintDB, and that none of the per-replica sections came with it.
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
