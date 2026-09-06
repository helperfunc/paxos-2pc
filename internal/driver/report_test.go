package driver

// The report test. Driver.Report is the single place a set's report is
// rendered: --auto asks it for every section, and so does the printall prompt
// command. This test pins that -- that printall really is the --auto block --
// so the prompt cannot drift away from --auto by being formatted twice.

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
