package driver_test

import (
	"bytes"
	"regexp"
	"strings"
	"testing"
	"time"

	"paxosbank/internal/driver"
	"paxosbank/internal/node"
	"paxosbank/internal/testcase"
)

// A set report is written in one place, and --auto, --auto --summary and the
// prompt's printall are three views of it. These two tests pin what each of
// them shows: printall the whole of it, --summary the transactions and the
// datastore alone, and --auto - which the baseline test covers line by line -
// every section in the order it has always had.

// reportRunner builds an in-process cluster and a runner over it. Everything
// the caller does not set is what the driver's own tests use; the replicas are
// started with the checkpoint period the runner was told about, exactly as the
// real driver starts them.
func reportRunner(t *testing.T, opts driver.Options) (*driver.Runner, *bytes.Buffer) {
	t.Helper()
	buf := &bytes.Buffer{}
	cluster := driver.NewMemCluster(node.Config{
		Clients:          clients,
		InitialBalance:   10,
		Tick:             10 * time.Millisecond,
		ElectionTimeout:  150 * time.Millisecond,
		PrepareQuiet:     80 * time.Millisecond,
		Retransmit:       100 * time.Millisecond,
		SyncEvery:        200 * time.Millisecond,
		CheckpointPeriod: opts.CheckpointPeriod,
	}, nodeIDs)
	opts.Cluster = cluster
	opts.Clients = clients
	opts.Out = buf
	opts.ClientTimeout = time.Second
	opts.MaxSends = 5
	opts.SettleAfterLive = 150 * time.Millisecond
	opts.ConvergeTimeout = 15 * time.Second
	r := driver.NewRunner(opts)
	t.Cleanup(func() {
		r.Close()
		_ = cluster.Close()
		if t.Failed() {
			t.Logf("driver output:\n%s", buf.String())
		}
	})
	return r, buf
}

// sectionHeaders returns the sections of a report in order. The per-replica
// state PrintLog puts in its own header is cut off, since it varies per run.
func sectionHeaders(report string) []string {
	var out []string
	for _, l := range strings.Split(report, "\n") {
		l = strings.TrimRight(l, " \t\r")
		if !strings.HasPrefix(l, "-- ") {
			continue
		}
		if i := strings.Index(l, " -- ("); i >= 0 {
			l = l[:i+3]
		}
		out = append(out, l)
	}
	return out
}

// reportSection returns one section of a report: its header and the indented
// body under it, up to the blank line that ends it.
func reportSection(report, header string) string {
	i := strings.Index(report, header)
	if i < 0 {
		return ""
	}
	rest := report[i:]
	if j := strings.Index(rest, "\n\n"); j >= 0 {
		return rest[:j]
	}
	return rest
}

// sameSections compares two section lists, and says how they differ.
func sameSections(t *testing.T, what string, got, want []string) {
	t.Helper()
	if strings.Join(got, "\n") == strings.Join(want, "\n") {
		return
	}
	t.Errorf("%s printed the sections\n  %s\nwant\n  %s",
		what, strings.Join(got, "\n  "), strings.Join(want, "\n  "))
}

// reSummaryReplied is the "N/M replied" line that closes the transactions
// block, which --summary has to keep.
var reSummaryReplied = regexp.MustCompile(`\n  \d+/\d+ replied`)

// TestPrintAllRepeatsTheAutoReport drives the prompt the way printall will be
// used - with the commands piped in on stdin - and checks that what printall
// prints is the block --auto dumps after a set. The prompt's own report has
// none of the print functions in it, because they are commands there; printall
// has all of them, in the order and the format --auto prints them in, over the
// results of the set that ran, not of a fresh measurement; and before any set
// has completed it says so in one line.
func TestPrintAllRepeatsTheAutoReport(t *testing.T) {
	one := []testcase.Set{set(1, nodeIDs, txn("A", "B", 1), txn("C", "D", 1))}

	// The same set under --auto, as the comparison target.
	auto, autoBuf := reportRunner(t, driver.Options{Sets: one, Auto: true})
	if err := auto.Run(strings.NewReader("")); err != nil {
		t.Fatalf("auto run: %v", err)
	}

	// And at the prompt, with printall asked for before and after the set.
	repl, replBuf := reportRunner(t, driver.Options{Sets: one})
	if err := repl.Run(strings.NewReader("printall\nnext\nprintall\nquit\n")); err != nil {
		t.Fatalf("prompt run: %v", err)
	}
	// One chunk of output per prompt: the help, then what each of the four
	// commands printed. The last of them, quit, prints nothing but the final
	// report.
	chunks := strings.Split(replBuf.String(), "paxos> ")
	if len(chunks) != 5 {
		t.Fatalf("the prompt was shown %d times, want 4:\n%s", len(chunks)-1, replBuf.String())
	}
	first, setReport, all := chunks[1], chunks[2], chunks[3]

	if !strings.Contains(first, "no set has completed yet") {
		t.Errorf("printall before any set printed %q, want the one-line message", first)
	}
	sameSections(t, "printall before any set has completed", sectionHeaders(first), nil)
	sameSections(t, "the prompt's own report of a set", sectionHeaders(setReport),
		[]string{"-- transactions --"})
	sameSections(t, "printall", sectionHeaders(all), sectionHeaders(autoBuf.String()))

	// The transactions are the set's own, printed again rather than measured
	// again, so that block has to come back out unchanged.
	got := reportSection(all, "-- transactions --")
	want := reportSection(setReport, "-- transactions --")
	if got != want {
		t.Errorf("printall reported the transactions as\n%s\nthe set reported them as\n%s", got, want)
	}
}

// TestSummaryReportsOnlyTheTransactionsAndTheDatastore checks the --summary
// filter from both sides on the same set: with it a set reports its
// transactions and its datastore and nothing else, and without it the very
// same run reports every print function, PrintCheckpoints included, since
// checkpointing is on here.
func TestSummaryReportsOnlyTheTransactionsAndTheDatastore(t *testing.T) {
	one := []testcase.Set{set(1, nodeIDs, txn("A", "B", 1), txn("C", "D", 1))}

	summary, sumBuf := reportRunner(t,
		driver.Options{Sets: one, Auto: true, Summary: true, CheckpointPeriod: 1})
	if err := summary.Run(strings.NewReader("")); err != nil {
		t.Fatalf("--auto --summary run: %v", err)
	}
	out := sumBuf.String()
	sameSections(t, "--auto --summary", sectionHeaders(out),
		[]string{"-- transactions --", "-- PrintDB --"})
	if !reSummaryReplied.MatchString(out) {
		t.Errorf("--auto --summary dropped the \"N/M replied\" line:\n%s", out)
	}
	if !strings.Contains(out, "FINAL REPORT") {
		t.Errorf("--auto --summary dropped the final report:\n%s", out)
	}

	full, fullBuf := reportRunner(t, driver.Options{Sets: one, Auto: true, CheckpointPeriod: 1})
	if err := full.Run(strings.NewReader("")); err != nil {
		t.Fatalf("--auto run: %v", err)
	}
	want := []string{
		"-- transactions --",
		"-- PrintDB --",
		"-- PrintCheckpoints --",
		"-- PrintView --",
		"-- PrintStatus (all sequence numbers) --",
	}
	for _, id := range nodeIDs {
		want = append(want, "-- PrintLog "+id+" --")
	}
	sameSections(t, "--auto without --summary", sectionHeaders(fullBuf.String()), want)
}
