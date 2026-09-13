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

// A set report is rendered in one place, once, when the set completes, and
// --auto, --auto --summary and the prompt's printall are three selections from
// what was rendered. These tests pin what each of them shows: printall the
// whole of it - byte for byte the block --auto printed, and still that block
// after a benchmark has moved the live system on - --summary the transactions
// and the datastore alone, and --auto, which the baseline test covers line by
// line, every section in the order it has always had.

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

// autoBlock cuts the report of the set out of the output of an --auto run:
// everything from the transactions of the set to the line that closes the run.
// The run must have had exactly one set for that to be the whole of it.
func autoBlock(t *testing.T, out string) string {
	t.Helper()
	i := strings.Index(out, "\n-- transactions --")
	j := strings.Index(out, "\nAll ")
	if i < 0 || j < i {
		t.Fatalf("no set report found in the --auto output:\n%s", out)
	}
	return out[i:j]
}

// chunks splits the output of a prompt run into what was printed after each
// prompt: chunk 0 is the help, and chunk i what the i-th command printed
// (followed by the banner the prompt prints before asking for the next one).
func promptChunks(t *testing.T, out string, commands int) []string {
	t.Helper()
	cs := strings.Split(out, "paxos> ")
	if len(cs) != commands+1 {
		t.Fatalf("the prompt was shown %d times, want %d:\n%s", len(cs)-1, commands, out)
	}
	return cs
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
	chunks := promptChunks(t, replBuf.String(), 4)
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

// TestPrintAllReplaysTheAutoBlockByteForByte is the property printall exists
// for. The comparison target is the block a real --auto run printed, cut out
// of that run's own output, and printall is asked for in the same process
// straight afterwards: what it prints has to be that block byte for byte, not
// a re-rendering of it that happens to look the same up to timings and event
// order.
func TestPrintAllReplaysTheAutoBlockByteForByte(t *testing.T) {
	one := []testcase.Set{set(1, nodeIDs, txn("A", "B", 1), txn("C", "D", 1))}
	// With checkpointing on, so that every section --auto can print is in the
	// block being compared.
	r, buf := reportRunner(t, driver.Options{Sets: one, Auto: true, CheckpointPeriod: 1})
	if err := r.Run(strings.NewReader("")); err != nil {
		t.Fatalf("auto run: %v", err)
	}
	want := autoBlock(t, buf.String())
	if !strings.Contains(want, "-- PrintLog "+nodeIDs[len(nodeIDs)-1]+" --") {
		t.Fatalf("the --auto block is not a whole report:\n%s", want)
	}

	mark := buf.Len()
	r.PrintAll()
	got := buf.String()[mark:]
	if got != want {
		t.Errorf("printall printed\n%s\n---- but --auto printed ----\n%s", got, want)
	}
}

// TestPrintAllIsUnaffectedByABench is the defect that made printall a hybrid:
// it replayed the set's transactions but queried the replicas again for the
// print sections, so anything that changed the deployment in between made the
// two halves of the block contradict each other. Here the benchmark is that
// something - it reconnects every replica and drives its own operations
// through the log - and printall has to keep printing the report of set 1: the
// same bytes as before the bench, still marking the replica the set left
// disconnected, while a live printdb in the same run no longer does.
func TestPrintAllIsUnaffectedByABench(t *testing.T) {
	// n5 sits out set 1, so the set's PrintDB marks it with a *.
	live := []string{"n1", "n2", "n3", "n4"}
	one := []testcase.Set{set(1, live, txn("A", "B", 1), txn("C", "D", 1))}
	r, buf := reportRunner(t, driver.Options{Sets: one})

	cmds := "next\nprintall\nbench ops=6 accounts=2 hot=1 concurrency=2 initial=50\n" +
		"printall\nprintdb\nquit\n"
	if err := r.Run(strings.NewReader(cmds)); err != nil {
		t.Fatalf("prompt run: %v", err)
	}
	chunks := promptChunks(t, buf.String(), 6)
	before, bench, after, liveDB := chunks[2], chunks[3], chunks[4], chunks[5]

	if !strings.Contains(bench, "-- SmallBank benchmark --") {
		t.Fatalf("the benchmark did not run:\n%s", bench)
	}
	if before != after {
		t.Errorf("printall after the bench printed\n%s\n---- before it, it printed ----\n%s",
			after, before)
	}
	// What the bench changed, to show the comparison above is not vacuous: it
	// reconnected n5, so the live datastore no longer marks it, while the
	// replayed one - the state of the system when set 1 completed - still does.
	replayed := reportSection(before, "-- PrintDB --")
	if !strings.Contains(replayed, "n5*") {
		t.Errorf("the replayed PrintDB does not mark n5 as disconnected:\n%s", replayed)
	}
	if strings.Contains(reportSection(liveDB, "-- PrintDB --"), "n5*") {
		t.Errorf("the bench was expected to reconnect n5, but the live PrintDB still marks it:\n%s",
			liveDB)
	}
}

// TestSummaryReportsOnlyTheTransactionsAndTheDatastore checks the --summary
// filter from both sides on the same set: with it a set reports its
// transactions and its datastore and nothing else, and without it the very
// same run reports every print function, PrintCheckpoints included, since
// checkpointing is on here. The filter selects from the rendered report rather
// than rendering a shorter one, so the --summary run has the whole report all
// the same - which is what its printall replays.
func TestSummaryReportsOnlyTheTransactionsAndTheDatastore(t *testing.T) {
	one := []testcase.Set{set(1, nodeIDs, txn("A", "B", 1), txn("C", "D", 1))}
	wantFull := []string{
		"-- transactions --",
		"-- PrintDB --",
		"-- PrintCheckpoints --",
		"-- PrintView --",
		"-- PrintStatus (all sequence numbers) --",
	}
	for _, id := range nodeIDs {
		wantFull = append(wantFull, "-- PrintLog "+id+" --")
	}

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
	mark := sumBuf.Len()
	summary.PrintAll()
	sameSections(t, "printall after an --auto --summary run",
		sectionHeaders(sumBuf.String()[mark:]), wantFull)

	full, fullBuf := reportRunner(t, driver.Options{Sets: one, Auto: true, CheckpointPeriod: 1})
	if err := full.Run(strings.NewReader("")); err != nil {
		t.Fatalf("--auto run: %v", err)
	}
	sameSections(t, "--auto without --summary", sectionHeaders(fullBuf.String()), wantFull)
}
