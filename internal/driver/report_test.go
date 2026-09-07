package driver

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"shardbank/internal/node"
	"shardbank/internal/testcase"
)

// The prompt's printall exists so that a set stepped through one at a time can
// be shown exactly as --auto shows it.  "Exactly" is the whole point: printall
// replays the buffer the set rendered when it completed, so it is not merely
// equivalent to the automatic report, it is the same bytes.
//
// This test runs a set through the real --auto path, keeps everything that
// printed, then asks printall for the same set and requires the two to be
// identical -- no normalisation, no allowance for timings, because there is
// nothing left for them to disagree about.
func TestPrintallReplaysTheAutoReportByteForByte(t *testing.T) {
	s := start(t, 3, 3, true)
	if s.Driver.lastSet != nil {
		t.Fatalf("a fresh driver has already run a set")
	}
	s.out.Reset()
	s.Driver.PrintAll()
	if got := strings.TrimSpace(s.out.String()); got != "no set has completed yet" {
		t.Errorf("printall before any set printed %q", got)
	}

	sets := []testcase.Set{s.set(t, "../../tests/demo.csv", 1)}
	s.out.Reset()
	if err := s.Driver.Interactive(sets, true, nil); err != nil {
		t.Fatalf("auto run of demo set 1: %v\n%s", err, s.out.String())
	}
	auto := s.out.String()

	s.out.Reset()
	s.Driver.PrintAll()
	if again := s.out.String(); again != auto {
		t.Fatalf("printall is not what --auto printed\n--auto printed:\n%s\nprintall printed:\n%s",
			auto, again)
	}
	// A report that says nothing would pass the comparison above.
	for _, want := range []string{
		"=== set 1 ===", "set wall time", "PrintDB:", "PrintView:",
		"Performance (measured at the client", "invariant: total balance preserved",
	} {
		if !strings.Contains(auto, want) {
			t.Errorf("the report does not mention %q\n%s", want, auto)
		}
	}
}

// The comparison above holds the prompt and --auto to the same buffer.  This one
// holds the buffer itself to the report the project printed before any of this
// existed: a set is run at the prompt, where nothing but its results is printed,
// and printall is required to reproduce the automatic report of that set as
// tests/baseline/demo.txt saved it -- captured from the binary with --auto, and
// so an outside witness rather than a second look at our own rendering.
//
// The deployment is configured the way the baseline test configures it: the
// timers and budgets of a real run, sixteen transactions in flight.
func TestPrintallReproducesTheSavedAutomaticReportOfTheSet(t *testing.T) {
	want, err := os.ReadFile(filepath.Join("..", "..", "tests", "baseline", "demo.txt"))
	if err != nil {
		t.Fatal(err)
	}
	out := &strings.Builder{}
	p, err := NewInProc(InProcOptions{
		Clusters: 3, PerCluster: 3, Items: 9000, Dir: t.TempDir(), Out: out,
		Window: 16, Timers: node.DefaultTimers(), Retries: 4,
		Timeout: time.Second, RetryLocked: 8, AdminWait: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if err := p.Driver.WaitReady(15 * time.Second); err != nil {
		t.Fatal(err)
	}
	sets, err := testcase.Load(filepath.Join("..", "..", "tests", "demo.csv"))
	if err != nil {
		t.Fatal(err)
	}
	// The prompt's own path: run the set, which prints its results and nothing
	// else, and then ask printall for the report.
	if _, err := p.Driver.RunSet(sets[0]); err != nil {
		t.Fatalf("running demo set 1: %v\n%s", err, out.String())
	}
	out.Reset()
	p.Driver.PrintAll()
	got := out.String()

	wantLines := trimBlank(normalise(setBlock(string(want), 1), 0))
	gotLines := trimBlank(normalise(got, 0))
	for i := 0; i < len(wantLines) || i < len(gotLines); i++ {
		w, g := lineAt(wantLines, i), lineAt(gotLines, i)
		if w == g {
			continue
		}
		t.Fatalf("printall differs from the saved automatic report at line %d:\n"+
			"  baseline: %s\n  printall: %s\n\nprintall printed:\n%s", i+1, w, g, got)
	}
}

// setBlock returns the part of a report that belongs to one set: its heading and
// everything up to the heading of the next set.
func setBlock(report string, n int) string {
	lines := strings.Split(strings.ReplaceAll(report, "\r\n", "\n"), "\n")
	start, end := -1, len(lines)
	for i, l := range lines {
		m := reSetHeading.FindStringSubmatch(strings.TrimRight(l, " \t\r"))
		if m == nil {
			continue
		}
		if m[1] == fmt.Sprint(n) {
			start = i
			continue
		}
		if start >= 0 {
			end = i
			break
		}
	}
	if start < 0 {
		return ""
	}
	return strings.Join(lines[start:end], "\n")
}

// trimBlank drops the empty lines at both ends of a normalised report, so that
// two blocks cut out of a transcript at different places can be compared.
func trimBlank(lines []string) []string {
	for len(lines) > 0 && lines[0] == "" {
		lines = lines[1:]
	}
	for len(lines) > 0 && lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	return lines
}

// printall must be a replay and nothing else.  A benchmark flushes the whole
// deployment and runs its own workload over it, so every live source the report
// draws on -- the modified-item set, the new-view records, the client's
// statistics -- says something different afterwards.  The report of the set must
// not move an inch.
func TestABenchmarkAfterASetDoesNotChangeWhatPrintallSays(t *testing.T) {
	s := start(t, 3, 3, true)
	sets := []testcase.Set{s.set(t, "../../tests/demo.csv", 1)}
	s.out.Reset()
	if err := s.Driver.Interactive(sets, true, nil); err != nil {
		t.Fatalf("auto run of demo set 1: %v\n%s", err, s.out.String())
	}
	auto := s.out.String()

	s.out.Reset()
	s.Driver.Benchmark(BenchParams{N: 40, Window: 8, Seed: 7})
	if bench := s.out.String(); !strings.Contains(bench, "Benchmark:") {
		t.Fatalf("the benchmark did not run\n%s", bench)
	}

	// The bench really did move the deployment out from under the report: a
	// live PrintDB no longer describes the set.  Without this the comparison
	// below would prove nothing.
	s.out.Reset()
	s.Driver.PrintDB()
	live := strings.TrimSpace(s.out.String())
	var stored string
	for _, sec := range s.Driver.lastSet.Report {
		if sec.id == secDB {
			stored = strings.TrimSpace(sec.text)
		}
	}
	if stored == "" {
		t.Fatalf("the stored report has no PrintDB section")
	}
	if live == stored {
		t.Fatalf("the benchmark left the database looking exactly as the set did, "+
			"so a live re-query would pass this test:\n%s", live)
	}

	s.out.Reset()
	s.Driver.PrintAll()
	if again := s.out.String(); again != auto {
		t.Fatalf("printall changed after a benchmark ran\nbefore the bench:\n%s\nafter it:\n%s",
			auto, again)
	}
}

// The buffer is an ordered list of sections, which is what makes both the
// verbatim replay and the --summary selection a filter rather than a second
// rendering.  This pins the list down: which sections a set renders, in which
// order, and exactly which of them each mode keeps.
func TestTheReportRendersEverySectionAndTheModesSelectFromIt(t *testing.T) {
	s := start(t, 3, 3, true)
	r := s.run(t, s.set(t, "../../tests/demo.csv", 1))

	want := []section{secResults, secDB, secView, secPerf, secInvariant}
	if len(r.Report) != len(want) {
		t.Fatalf("the report has %d sections, want %d", len(r.Report), len(want))
	}
	for i, id := range want {
		if r.Report[i].id != id {
			t.Errorf("section %d is %d, want %d", i, r.Report[i].id, id)
		}
		if r.Report[i].text == "" {
			t.Errorf("section %d rendered nothing", i)
		}
	}

	// --auto keeps the whole buffer, and the whole buffer is its sections in
	// order, concatenated.
	var all strings.Builder
	for _, sec := range r.Report {
		all.WriteString(sec.text)
	}
	if got := r.Report.String(); got != all.String() {
		t.Errorf("the report is not its sections in order:\n%s", got)
	}
	if got := r.Report.Select(secAuto); got != all.String() {
		t.Errorf("--auto does not select the whole report:\n%s", got)
	}

	// --summary keeps the results, PrintDB and the invariant line, in place, and
	// drops PrintView and Performance.
	summary := r.Report[0].text + r.Report[1].text + r.Report[4].text
	if got := r.Report.Select(secSummary); got != summary {
		t.Errorf("--summary selects\n%s\nwant\n%s", got, summary)
	}
	if got := r.Report.Select(secDB); got != r.Report[1].text {
		t.Errorf("selecting one section gave\n%s\nwant\n%s", got, r.Report[1].text)
	}
}

// --auto --summary keeps the two sections a marker reads -- what the set did to
// the data, and whether the money still adds up -- and drops the rest.  The
// test runs the same two sets twice, once with the flag and once without, so
// that the sections it requires to be gone are ones the run would otherwise
// have printed.
func TestSummaryReportsTheResultsTheDatabaseAndTheInvariantAlone(t *testing.T) {
	sets := func(s *system) []testcase.Set {
		return []testcase.Set{
			s.set(t, "../../tests/demo.csv", 1),
			s.set(t, "../../tests/demo.csv", 2),
		}
	}
	kept := []string{
		"=== set 1 ===", "=== set 2 ===", "live nodes:", "set wall time",
		"PrintDB:", "system total:", "invariant: total balance preserved",
	}
	// "PrintView:" heads both shapes of that block, the one that lists
	// new-view messages and the one that says there were none.
	dropped := []string{
		"PrintView:", "NEW-VIEW", "Performance (measured at the client",
		"throughput", "latency",
	}

	full := start(t, 3, 3, true)
	full.out.Reset()
	if err := full.Driver.Interactive(sets(full), true, nil); err != nil {
		t.Fatalf("auto run: %v\n%s", err, full.out.String())
	}
	for _, want := range append(append([]string{}, kept...), dropped...) {
		if !strings.Contains(full.out.String(), want) {
			t.Fatalf("a plain --auto run does not print %q, so --summary "+
				"dropping it would prove nothing\n%s", want, full.out.String())
		}
	}

	s := startSummary(t)
	s.out.Reset()
	if err := s.Driver.Interactive(sets(s), true, nil); err != nil {
		t.Fatalf("auto summary run: %v\n%s", err, s.out.String())
	}
	out := s.out.String()
	for _, want := range kept {
		if !strings.Contains(out, want) {
			t.Errorf("the --summary report does not print %q\n%s", want, out)
		}
	}
	for _, unwanted := range dropped {
		if strings.Contains(out, unwanted) {
			t.Errorf("the --summary report prints %q\n%s", unwanted, out)
		}
	}
	// One PrintDB and one invariant line per set, not one for the run.
	if got := strings.Count(out, "PrintDB:"); got != 2 {
		t.Errorf("the --summary report has %d PrintDB blocks, want one per set\n%s", got, out)
	}
	if got := strings.Count(out, "invariant: total balance preserved"); got != 2 {
		t.Errorf("the --summary report has %d invariant lines, want one per set\n%s", got, out)
	}
	// What it printed for the last set is a selection from that set's buffer,
	// which still holds the sections the flag left out.
	if got := s.Driver.lastSet.Report.Select(secSummary); !strings.HasSuffix(out, got) {
		t.Errorf("the --summary run did not end with set 2's summary sections:\n%s", got)
	}
	if full := s.Driver.lastSet.Report.String(); !strings.Contains(full, "PrintView:") {
		t.Errorf("--summary did not render the sections it does not print:\n%s", full)
	}
}

// startSummary is start with the driver's --summary option set.
func startSummary(t *testing.T) *system {
	t.Helper()
	out := &strings.Builder{}
	p, err := NewInProc(InProcOptions{
		Clusters: 3, PerCluster: 3, Items: 9000, Dir: t.TempDir(), Out: out,
		Window: 16, Serial: true, Timers: fastTimers(), Retries: 4,
		Timeout: 400 * time.Millisecond, RetryLocked: 8, AdminWait: 20 * time.Second,
		Summary: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return &system{InProc: p, t: t, out: out}
}

// At the prompt a set reports its results only: printall is what asks for the
// rest, and it must not have turned every run into the full report.
func TestAPromptedSetStillReportsItsResultsAlone(t *testing.T) {
	s := start(t, 3, 3, true)
	s.out.Reset()
	s.run(t, s.set(t, "../../tests/demo.csv", 1))
	out := s.out.String()
	if !strings.Contains(out, "set wall time") {
		t.Fatalf("the set printed no results\n%s", out)
	}
	for _, unwanted := range []string{"PrintDB:", "PrintView:", "Performance (", "invariant:"} {
		if strings.Contains(out, unwanted) {
			t.Errorf("a prompted set printed %q, which only printall asks for\n%s", unwanted, out)
		}
	}
}

// Which sections a set prints is decided per run, not stored on the driver.  A
// driver that has just finished an automatic run must still report a prompted
// set the way the prompt reports one.
func TestAnAutomaticRunDoesNotChangeHowThePromptReportsALaterSet(t *testing.T) {
	s := start(t, 3, 3, true)
	s.out.Reset()
	if err := s.Driver.Interactive([]testcase.Set{s.set(t, "../../tests/demo.csv", 1)},
		true, nil); err != nil {
		t.Fatalf("auto run: %v\n%s", err, s.out.String())
	}
	if !strings.Contains(s.out.String(), "PrintDB:") {
		t.Fatalf("the automatic run printed no PrintDB\n%s", s.out.String())
	}

	s.out.Reset()
	if err := s.Driver.Interactive([]testcase.Set{s.set(t, "../../tests/demo.csv", 4)},
		false, strings.NewReader("next\nquit\n")); err != nil {
		t.Fatalf("prompted run: %v\n%s", err, s.out.String())
	}
	out := s.out.String()
	if !strings.Contains(out, "=== set 4 ===") {
		t.Fatalf("the prompted set did not run\n%s", out)
	}
	for _, unwanted := range []string{"PrintDB:", "PrintView:", "Performance (", "invariant:"} {
		if strings.Contains(out, unwanted) {
			t.Errorf("after an automatic run a prompted set printed %q\n%s", unwanted, out)
		}
	}
	// The report is still there to be replayed, whole.
	s.out.Reset()
	s.Driver.PrintAll()
	if got := s.out.String(); !strings.Contains(got, "=== set 4 ===") ||
		!strings.Contains(got, "PrintDB:") {
		t.Errorf("printall did not replay the prompted set's report\n%s", got)
	}
}
