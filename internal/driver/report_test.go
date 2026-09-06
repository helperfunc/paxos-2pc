package driver

import (
	"strings"
	"testing"
	"time"

	"shardbank/internal/testcase"
)

// The prompt's printall exists so that a set run one at a time can be shown
// exactly as --auto shows it.  "Exactly" is the whole point, so this test runs
// a set in auto mode, keeps what that printed, asks printall for the same set
// and requires the two to agree line for line -- after the normalisation the
// baseline test already defines for the handful of things two prints of the
// same set genuinely disagree about, all of them wall-clock figures.
//
// Both go through the driver's one report function; if they ever stop doing so,
// this test is what notices.
func TestPrintallReprintsTheAutoReportOfTheLastSet(t *testing.T) {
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
	again := s.out.String()

	autoLines, againLines := normalise(auto, 0), normalise(again, 0)
	for i := 0; i < len(autoLines) || i < len(againLines); i++ {
		w, g := lineAt(autoLines, i), lineAt(againLines, i)
		if w == g {
			continue
		}
		t.Fatalf("printall differs from the --auto report at line %d:\n"+
			"  --auto  : %s\n  printall: %s\n\n--auto printed:\n%s\nprintall printed:\n%s",
			i+1, w, g, auto, again)
	}
	// A report that says nothing would pass the comparison above.
	for _, want := range []string{
		"=== set 1 ===", "set wall time", "PrintDB:", "PrintView:",
		"Performance (measured at the client", "invariant: total balance preserved",
	} {
		if !strings.Contains(again, want) {
			t.Errorf("the printall report does not mention %q\n%s", want, again)
		}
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
