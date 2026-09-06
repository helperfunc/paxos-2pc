package driver_test

import (
	"bytes"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"paxosbank/internal/driver"
	"paxosbank/internal/node"
	"paxosbank/internal/testcase"
)

// The default run has to keep printing exactly what it printed before the
// bonus features were added. `tests/baseline/*.txt` are the outputs of
//
//	bin\paxosbank.exe run --tests tests\testcases.csv --auto
//	bin\paxosbank.exe run --tests tests\demo.csv      --auto
//
// from before checkpointing (§6), the SmallBank benchmark (§7) and the
// abandoned-request reporting (§4.12) were written. This test runs the same
// two files through the in-process driver in --auto mode and compares the
// report against them.
//
// A Paxos run is not reproducible line for line - the sequence numbers the
// concurrent clients get, which replica wins an election, how many rounds it
// takes, which node an LF fails and how long anything takes all vary from run
// to run - so the comparison is of the report's *shape*:
//
//   - the skeleton: every section header, in order, across the whole run. This
//     is what catches an added, removed, renamed or moved section.
//   - the line shapes: every body line with its variable parts masked out.
//     This is what catches a changed line format.
//
// Both are exactly reproducible: repeated runs of the same binary produce
// identical skeletons and identical shape sets. The only differences allowed
// against the baseline are the two sections §4.12 appends - the late outcomes
// of a set and the final report - and only where they are appended, never in
// place of, or in between, sections the baseline already had.

// extraSections are the sections that may be added to a report. Everything
// inside one of them is exempt from the shape comparison; where they may
// appear is checked separately.
var extraSections = []string{
	"-- late outcomes",
	"================ FINAL REPORT",
}

var (
	// A row of the PrintStatus table: a sequence number and one A/C/E/X per
	// replica. Which replica has which is exactly what varies.
	reStatusRow = regexp.MustCompile(`^\s*\d+(\s+[ACEX?])+\s*$`)
	reResult    = regexp.MustCompile(`result=\S+`)
	reStatusEq  = regexp.MustCompile(`status=\S`)
	reOutcome   = regexp.MustCompile(`\b(success|failed|superseded|no reply)\b`)
	reBool      = regexp.MustCompile(`\b(true|false)\b`)
	reClient    = regexp.MustCompile(`\b[A-J]\b`)
	reNumber    = regexp.MustCompile(`\d+(\.\d+)?`)
	reSetHeader = regexp.MustCompile(`^=+ SET `)
	reAllSets   = regexp.MustCompile(`^All \d+ sets complete\.$`)
)

// maskedAllSets is what maskLine makes of the line that closes the run.
const maskedAllSets = "All # sets complete."

// diagnostics are lines the driver prints when the cluster misbehaves. They
// are not part of the report, and a loaded machine can produce them, so they
// are neither required nor forbidden here; the integration tests are what
// assert that the replicas really do agree.
var diagnostics = []string{
	"note: replicas did not fully converge",
	"WARNING: connected replicas do not agree",
}

// maskLine reduces one body line to its shape by replacing everything that
// legitimately varies between runs: numbers (timings, sequence numbers,
// timestamps, ballots, balances, counts), client letters, node numbers,
// results, and the per-sequence-number status cells.
func maskLine(l string) string {
	if reStatusRow.MatchString(l) {
		return "<PrintStatus row>"
	}
	l = reResult.ReplaceAllString(l, "result=R")
	l = reStatusEq.ReplaceAllString(l, "status=S")
	l = reOutcome.ReplaceAllString(l, "R")
	l = reBool.ReplaceAllString(l, "B")
	l = reClient.ReplaceAllString(l, "C")
	l = reNumber.ReplaceAllString(l, "#")
	return strings.Join(strings.Fields(l), " ")
}

// isSectionHeader reports whether a line opens a section of the report. Body
// lines are all indented, so the column is enough to tell the two apart.
func isSectionHeader(l string) bool {
	switch {
	case strings.HasPrefix(l, "-- "):
		return true
	case reSetHeader.MatchString(l), reAllSets.MatchString(l):
		return true
	case strings.HasPrefix(l, "live nodes:"), strings.HasPrefix(l, "LF:"):
		return true
	case strings.HasPrefix(l, "================ FINAL REPORT"):
		return true
	}
	return false
}

// headerShape normalises a section header. "-- PrintLog n1 -- (live=true ...)"
// keeps only "-- PrintLog n# --": the state in the tail is per replica and per
// run.
func headerShape(l string) string {
	if i := strings.Index(l, " -- ("); i >= 0 {
		l = l[:i+3]
	}
	return maskLine(l)
}

func isExtraSection(header string) bool {
	for _, e := range extraSections {
		if strings.HasPrefix(header, e) {
			return true
		}
	}
	return false
}

func isDiagnostic(l string) bool {
	t := strings.TrimSpace(l)
	for _, d := range diagnostics {
		if strings.HasPrefix(t, d) {
			return true
		}
	}
	return false
}

// splitReport reduces a report to its skeleton and the set of body-line shapes
// it used. Lines inside an added section are left out of the shapes, and the
// two lines the process driver prints before the first set ("loaded ...",
// "started ...") are dropped, since the in-process driver has no equivalent.
func splitReport(raw string) (skeleton []string, shapes map[string]bool) {
	shapes = make(map[string]bool)
	inExtra := false
	for _, l := range strings.Split(raw, "\n") {
		l = strings.TrimRight(l, " \t\r")
		if strings.TrimSpace(l) == "" || isDiagnostic(l) {
			continue
		}
		if strings.HasPrefix(l, "loaded ") || strings.HasPrefix(l, "started ") {
			continue
		}
		if isSectionHeader(l) {
			skeleton = append(skeleton, headerShape(l))
			inExtra = isExtraSection(l)
			continue
		}
		if !inExtra {
			shapes[maskLine(l)] = true
		}
	}
	return skeleton, shapes
}

// compareSkeletons returns what is wrong with got: a section missing,
// reordered, or added anywhere but where §4.12 is allowed to append one - at
// the end of a set's report, or at the very end of the run.
func compareSkeletons(got, want []string) []string {
	var bad []string
	i, j := 0, 0
	for i < len(got) && j < len(want) {
		if got[i] == want[j] {
			i, j = i+1, j+1
			continue
		}
		if !isExtraSection(got[i]) {
			bad = append(bad, fmt.Sprintf(
				"section %d of the report is %q, the baseline's is %q", j+1, got[i], want[j]))
			return bad // everything after this is noise
		}
		// An added section may only be appended: what follows it must be the
		// next set, the end of the sets, or the end of the run. Both skeletons
		// are masked by now, so the comparison is against the masked forms.
		if i+1 < len(got) &&
			!reSetHeader.MatchString(got[i+1]) && got[i+1] != maskedAllSets {
			bad = append(bad, fmt.Sprintf(
				"added section %q is followed by %q; it may only be appended after "+
					"the sections a set report already had", got[i], got[i+1]))
		}
		i++
	}
	for ; i < len(got); i++ {
		if !isExtraSection(got[i]) {
			bad = append(bad, fmt.Sprintf(
				"the report has a section the baseline does not: %q", got[i]))
		}
	}
	if j < len(want) {
		bad = append(bad, fmt.Sprintf(
			"the report is missing %d section(s) the baseline printed, from %q",
			len(want)-j, want[j]))
	}
	return bad
}

// compareShapes returns the line formats that were added or lost.
func compareShapes(got, want map[string]bool) []string {
	var bad []string
	for s := range got {
		if !want[s] {
			bad = append(bad, fmt.Sprintf("the report prints a line the baseline never did: %q", s))
		}
	}
	for s := range want {
		if !got[s] {
			bad = append(bad, fmt.Sprintf("the report no longer prints the baseline's %q", s))
		}
	}
	sort.Strings(bad)
	return bad
}

// runDefaultAuto drives the whole of one CSV file through an in-process
// cluster exactly as "run --tests <file> --auto" does, with every option that
// belongs to a bonus feature left at its default, and returns everything it
// printed.
func runDefaultAuto(t *testing.T, csv string) string {
	t.Helper()
	sets, err := testcase.ParseFile(csv)
	if err != nil {
		t.Fatalf("parse %s: %v", csv, err)
	}
	buf := &bytes.Buffer{}
	cluster := driver.NewMemCluster(node.Config{
		Clients:         clients,
		InitialBalance:  10,
		Tick:            10 * time.Millisecond,
		ElectionTimeout: 150 * time.Millisecond,
		PrepareQuiet:    80 * time.Millisecond,
		Retransmit:      100 * time.Millisecond,
		SyncEvery:       200 * time.Millisecond,
		// CheckpointPeriod is deliberately left at zero: checkpointing is off
		// unless it is asked for, and that is half of what this test checks.
	}, nodeIDs)
	r := driver.NewRunner(driver.Options{
		Cluster:         cluster,
		Clients:         clients,
		Sets:            sets,
		Auto:            true,
		Out:             buf,
		ClientTimeout:   500 * time.Millisecond,
		MaxSends:        4,
		SettleAfterLive: 150 * time.Millisecond,
		ConvergeTimeout: 15 * time.Second,
	})
	defer func() {
		r.Close()
		_ = cluster.Close()
	}()
	if err := r.Run(strings.NewReader("")); err != nil {
		t.Fatalf("run %s: %v", csv, err)
	}
	return buf.String()
}

func checkAgainstBaseline(t *testing.T, csv, baseline string) {
	t.Helper()
	want, err := os.ReadFile(baseline)
	if err != nil {
		t.Fatalf("read %s: %v", baseline, err)
	}
	wantSkel, wantShapes := splitReport(string(want))
	if len(wantSkel) == 0 {
		t.Fatalf("%s: no sections found; is the baseline file intact?", baseline)
	}
	got := runDefaultAuto(t, csv)
	gotSkel, gotShapes := splitReport(got)
	bad := append(compareSkeletons(gotSkel, wantSkel), compareShapes(gotShapes, wantShapes)...)
	if len(bad) == 0 {
		return
	}
	for _, b := range bad {
		t.Errorf("%s: %s", csv, b)
	}
	t.Logf("report of the failing run:\n%s", got)
}

// TestDefaultRunMatchesBaselineTestcases is the property for testcases.csv.
func TestDefaultRunMatchesBaselineTestcases(t *testing.T) {
	checkAgainstBaseline(t, "../../tests/testcases.csv", "../../tests/baseline/testcases.txt")
}

// TestDefaultRunMatchesBaselineDemo is the same property for demo.csv.
func TestDefaultRunMatchesBaselineDemo(t *testing.T) {
	checkAgainstBaseline(t, "../../tests/demo.csv", "../../tests/baseline/demo.txt")
}

// TestBaselineComparisonCatchesAChange is the test's own test: the comparison
// has to reject the four ways the report could drift, and accept the one
// addition that is allowed, otherwise it is worth nothing.
func TestBaselineComparisonCatchesAChange(t *testing.T) {
	base := `
================ SET 1 ================
live nodes: n1, n2

-- transactions --
  (A, B, 1)    ts=1   success      558 ms (sends=1)

-- PrintDB --
  n1  A=9 B=11  (total=20)

All 1 sets complete.
`
	wantSkel, wantShapes := splitReport(base)
	compare := func(report string) []string {
		skel, shapes := splitReport(report)
		return append(compareSkeletons(skel, wantSkel), compareShapes(shapes, wantShapes)...)
	}
	if bad := compare(base); len(bad) != 0 {
		t.Fatalf("the comparison rejected an unchanged report: %v", bad)
	}

	rejects := map[string]string{
		"a section inserted in the middle": strings.Replace(base, "-- PrintDB --",
			"-- PrintCheckpoints --\n  n1: no checkpoint yet\n\n-- PrintDB --", 1),
		"a changed line format": strings.Replace(base,
			"(A, B, 1)    ts=1   success      558 ms (sends=1)",
			"(A, B, 1) success 558 ms", 1),
		"a dropped section": strings.Replace(base, "-- PrintDB --", "", 1),
		"an added section in the wrong place": strings.Replace(base, "-- PrintDB --",
			"-- late outcomes (x) --\n\n-- PrintDB --", 1),
	}
	for name, report := range rejects {
		if bad := compare(report); len(bad) == 0 {
			t.Errorf("the comparison accepted %s", name)
		}
	}

	appended := strings.Replace(base, "\nAll 1 sets complete.",
		"\n-- late outcomes (x) --\n  A (A, B, 1)    ts=1  success    (issued in set 1, 5 ms)"+
			"\n\nAll 1 sets complete.", 1)
	if bad := compare(appended); len(bad) != 0 {
		t.Errorf("the comparison rejected a late-outcomes section appended to a set report: %v", bad)
	}
}
