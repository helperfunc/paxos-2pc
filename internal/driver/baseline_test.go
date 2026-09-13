package driver

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"shardbank/internal/node"
	"shardbank/internal/testcase"
)

// Golden transcripts check stable results and report structure using an explicit
// lock-resubmission policy of eight retries. The default CLI policy is zero.
// Concurrent contention is checked separately from deterministic serial replay.
// Timing, reply origins, recovery payloads and retry counts are normalized;
// independent assertions check the actual NEW-VIEW payload and protocol results.
// These fixtures were refreshed only for independently verified corrections.
//
// By default the deployment runs inside this process on the in-memory
// transport, with the protocol timers and client budgets of a real run.  Set
// SHARDBANK_BASELINE_EXE to a built shardbank binary to compare the real
// multi-process deployment instead:
//
//	go build -o bin/shardbank.exe ./cmd/bank
//	SHARDBANK_BASELINE_EXE=$PWD/bin/shardbank.exe go test -run Baseline ./internal/driver
var baselineFiles = []struct {
	name   string
	csv    string // test file, relative to tests/
	want   string // its report at window 16, relative to tests/baseline/
	serial string // its report with --serial, relative to tests/baseline/
	// skipSet is the contended set the concurrent comparison leaves to the
	// serial one, or 0 when the file has none.
	skipSet int
}{
	{"testcases", "testcases.csv", "testcases.txt", "testcases_serial.txt", 4},
	{"demo", "demo.csv", "demo.txt", "demo_serial.txt", 0},
	{"testcases_new", "testcases_new.csv", "testcases_new.txt", "testcases_new_serial.txt", 4},
}

func TestBaselineTranscriptsMatchVerifiedProtocolResults(t *testing.T) {
	for _, f := range baselineFiles {
		t.Run(f.name, func(t *testing.T) {
			csv := filepath.Join("..", "..", "tests", f.csv)
			wantBaseline(t, transcriptOptions{csv: csv, skipSet: f.skipSet}, f.want)
			wantBaseline(t, transcriptOptions{csv: csv, serial: true}, f.serial)
		})
	}
}

// wantBaseline runs one transcript and requires it to match a saved report line
// for line, once both have been normalised.
func wantBaseline(t *testing.T, o transcriptOptions, baseline string) {
	t.Helper()
	want, err := os.ReadFile(filepath.Join("..", "..", "tests", "baseline", baseline))
	if err != nil {
		t.Fatal(err)
	}
	got := baselineTranscript(t, o)
	wantLines := normalise(string(want), o.skipSet)
	gotLines := normalise(got, o.skipSet)
	for i := 0; i < len(wantLines) || i < len(gotLines); i++ {
		w, g := lineAt(wantLines, i), lineAt(gotLines, i)
		if w == g {
			continue
		}
		t.Fatalf("the report of %s differs from %s at line %d:\n"+
			"  baseline: %s\n  this run: %s\n\nfull report:\n%s",
			o.csv, baseline, i+1, w, g, got)
	}
}

func lineAt(lines []string, i int) string {
	if i < len(lines) {
		return lines[i]
	}
	return "(no line: the report ends here)"
}

// transcriptOptions say which test file to run and how.
type transcriptOptions struct {
	csv     string
	serial  bool // --serial: one transaction in flight at a time
	skipSet int  // set number left out of the comparison, 0 for none
}

// baselineTranscript runs one test file end to end in --auto mode and returns
// everything the run printed.
func baselineTranscript(t *testing.T, o transcriptOptions) string {
	t.Helper()
	if exe := os.Getenv("SHARDBANK_BASELINE_EXE"); exe != "" {
		args := []string{"run", "--tests", o.csv, "--auto", "--retry-locked", "8"}
		if o.serial {
			args = append(args, "--serial")
		}
		out, err := exec.Command(exe, args...).CombinedOutput()
		if err != nil {
			t.Fatalf("%s %s: %v\n%s", exe, strings.Join(args, " "), err, out)
		}
		return string(out)
	}
	sets, err := testcase.Load(o.csv)
	if err != nil {
		t.Fatal(err)
	}
	out := &strings.Builder{}
	// The timers and budgets of a real run, not the test suite's fast ones:
	// the baseline was captured with these, and how long a cluster waits before
	// electing decides which replica ends up answering.  The one exception is
	// the administrative deadline, which a flush spends on nine database resets
	// and which has nothing to do with the protocol.
	p, err := NewInProc(InProcOptions{
		Clusters: 3, PerCluster: 3, Items: 9000, Dir: t.TempDir(), Out: out,
		Window: 16, Serial: o.serial, Timers: node.DefaultTimers(), Retries: 4,
		Timeout: time.Second, RetryLocked: 8, AdminWait: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if err := p.Driver.WaitReady(15 * time.Second); err != nil {
		t.Fatal(err)
	}
	if err := p.Driver.Interactive(sets, true, nil); err != nil {
		t.Fatalf("running %s: %v\n%s", o.csv, err, out.String())
	}
	return out.String()
}

// The substitutions that hide what genuinely varies between two runs.
var (
	// Wall clock, in every shape the report writes it.
	reLatency   = regexp.MustCompile(`\(\d+ms,`)
	reSetWall   = regexp.MustCompile(`set wall time [0-9.]+s`)
	reWall      = regexp.MustCompile(`wall time +: [0-9.]+ s`)
	reThroughp  = regexp.MustCompile(`: [0-9.]+ (committed|completed) txn/s`)
	reLatencies = regexp.MustCompile(`: [0-9.]+ ms / [0-9.]+ ms`)

	// Whether a transfer had to be re-submitted past a lock, and how often.
	// Even one transaction at a time can meet a lock the last transaction's
	// two-phase decision has not released yet, so neither the count nor the
	// clause itself is stable.
	reRetries = regexp.MustCompile(`, \d+ retr(y|ies)\)`)

	// A retry can receive the same saved outcome from any caught-up replica.
	// Only the reply suffix is variable; view leaders and database node IDs
	// remain part of the oracle, as do outcomes, balances and result counts.
	reReplyOrigin = regexp.MustCompile(`\(<t>ms, n\d+\)$`)

	// A ballot number counts the elections a cluster has held, and an election
	// that only lost a race still spends one.
	reBallot = regexp.MustCompile(`ballot=\(\d+,`)

	// How much of the log a new leader had to carry forward.  One extra
	// re-submission (above) is one extra pair of entries here.
	reEntries = regexp.MustCompile(`entries=\d+`)

	// The start of a set's part of the report, which runs to the next one.
	reSetHeading = regexp.MustCompile(`^=== set (\d+) ===$`)
)

// normalise reduces a report to the part that must not change, one line per
// element.  Everything it drops or blanks out is something two runs of the same
// binary disagree about; nothing it keeps is.  skipSet, when non-zero, also
// drops one set's whole part of the report -- its transactions, its PrintDB,
// its PrintView and its performance figures.
func normalise(s string, skipSet int) []string {
	var out []string
	skipping := false
	for _, line := range strings.Split(strings.ReplaceAll(s, "\r\n", "\n"), "\n") {
		line = strings.TrimRight(line, " \t\r")
		if m := reSetHeading.FindStringSubmatch(line); m != nil {
			skipping = skipSet != 0 && m[1] == fmt.Sprint(skipSet)
		}
		if skipping {
			continue
		}
		switch {
		case strings.HasPrefix(line, "shardbank: "):
			// The deployment banner, which only the real binary prints.
			continue
		case strings.Contains(line, "note: locks still held"):
			// Which locks a set leaves behind depends on how far a stranded
			// two-phase commit got before the set ended.
			continue
		case strings.HasPrefix(line, "      log: "), strings.HasPrefix(line, "      ACCEPT ballot="), strings.HasPrefix(line, "      commit-upto="):
			// The entry-by-entry log a new leader carried forward: it moves
			// with the retries and the sequence numbers they consume. Full
			// payload preservation is checked separately by PrintView tests.
			continue
		}
		line = reLatency.ReplaceAllString(line, "(<t>ms,")
		line = reSetWall.ReplaceAllString(line, "set wall time <t>")
		line = reWall.ReplaceAllString(line, "wall time : <t> s")
		line = reThroughp.ReplaceAllString(line, ": <t> $1 txn/s")
		line = reLatencies.ReplaceAllString(line, ": <t> ms / <t> ms")
		line = reRetries.ReplaceAllString(line, ")")
		line = reReplyOrigin.ReplaceAllString(line, "(<t>ms, <node>)")
		line = reBallot.ReplaceAllString(line, "ballot=(<b>,")
		line = reEntries.ReplaceAllString(line, "entries=<n>")
		out = append(out, line)
	}
	for len(out) > 0 && out[len(out)-1] == "" {
		out = out[:len(out)-1]
	}
	return out
}

func TestBaselineOracleIgnoresOnlyReplyOrigin(t *testing.T) {
	const report = "  (3, 5401, 1) -> aborted (100ms, n1)\n" +
		"  (3) -> 10\n  transactions submitted : 1\n  replies received : 1\n  committed : 0\n" +
		"  n1: 3: 10\n  system total: 90000 (expected 90000)\n" +
		"  <NEW-VIEW, ballot=(1,1), cluster=c1, leader=n1, entries=0> received by n2,n3\n"
	want := normalise(report, 0)
	for _, change := range []struct {
		name, from, to string
		equal          bool
	}{
		{"origin", "100ms, n1)", "100ms, n2)", true},
		{"outcome", "aborted", "success", false},
		{"read", "(3) -> 10", "(3) -> 9", false},
		{"count", "committed : 0", "committed : 1", false},
		{"balance", "n1: 3: 10", "n1: 3: 9", false},
		{"total", "total: 90000", "total: 90001", false},
		{"view_leader", "leader=n1", "leader=n2", false},
	} {
		t.Run(change.name, func(t *testing.T) {
			got := normalise(strings.Replace(report, change.from, change.to, 1), 0)
			if reflect.DeepEqual(got, want) != change.equal {
				t.Fatalf("unexpected oracle comparison for %s: %v", change.name, got)
			}
		})
	}
}
