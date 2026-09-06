package driver

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"shardbank/internal/node"
	"shardbank/internal/testcase"
)

// The bonus features must not change what a plain run prints.  A run with no
// new flags, over a test file whose rows name no consistency level, has to
// produce the report the project produced before the bonus work -- the same
// lines, in the same order, saying the same things.
//
// tests/baseline holds those reports, captured from the binary as it was before
// the consistency levels and the blocking termination protocol went in.  This
// test replays the same files through the driver and compares.
//
// What it does *not* compare is the handful of things that legitimately differ
// between two runs of the same code; normalise below lists them one by one and
// says why.  Everything else must match line for line, and that is the point:
// a serving-node suffix on a read, a read the leader refuses to answer, an
// extra line about eventual writes, a renamed throughput unit -- each of them
// fails this test.
//
// Each file is compared twice.  The plain run is the one the project is marked
// on: sixteen transactions in flight, against the report saved from the old
// binary.  Set 4 of testcases.csv and testcases_new.csv is left out of that
// comparison -- its four transfers contend for the same two records, so which
// of them wins the lock and which is left with too little money is decided by
// the order the submissions happen to reach the leader in.
//
// The second comparison closes that hole.  It runs the whole file with
// --serial, one transaction at a time, where the order is the file's own and
// nothing is decided by a race, against a report captured the same way from the
// binary as it stood at 62117d2:
//
//	git archive --format=zip 62117d2 -o src.zip && unzip -d tree src.zip
//	(cd tree && go build -o ../pre.exe ./cmd/bank
//	 ../pre.exe run --tests tests/testcases.csv --auto --serial)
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

func TestABaselineRunPrintsWhatItPrintedBeforeTheBonusFeatures(t *testing.T) {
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
		args := []string{"run", "--tests", o.csv, "--auto"}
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
	// the administrative deadline, which a flush spends on nine parallel fsyncs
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
		case strings.HasPrefix(line, "      log: "):
			// The entry-by-entry log a new leader carried forward: it moves
			// with the retries and the sequence numbers they consume.
			continue
		}
		line = reLatency.ReplaceAllString(line, "(<t>ms,")
		line = reSetWall.ReplaceAllString(line, "set wall time <t>")
		line = reWall.ReplaceAllString(line, "wall time : <t> s")
		line = reThroughp.ReplaceAllString(line, ": <t> $1 txn/s")
		line = reLatencies.ReplaceAllString(line, ": <t> ms / <t> ms")
		line = reRetries.ReplaceAllString(line, ")")
		line = reBallot.ReplaceAllString(line, "ballot=(<b>,")
		line = reEntries.ReplaceAllString(line, "entries=<n>")
		out = append(out, line)
	}
	for len(out) > 0 && out[len(out)-1] == "" {
		out = out[:len(out)-1]
	}
	return out
}
