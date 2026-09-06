package driver

// The baseline test. It runs both supplied CSV files on the shipped defaults
// and compares the whole report, line for line, against the report the program
// produced before any of the bonus features existed
// (tests/baseline/{testcases,demo}.txt). That is the rule this project works
// to: a bonus feature may not change the output of a plain run, and it runs
// only when its own parameter is given.
//
// Almost everything is compared literally: the per-transaction result lines,
// the PrintDB rows, the PrintStatus tables, the PrintView contents, the
// per-sequence PrintLog rows, the per-replica counters, the pending lists, and
// the money-conservation and agreement verdicts. Five things are normalised
// first, and each of them is normalised because it is not a property of the
// protocol:
//
//  1. Timings. Elapsed times, per-transaction latencies and throughput are
//     wall-clock measurements of this machine on this day.
//
//  2. The alive= field of the PrintLog header. The baseline says alive=false
//     for all seven replicas in every set, which was a reporting bug: the
//     driver quiesces the replicas before it collects their logs, so the flag
//     it printed described the collection, not the set. It now prints the
//     liveness the set was configured with, so the field cannot be compared
//     against a baseline that got it wrong. TestThePrintLogHeaderReportsTheSetsLiveness
//     checks the corrected field directly.
//
//  3. The order in which concurrent events were recorded, and which peers'
//     VIEW-CHANGE messages a replica had logged when the set ended. A replica
//     records events from several goroutines and stops recording incoming
//     view-changes once it has entered the new view, so both are races. The
//     events block is therefore compared as a sorted multiset, with the sender
//     of a VIEW-CHANGE and the trigger that started one (own timer, or f+1
//     peers already moving) folded together.
//
//  4. The consensus order of a set in which some client submits more than one
//     request in the same segment. The driver staggers each client's first
//     request so that the leader sees them in file order, but a client's later
//     requests follow its own previous reply and race with everybody else's.
//     Set 10 of testcases.csv and set 5 of demo.csv are the two such sets, and
//     three consecutive runs of the unmodified binary assigned their sequence
//     numbers three different ways. For those sets the sequence numbers are
//     masked, the log rows and status lines are compared as sorted multisets,
//     and the mid-flight balance a reply reports is masked -- it moves with the
//     order. What each request did, and the datastore every replica ends with,
//     are still compared exactly.
//
//  5. The number of view-change rounds in a set that starts rounds but
//     completes none. Set 7 of testcases.csv is the one: its faulty replica
//     signs everything wrong, so no leader is ever accepted and the replicas
//     rotate until the set ends. How many rotations fit in the wall clock is
//     timing -- runs have given five and six -- and every counter and event
//     that scales with the rotations goes with it. What is compared for such a
//     set is its outcome: the replies, the datastores, the per-sequence status,
//     the log rows, the pending lists and the counters that do not count
//     rounds.

import (
	"bytes"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"pbftbank/internal/client"
	"pbftbank/internal/msg"
	"pbftbank/internal/testcase"
)

// baselineBin points the second test at a built binary, so that the real
// deployment's --auto output is held to the same baseline as the in-process
// driver. The environment variable PBFTBANK_BIN does the same thing.
var baselineBin = flag.String("baseline.bin", "",
	"path to a built pbftbank binary whose 'run --auto' output is compared against the baseline")

// baselineCase names one supplied CSV file and the report it has to reproduce.
type baselineCase struct {
	name string
	csv  string
	want string
}

var baselineCases = []baselineCase{
	{"testcases", "../../tests/testcases.csv", "../../tests/baseline/testcases.txt"},
	{"demo", "../../tests/demo.csv", "../../tests/baseline/demo.txt"},
}

// TestTheDefaultReportMatchesTheBaseline runs the in-process driver on the
// shipped defaults and holds its report to the pre-bonus baseline.
func TestTheDefaultReportMatchesTheBaseline(t *testing.T) {
	for _, bc := range baselineCases {
		t.Run(bc.name, func(t *testing.T) {
			sets, err := testcase.Load(bc.csv)
			if err != nil {
				t.Fatal(err)
			}
			cfg := DefaultConfig()
			cfg.Auto = true
			cl := NewMemCluster(false)
			defer cl.Close()
			hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
			var buf bytes.Buffer
			d := New(cfg, cl, hub, &buf)
			if err := d.Run(sets, strings.NewReader("")); err != nil {
				t.Fatalf("running %s: %v", bc.csv, err)
			}
			compareToBaseline(t, bc, buf.String())
		})
	}
}

// TestTheBinaryReportMatchesTheBaseline holds the real deployment -- seven
// operating system processes -- to the same baseline. It needs a built binary,
// named by -baseline.bin or PBFTBANK_BIN, and the loopback ports.
func TestTheBinaryReportMatchesTheBaseline(t *testing.T) {
	bin := *baselineBin
	if bin == "" {
		bin = os.Getenv("PBFTBANK_BIN")
	}
	if bin == "" {
		t.Skip("no binary given; set -baseline.bin or PBFTBANK_BIN to compare the real deployment")
	}
	abs, err := filepath.Abs(bin)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(abs); err != nil {
		t.Fatalf("binary %s: %v", abs, err)
	}
	if !portsFree(t) {
		t.Skip("the loopback ports 9100-9107 are in use; skipping")
	}
	for _, bc := range baselineCases {
		t.Run(bc.name, func(t *testing.T) {
			csv, err := filepath.Abs(bc.csv)
			if err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command(abs, "run", "--tests", csv, "--auto")
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("%s run --tests %s --auto: %v\n%s", abs, bc.csv, err, out)
			}
			compareToBaseline(t, bc, string(out))
		})
	}
}

// TestThePrintLogHeaderReportsTheSetsLiveness is the direct check on the field
// the baseline cannot be compared against: a replica the set lists as live must
// say alive=true in its PrintLog header, and one left out of the live list must
// say alive=false. The bug this replaced printed false for all seven, because
// the header was rendered after the driver had quiesced them.
func TestThePrintLogHeaderReportsTheSetsLiveness(t *testing.T) {
	sets, err := testcase.Load("../../tests/testcases.csv")
	if err != nil {
		t.Fatal(err)
	}
	var set testcase.Set
	for _, s := range sets {
		if s.Number == 2 { // live=[n1..n5]; n6 and n7 are not
			set = s
		}
	}
	cfg := testTune()
	cl := NewMemCluster(false)
	defer cl.Close()
	hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
	var buf bytes.Buffer
	d := New(cfg, cl, hub, &buf)
	if _, err := d.RunSet(set); err != nil {
		t.Fatal(err)
	}
	buf.Reset()
	d.PrintAllLogs()
	for _, id := range msg.NodeIDs() {
		want := "node=" + id + " alive=" + strconv.FormatBool(set.IsLive(id)) + " "
		if !strings.Contains(buf.String(), want) {
			t.Errorf("PrintLog header for %s does not say %q", id, strings.TrimSpace(want))
		}
	}
}

// compareToBaseline normalises both reports and reports the first difference.
func compareToBaseline(t *testing.T, bc baselineCase, got string) {
	t.Helper()
	raw, err := os.ReadFile(bc.want)
	if err != nil {
		t.Fatal(err)
	}
	want := string(raw)
	opts := baselineOptions(t, bc.csv, want, got)
	a := normaliseReport(want, opts)
	b := normaliseReport(got, opts)
	if len(a) != len(b) {
		t.Errorf("%s: the report has %d normalised lines, the baseline %d", bc.name, len(b), len(a))
	}
	bad := 0
	for i := 0; i < len(a) && i < len(b); i++ {
		if a[i] == b[i] {
			continue
		}
		if bad++; bad <= 10 {
			t.Errorf("%s: line %d differs\n baseline: %s\n      got: %s", bc.name, i+1, a[i], b[i])
		}
	}
	if bad > 10 {
		t.Errorf("%s: and %d more differing line(s)", bc.name, bad-10)
	}
}

// ---------------------------------------------------------------------------
// Normalisation
// ---------------------------------------------------------------------------

// normOptions says which sets need the two set-shaped normalisations.
type normOptions struct {
	// orderFree holds the sets in which some client submits more than one
	// request in a segment, so the sequence numbers the leader hands out are
	// not reproducible.
	orderFree map[int]bool
	// roundFree holds the sets that start view-change rounds and complete
	// none, so the number of rounds is a function of the wall clock.
	roundFree map[int]bool
}

// baselineOptions works out which sets need which normalisation: the
// order-free ones from the test file itself, the round-free ones from the two
// reports, so that a set is treated as round-free if either of them says so.
func baselineOptions(t *testing.T, csv, want, got string) normOptions {
	t.Helper()
	sets, err := testcase.Load(csv)
	if err != nil {
		t.Fatal(err)
	}
	o := normOptions{orderFree: map[int]bool{}, roundFree: map[int]bool{}}
	for _, s := range sets {
		if repeatsAClientInASegment(s) {
			o.orderFree[s.Number] = true
		}
	}
	for _, r := range []string{want, got} {
		for n := range roundFreeSets(r) {
			o.roundFree[n] = true
		}
	}
	return o
}

// repeatsAClientInASegment reports whether any client submits more than one
// request in the same segment of the set. Such a client's later requests follow
// its own previous reply rather than the driver's stagger, so they race with
// every other client's and the consensus order is not reproducible.
func repeatsAClientInASegment(s testcase.Set) bool {
	for _, seg := range segments(s.Txns) {
		seen := map[string]bool{}
		for _, idx := range seg {
			c := s.Txns[idx].Client()
			if seen[c] {
				return true
			}
			seen[c] = true
		}
	}
	return false
}

var reRounds = regexp.MustCompile(
	`^highest view installed on an honest live replica: \d+; view changes completed: (\d+); view-change rounds started: (\d+)$`)

// roundFreeSets finds the sets of a report that started view-change rounds and
// completed none.
func roundFreeSets(report string) map[int]bool {
	out := map[int]bool{}
	set := 0
	for _, l := range strings.Split(report, "\n") {
		if n, ok := runningSet(l); ok {
			set = n
			continue
		}
		m := reRounds.FindStringSubmatch(l)
		if m == nil {
			continue
		}
		completed, _ := strconv.Atoi(m[1])
		started, _ := strconv.Atoi(m[2])
		if completed == 0 && started > 0 {
			out[set] = true
		}
	}
	return out
}

var reRunningSet = regexp.MustCompile(`^Running set (\d+) \(`)

func runningSet(l string) (int, bool) {
	m := reRunningSet.FindStringSubmatch(l)
	if m == nil {
		return 0, false
	}
	n, err := strconv.Atoi(m[1])
	return n, err == nil
}

var (
	reElapsed    = regexp.MustCompile(`elapsed: [0-9][^,]*$`)
	reThroughput = regexp.MustCompile(`^throughput: .*$`)
	reLatency    = regexp.MustCompile(`\(\d+ms\)$`)
	reAlive      = regexp.MustCompile(`alive=(?:true|false)`)
	reNoReply    = regexp.MustCompile(`NO REPLY after \d+ attempt\(s\)(?: \(.*\))?$`)

	reVCFrom     = regexp.MustCompile(`^(    received VIEW-CHANGE for view \d+ from )n\d+$`)
	reVCTimer    = regexp.MustCompile(`^    timer expired with \d+ pending request\(s\); moving towards view (\d+)$`)
	reVCJoin     = regexp.MustCompile(`^    f\+1 view-change messages seen for view (\d+); joining$`)
	reRoundLine  = regexp.MustCompile(`^  n\d+: (view-change round for view \d+: leader=n\d+) view-change messages from \[[^\]]*\] (new-view installed=\w+)$`)
	reVHeader    = regexp.MustCompile(`^  V \(\d+ view-change messages\):$`)
	reVCDumpFrom = regexp.MustCompile(`^(    VIEW-CHANGE )from=n\d+( )`)

	reSeqRow     = regexp.MustCompile(`^  seq=\d+ +`)
	reSeqInEvent = regexp.MustCompile(`seq=\d+ `)
	reStatusLine = regexp.MustCompile(`^PrintStatus\(\d+\): `)
	// The mid-flight balance is printed in a fixed-width column, so the mask
	// has to swallow the padding with it and the line is right-trimmed after.
	reBalance     = regexp.MustCompile(`balance\(([A-J])\)=\d+ *`)
	rePreparedSeq = regexp.MustCompile(`^(      prepared )seq=\d+ `)

	reRoundCount = regexp.MustCompile(`view-change rounds started: \d+$`)
	reVCSent     = regexp.MustCompile(`view-changes-sent=\d+`)
	reNVSent     = regexp.MustCompile(`new-views-sent=\d+`)
	reBadSigs    = regexp.MustCompile(`invalid-signatures-dropped=\d+`)
	reLogHeader  = regexp.MustCompile(`^(node=n\d+ alive=<x> )view=\d+ leader=n\d+( )`)
	reDBRow      = regexp.MustCompile(`^(n\d+ +)\d+( +)`)
)

// normaliseReport turns one report into the lines the comparison uses.
func normaliseReport(report string, o normOptions) []string {
	lines := strings.Split(strings.ReplaceAll(report, "\r\n", "\n"), "\n")
	var out []string
	set := 0
	for i := 0; i < len(lines); {
		l := lines[i]
		if n, ok := runningSet(l); ok {
			set = n
		}
		loose, rounds := o.orderFree[set], o.roundFree[set]

		// The PrintView section of a round-free set is one entry per round.
		if rounds && strings.HasPrefix(l, "-- PrintView --") {
			out = append(out, "-- PrintView -- <rounds not compared>")
			for i++; i < len(lines) && !strings.HasPrefix(lines[i], "-- "); i++ {
			}
			continue
		}
		// The V set of a NEW-VIEW carries whichever 2f+1 view-change messages
		// the leader gathered first.
		if reVHeader.MatchString(l) {
			out = append(out, l)
			i++
			var entries []string
			for i < len(lines) && strings.HasPrefix(lines[i], "    VIEW-CHANGE from=") {
				e := []string{reVCDumpFrom.ReplaceAllString(lines[i], "${1}from=<peer>${2}")}
				for i++; i < len(lines) && strings.HasPrefix(lines[i], "      prepared "); i++ {
					p := lines[i]
					if loose {
						p = rePreparedSeq.ReplaceAllString(p, "${1}seq=<n> ")
					}
					e = append(e, p)
				}
				entries = append(entries, strings.Join(e, "\n"))
			}
			out = append(out, dedupeSorted(entries)...)
			continue
		}
		// Which replicas reported a round, and whose messages each of them had
		// logged, is a race.
		if l == "view-change rounds observed:" {
			out = append(out, l)
			i++
			var blk []string
			for ; i < len(lines) && reRoundLine.MatchString(lines[i]); i++ {
				r := reRoundLine.ReplaceAllString(lines[i], "  $1 $2")
				if rounds {
					r = regexp.MustCompile(`for view \d+: leader=n\d+`).ReplaceAllString(r, "for view <v>: leader=<n>")
				}
				blk = append(blk, r)
			}
			out = append(out, dedupeSorted(blk)...)
			continue
		}
		// The events of one replica, recorded by several goroutines.
		if l == "  events:" {
			out = append(out, l)
			i++
			var blk []string
			for ; i < len(lines) && strings.HasPrefix(lines[i], "    "); i++ {
				e := canonicalEvent(lines[i], loose, rounds)
				if e != "" {
					blk = append(blk, e)
				}
			}
			out = append(out, dedupeSorted(blk)...)
			continue
		}
		// The per-sequence log rows and the status table of an order-free set.
		if loose && reSeqRow.MatchString(l) {
			var blk []string
			for ; i < len(lines) && reSeqRow.MatchString(lines[i]); i++ {
				blk = append(blk, reSeqRow.ReplaceAllString(lines[i], "  seq=<n> "))
			}
			sort.Strings(blk)
			out = append(out, blk...)
			continue
		}
		if loose && reStatusLine.MatchString(l) {
			var blk []string
			for ; i < len(lines) && reStatusLine.MatchString(lines[i]); i++ {
				blk = append(blk, reStatusLine.ReplaceAllString(lines[i], "PrintStatus(<n>): "))
			}
			sort.Strings(blk)
			out = append(out, blk...)
			continue
		}
		out = append(out, normaliseLine(l, loose, rounds))
		i++
	}
	return out
}

// normaliseLine applies the per-line rules.
func normaliseLine(l string, loose, rounds bool) string {
	l = reAlive.ReplaceAllString(l, "alive=<x>")
	l = reElapsed.ReplaceAllString(l, "elapsed: <t>")
	l = reThroughput.ReplaceAllString(l, "throughput: <t>")
	l = reLatency.ReplaceAllString(l, "(<t>)")
	// The retry rule names the silence it measured, which is a duration, and
	// the baseline predates the rule and names nothing.
	l = reNoReply.ReplaceAllString(l, "NO REPLY")
	if loose {
		l = strings.TrimRight(reBalance.ReplaceAllString(l, "balance($1)=<n> "), " ")
	}
	if rounds {
		l = reRoundCount.ReplaceAllString(l, "view-change rounds started: <n>")
		l = reVCSent.ReplaceAllString(l, "view-changes-sent=<n>")
		l = reNVSent.ReplaceAllString(l, "new-views-sent=<n>")
		l = reBadSigs.ReplaceAllString(l, "invalid-signatures-dropped=<n>")
		l = reLogHeader.ReplaceAllString(l, "${1}view=<v> leader=<n>${2}")
		l = reDBRow.ReplaceAllString(l, "${1}<v>${2}")
	}
	return l
}

// canonicalEvent rewrites one recorded event, and returns "" for an event that
// is dropped altogether.
func canonicalEvent(l string, loose, rounds bool) string {
	if rounds && isViewChangeEvent(l) {
		return ""
	}
	l = reVCFrom.ReplaceAllString(l, "${1}<peer>")
	// Whether a replica moved because its own timer expired or because f+1
	// peers were already moving is a race between the two.
	l = reVCTimer.ReplaceAllString(l, "    moving towards view $1")
	l = reVCJoin.ReplaceAllString(l, "    moving towards view $1")
	if loose {
		l = reSeqInEvent.ReplaceAllString(l, "seq=<n> ")
		l = strings.TrimRight(reBalance.ReplaceAllString(l, "balance($1)=<n> "), " ")
	}
	return l
}

// isViewChangeEvent reports whether an event belongs to the view-change
// machinery, which in a round-free set repeats once per rotation.
func isViewChangeEvent(l string) bool {
	l = strings.TrimSpace(l)
	for _, p := range []string{
		"timer expired with ", "f+1 view-change messages seen ",
		"VIEW-CHANGE to view ", "received VIEW-CHANGE for view ",
		"dropped VIEW-CHANGE", "rejected VIEW-CHANGE",
		"entered view ", "NEW-VIEW ",
	} {
		if strings.HasPrefix(l, p) {
			return true
		}
	}
	return false
}

// dedupeSorted sorts a block and drops the repetitions the normalisation
// created, so that a race over how many of the same canonical line were
// recorded cannot fail the comparison.
func dedupeSorted(blk []string) []string {
	sort.Strings(blk)
	var out []string
	for i, e := range blk {
		if i > 0 && e == blk[i-1] && repeatable(e) {
			continue
		}
		out = append(out, strings.Split(e, "\n")...)
	}
	return out
}

// repeatable says which canonical lines may legitimately appear a different
// number of times in two runs: the ones the normalisation collapsed a racing
// set of peers or triggers into.
func repeatable(e string) bool {
	t := strings.TrimSpace(e)
	return strings.HasPrefix(t, "received VIEW-CHANGE for view") ||
		strings.HasPrefix(t, "moving towards view") ||
		strings.HasPrefix(t, "view-change round for view") ||
		strings.HasPrefix(t, "VIEW-CHANGE from=<peer>")
}
