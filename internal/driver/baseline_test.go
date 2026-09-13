package driver

// The baseline test. It runs both supplied CSV files on the shipped defaults
// and compares the whole report, line for line, against the report the program
// produced before any of the bonus features existed, with an audited correction
// to testcases set 7 for quorum-paced view-change timers
// (tests/baseline/{testcases,demo}.txt). In that set, four valid view-change
// senders cannot move the honest replicas past view 2; the faulty n3 no longer
// becomes leader in view 3. Its changed log, counters and proposal events belong
// in the corrected expectation, not in a blanket normalisation of those fields.
// The equivocation cases (testcases 5, 6, 8 and demo 3) have also been refreshed
// for the overlapping pairs (1,2), (2,3), ... . Their updated sequence numbers,
// recovery evidence and local events are explicit baseline data.
// A bonus feature still may not change a plain run, and runs only when its own
// parameter is given.
//
// Almost everything is compared literally: the per-transaction result lines,
// the PrintDB rows, the PrintStatus tables, the PrintView contents, the
// per-sequence PrintLog rows, the per-replica counters, the pending lists, and
// the money-conservation and agreement verdicts. Seven things are normalised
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
//     completes none. The original set 7 rotated until the clients stopped,
//     giving five or six rounds depending on the clock. That historical
//     normalisation covers round counters and view-change diagnostics, but
//     not proposal events, collected votes or request log contents. The
//     corrected set 7 expectation explicitly records how quorum-paced waiting
//     changes those latter fields. The replies, datastores, per-sequence
//     status, log rows, pending lists and counters that do not count rounds
//     remain strict.
//
//  6. Positive attempt counts on answered requests. A reply can race with the
//     next client timeout, and the corrected view-change timer can complete
//     recovery before the first retransmission. Reply counts, results,
//     balances, views and the read/consensus path are still compared literally
//     (apart from the concurrent-balance rule above). Zero or malformed attempt
//     counts are not normalised. The client retry tests check the retry budgets
//     independently of the scheduling of a complete cluster.
//
//  7. The VIEW-CHANGE evidence union at the CSV-declared targets of a recoverable
//     overlapping equivocation attack. The selected senders can include different
//     numbers of lower-branch recipients, who have no prepared certificates.
//     Local PRE-PREPARE, certificate rejection and prepared-count diagnostics
//     are compared literally; certificate-based request adoption is not allowed.
//     V still must contain five distinct registered senders; view/checkpoint
//     metadata and inconsistent per-message prepared counts remain visible.

import (
	"bytes"
	"flag"
	"fmt"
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
// shipped defaults and holds its report to the reviewed baseline.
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
	// overlap identifies the supplied attacks whose two branches overlap and
	// whose higher branch has a complete old-view prepared certificate set.
	overlap map[int]overlapHistory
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
	o := normOptions{orderFree: map[int]bool{}, roundFree: map[int]bool{}, overlap: map[int]overlapHistory{}}
	for _, s := range sets {
		if repeatsAClientInASegment(s) {
			o.orderFree[s.Number] = true
		}
		if history, ok := overlapHistoryFor(s, want); ok {
			o.overlap[s.Number] = history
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
	reElapsed       = regexp.MustCompile(`elapsed: [0-9][^,]*$`)
	reThroughput    = regexp.MustCompile(`^throughput: .*$`)
	reLatency       = regexp.MustCompile(`\(\d+(?:\.\d)?ms\)$`)
	reAlive         = regexp.MustCompile(`alive=(?:true|false)`)
	reNoReply       = regexp.MustCompile(`NO REPLY after \d+ attempt\(s\)(?: \(.*\))?$`)
	reReplyAttempts = regexp.MustCompile(`( replies=\d+ )attempts=[1-9]\d*( (?:consensus|read-only(?: -> consensus)?) \(\d+(?:\.\d)?ms\))$`)

	reVCFrom         = regexp.MustCompile(`^(    received VIEW-CHANGE for view \d+ from )n\d+$`)
	reVCTimer        = regexp.MustCompile(`^    timer expired with \d+ pending request\(s\); moving towards view (\d+)$`)
	reVCJoin         = regexp.MustCompile(`^    f\+1 view-change messages seen for view (\d+); joining$`)
	reRoundLine      = regexp.MustCompile(`^  n\d+: (view-change round for view \d+: leader=n\d+) view-change messages from \[[^\]]*\] (new-view installed=\w+)$`)
	reVHeader        = regexp.MustCompile(`^  V \((\d+) view-change messages\):$`)
	reVCDumpFrom     = regexp.MustCompile(`^(    VIEW-CHANGE )from=n\d+( )`)
	reVCDumpSender   = regexp.MustCompile(`^    VIEW-CHANGE from=([^ ]+) `)
	reVCDumpPrepared = regexp.MustCompile(`^(    VIEW-CHANGE from=<peer> new-view=\d+ min-s=\d+ prepared=)(\d+)$`)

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
			var metadata []string
			_, overlap := o.overlap[set]
			recordCount, validSenders := 0, true
			senders := map[string]bool{}
			for i < len(lines) && strings.HasPrefix(lines[i], "    VIEW-CHANGE from=") {
				recordCount++
				m := reVCDumpSender.FindStringSubmatch(lines[i])
				if m == nil || !msg.IsReplica(m[1]) || senders[m[1]] {
					validSenders = false
				}
				if m != nil {
					senders[m[1]] = true
				}
				e := []string{reVCDumpFrom.ReplaceAllString(lines[i], "${1}from=<peer>${2}")}
				preparedCount := 0
				for i++; i < len(lines) && strings.HasPrefix(lines[i], "      prepared "); i++ {
					preparedCount++
					p := lines[i]
					if loose {
						p = rePreparedSeq.ReplaceAllString(p, "${1}seq=<n> ")
					}
					if overlap {
						// The selected senders vary, including lower-branch
						// recipients with no prepared evidence; compare the union.
						entries = append(entries, p)
					} else {
						e = append(e, p)
					}
				}
				if overlap {
					header := e[0]
					if m := reVCDumpPrepared.FindStringSubmatch(header); m != nil {
						count, _ := strconv.Atoi(m[2])
						if count == preparedCount {
							header = m[1] + "<certificate arrivals>"
						}
					}
					metadata = append(metadata, header)
				} else {
					entries = append(entries, strings.Join(e, "\n"))
				}
			}
			if overlap {
				m := reVHeader.FindStringSubmatch(l)
				announced, _ := strconv.Atoi(m[1])
				if announced != msg.Quorum || recordCount != announced || !validSenders {
					out = append(out, fmt.Sprintf("    invalid VIEW-CHANGE collection: announced=%d actual=%d distinct=%d valid-replicas=%t", announced, recordCount, len(senders), validSenders))
				}
				out = append(out, dedupeSorted(metadata)...)
				sort.Strings(entries)
				for j, entry := range entries {
					if j == 0 || entry != entries[j-1] {
						out = append(out, entry)
					}
				}
			} else {
				out = append(out, dedupeSorted(entries)...)
			}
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
	l = reReplyAttempts.ReplaceAllString(l, "${1}attempts=<n>${2}")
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

func TestAnsweredAttemptsAreNormalisedWithoutChangingResultEvidence(t *testing.T) {
	const result = "  (A, B, 1)      A        SUCCESS                      balance(A)=9   view=3 replies=3 attempts=2 consensus (14ms)"
	want := normaliseLine(result, false, false)
	for _, attempts := range []string{"1", "3", "20"} {
		line := strings.Replace(result, "attempts=2", "attempts="+attempts, 1)
		if got := normaliseLine(line, false, false); got != want {
			t.Errorf("positive attempt count %s changed the comparison: %s", attempts, got)
		}
	}
	for _, change := range []struct{ name, from, to string }{
		{"reply count", "replies=3", "replies=2"},
		{"result", "SUCCESS", "FAILED (insufficient balance)"},
		{"balance", "balance(A)=9", "balance(A)=8"},
		{"view", "view=3", "view=2"},
		{"transaction", "(A, B, 1)", "(A, C, 1)"},
		{"path", "consensus", "read-only"},
		{"zero attempts", "attempts=2", "attempts=0"},
		{"negative attempts", "attempts=2", "attempts=-1"},
	} {
		t.Run(change.name, func(t *testing.T) {
			line := strings.Replace(result, change.from, change.to, 1)
			if got := normaliseLine(line, false, false); got == want {
				t.Fatalf("normalisation hid changed %s: %s", change.name, line)
			}
		})
	}
}

func TestDecimalLatenciesAreNormalisedWithoutChangingResultEvidence(t *testing.T) {
	const result = "  (A, B, 1)      A        SUCCESS                      balance(A)=9   view=3 replies=3 attempts=2 consensus (14.2ms)"
	const want = "  (A, B, 1)      A        SUCCESS                      balance(A)=9   view=3 replies=3 attempts=<n> consensus (<t>)"
	for _, latency := range []string{"0ms", "14ms", "0.0ms", "14.2ms", "1000.9ms"} {
		for _, attempts := range []string{"1", "2", "20"} {
			line := strings.Replace(result, "14.2ms", latency, 1)
			line = strings.Replace(line, "attempts=2", "attempts="+attempts, 1)
			if got := normaliseLine(line, false, false); got != want {
				t.Errorf("latency %s, attempts %s: got %q, want %q", latency, attempts, got, want)
			}
		}
	}
	for _, change := range []struct{ name, from, to string }{
		{"reply count", "replies=3", "replies=2"},
		{"result", "SUCCESS", "FAILED (insufficient balance)"},
		{"balance", "balance(A)=9", "balance(A)=8"},
		{"view", "view=3", "view=2"},
		{"transaction", "(A, B, 1)", "(A, C, 1)"},
		{"path", "consensus", "read-only"},
		{"zero attempts", "attempts=2", "attempts=0"},
		{"negative attempts", "attempts=2", "attempts=-1"},
		{"negative latency", "14.2ms", "-14.2ms"},
		{"malformed latency", "14.2ms", "14..2ms"},
	} {
		t.Run(change.name, func(t *testing.T) {
			line := strings.Replace(result, change.from, change.to, 1)
			if got := normaliseLine(line, false, false); got == want {
				t.Fatalf("normalisation hid changed %s: %s", change.name, line)
			}
		})
	}
}

type overlapValue struct{ request, digest string }

type overlapHistory struct {
	primary string
	targets map[string]bool
	low     map[int]overlapValue
	high    map[int]overlapValue
}

var (
	reOldPrepared        = regexp.MustCompile(`^      prepared seq=(\d+) view=1 digest=([0-9a-f]+) req=(.+) prepares=5$`)
	rePrintLogNode       = regexp.MustCompile(`^-- PrintLog\((n\d+)\) --$`)
	reLocalPP            = regexp.MustCompile(`^    PP seq=(\d+) digest=([0-9a-f]+) req=(.+)$`)
	reAdoptedPP          = regexp.MustCompile(`^    adopted PRE-PREPARE seq=(\d+) from certificate$`)
	reHeldConflict       = regexp.MustCompile(`^    rejected PRE-PREPARE seq=(\d+): view 1 already holds digest ([0-9a-f]+)$`)
	rePreparedDiagnostic = regexp.MustCompile(`^    VIEW-CHANGE to view 2 with (\d+) prepared certificate\(s\)$`)
	reOtherRejects       = regexp.MustCompile(`other-rejects=(\d+)`)
)

// overlapHistoryFor recognises only the supplied, recoverable overlap attack.
// The CSV fixes the recipients and requests; the baseline V set fixes the exact
// digest of each higher-branch certificate. A missing certificate, unexpected
// sequence/view/digest or a different fault configuration disables this rule.
func overlapHistoryFor(s testcase.Set, want string) (overlapHistory, bool) {
	h := overlapHistory{primary: msg.LeaderOf(1), targets: map[string]bool{}, low: map[int]overlapValue{}, high: map[int]overlapValue{}}
	if len(s.Byzantine) != 1 || !s.IsByzantine(h.primary) || s.Attacks.Crash || s.Attacks.Sign || len(s.Attacks.Equiv) == 0 || repeatsAClientInASegment(s) {
		return h, false
	}
	for _, target := range s.Attacks.Equiv {
		if !s.IsLive(target) || s.IsByzantine(target) || s.Attacks.IsDark(target) {
			return h, false
		}
		h.targets[target] = true
	}
	for _, txn := range s.Txns {
		if txn.Type != msg.OpRead {
			h.low[len(h.low)+1] = overlapValue{request: txn.String()}
		}
	}
	set := 0
	for _, line := range strings.Split(strings.ReplaceAll(want, "\r\n", "\n"), "\n") {
		if n, ok := runningSet(line); ok {
			set = n
		}
		if set != s.Number {
			continue
		}
		m := reOldPrepared.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		seq, _ := strconv.Atoi(m[1])
		low, ok := h.low[seq-1]
		if !ok || low.request != m[3] {
			return h, false
		}
		value := overlapValue{request: m[3], digest: m[2]}
		if existing, ok := h.high[seq]; ok && existing != value {
			return h, false
		}
		h.high[seq] = value
		h.low[seq-1] = value
	}
	return h, len(h.low) > 1 && len(h.high) == len(h.low)
}

func overlapScheduleFixture(certificateFirst bool) string {
	var b strings.Builder
	b.WriteString("Running set 5 (2 transactions)\n")
	b.WriteString("PrintStatus(1): n1=E n6=E\nPrintStatus(2): n1=E n6=E\nPrintStatus(3): n1=E n6=E\n")
	b.WriteString("NEW-VIEW view=2 leader=n2 accepted by [n1, n2, n3, n4, n5, n6, n7]\n  V (5 view-change messages):\n")
	for _, peer := range []string{"n1", "n2", "n3", "n4", "n6"} {
		count := 2
		if peer == "n6" && !certificateFirst {
			count = 1
		}
		fmt.Fprintf(&b, "    VIEW-CHANGE from=%s new-view=2 min-s=0 prepared=%d\n", peer, count)
		if count == 2 {
			b.WriteString("      prepared seq=2 view=1 digest=aaaa req=(A, J, 1) prepares=5\n")
		}
		b.WriteString("      prepared seq=3 view=1 digest=bbbb req=(B, I, 1) prepares=5\n")
	}
	b.WriteString("  O (3 pre-prepares for the new view):\n      PRE-PREPARE seq=1 digest=cccc req=<no-op>\n      PRE-PREPARE seq=2 digest=aaaa req=(A, J, 1)\n      PRE-PREPARE seq=3 digest=bbbb req=(B, I, 1)\n")
	primaryRejects, targetRejects, prepared := 1, 1, 2
	if !certificateFirst {
		primaryRejects, targetRejects, prepared = 2, 2, 1
	}
	b.WriteString("-- PrintLog(n1) --\nnode=n1 alive=true view=2 leader=n2\n")
	fmt.Fprintf(&b, "executed=2 pre-prepares-sent=4 other-rejects=%d\n", primaryRejects)
	b.WriteString("  events:\n    equivocation attack: (A, J, 1) assigned seq 1 to [n6] and seq 2 to everyone else\n    equivocation attack: (B, I, 1) assigned seq 2 to [n6] and seq 3 to everyone else\n")
	b.WriteString("-- PrintLog(n6) --\nnode=n6 alive=true view=2 leader=n2\n")
	fmt.Fprintf(&b, "executed=2 pre-prepares-sent=0 other-rejects=%d\n", targetRejects)
	b.WriteString("  seq=1 view=2 status=E digest=cccc req=<no-op>\n  seq=2 view=2 status=E digest=aaaa req=(A, J, 1)\n  seq=3 view=2 status=E digest=bbbb req=(B, I, 1)\n  events:\n    PP seq=1 digest=aaaa req=(A, J, 1)\n")
	if certificateFirst {
		b.WriteString("    adopted PRE-PREPARE seq=2 from certificate\n    rejected PRE-PREPARE seq=2: view 1 already holds digest aaaa\n")
	} else {
		b.WriteString("    PP seq=2 digest=bbbb req=(B, I, 1)\n    rejected PRE-PREPARE seq=2: view 1 already holds digest bbbb\n")
	}
	b.WriteString("    adopted PRE-PREPARE seq=3 from certificate\n")
	fmt.Fprintf(&b, "    VIEW-CHANGE to view 2 with %d prepared certificate(s)\n", prepared)
	b.WriteString("    entered view 2 (leader n2), replaying 3 pre-prepare(s)\n    executed seq=2 (A, J, 1) -> SUCCESS balance(A)=9\n")
	return b.String()
}

func TestOverlapHistoryNormalisationPreservesConsensusEvidence(t *testing.T) {
	set := testcase.Set{Number: 5, Live: []string{"n1", "n2", "n3", "n4", "n5", "n6", "n7"},
		Byzantine: []string{"n1"}, Attacks: msg.AttackSpec{Equiv: []string{"n6"}},
		Txns: []testcase.Txn{{Type: msg.OpTransfer, Sender: "A", Receiver: "J", Amount: 1}, {Type: msg.OpTransfer, Sender: "B", Receiver: "I", Amount: 1}}}
	a, b := overlapScheduleFixture(true), overlapScheduleFixture(false)
	history, ok := overlapHistoryFor(set, a)
	if !ok {
		t.Fatal("fixture should qualify for the CSV/proof-gated overlap rule")
	}
	opts := normOptions{overlap: map[int]overlapHistory{5: history}}
	normalise := func(raw string) string { return strings.Join(normaliseReport(raw, opts), "\n") }
	want := normalise(a)
	if got := normalise(b); got == want {
		t.Fatal("certificate adoption must not be hidden as an arrival-order difference")
	}
	if strings.Join(normaliseReport(a, normOptions{}), "\n") == strings.Join(normaliseReport(b, normOptions{}), "\n") {
		t.Fatal("arrival histories must remain distinguishable outside the gated equivocation rule")
	}
	for _, change := range []struct{ name, from, to string }{
		{"final status", "PrintStatus(2): n1=E n6=E", "PrintStatus(2): n1=E n6=PP"},
		{"final log digest", "  seq=2 view=2 status=E digest=aaaa", "  seq=2 view=2 status=E digest=dddd"},
		{"final view", "node=n6 alive=true view=2", "node=n6 alive=true view=3"},
		{"prepared union digest", "prepared seq=2 view=1 digest=aaaa", "prepared seq=2 view=1 digest=dddd"},
		{"prepared union view", "prepared seq=2 view=1", "prepared seq=2 view=3"},
		{"V new view", "VIEW-CHANGE from=n6 new-view=2", "VIEW-CHANGE from=n6 new-view=3"},
		{"V watermark", "VIEW-CHANGE from=n6 new-view=2 min-s=0", "VIEW-CHANGE from=n6 new-view=2 min-s=1"},
		{"V inconsistent prepared count", "VIEW-CHANGE from=n6 new-view=2 min-s=0 prepared=2", "VIEW-CHANGE from=n6 new-view=2 min-s=0 prepared=1"},
		{"V missing member", "    VIEW-CHANGE from=n1 new-view=2 min-s=0 prepared=2\n      prepared seq=2 view=1 digest=aaaa req=(A, J, 1) prepares=5\n      prepared seq=3 view=1 digest=bbbb req=(B, I, 1) prepares=5\n", ""},
		{"V duplicate sender", "VIEW-CHANGE from=n6 new-view=2", "VIEW-CHANGE from=n1 new-view=2"},
		{"V unknown sender", "VIEW-CHANGE from=n6 new-view=2", "VIEW-CHANGE from=n8 new-view=2"},
		{"V printed size", "V (5 view-change messages)", "V (6 view-change messages)"},
		{"O sequence", "PRE-PREPARE seq=2 digest=aaaa req=(A, J, 1)", "PRE-PREPARE seq=4 digest=aaaa req=(A, J, 1)"},
		{"assignment", "assigned seq 2 to [n6] and seq 3", "assigned seq 4 to [n6] and seq 5"},
		{"result", "SUCCESS balance(A)=9", "FAILED balance(A)=10"},
		{"extra target rejection", "pre-prepares-sent=0 other-rejects=1", "pre-prepares-sent=0 other-rejects=2"},
		{"extra primary rejection", "pre-prepares-sent=4 other-rejects=1", "pre-prepares-sent=4 other-rejects=2"},
		{"unrelated rejection event", "    adopted PRE-PREPARE seq=2 from certificate", "    adopted PRE-PREPARE seq=2 from certificate\n    rejected PREPARE: invalid signature"},
		{"wrong lower digest", "PP seq=1 digest=aaaa", "PP seq=1 digest=dddd"},
		{"wrong conflict digest", "view 1 already holds digest aaaa", "view 1 already holds digest dddd"},
		{"wrong local prepared count", "VIEW-CHANGE to view 2 with 2 prepared", "VIEW-CHANGE to view 2 with 1 prepared"},
	} {
		t.Run(change.name, func(t *testing.T) {
			changed := strings.Replace(a, change.from, change.to, 1)
			if changed == a {
				t.Fatal("mutation did not modify the fixture")
			}
			if normalise(changed) == want {
				t.Fatalf("normalisation hid changed %s", change.name)
			}
		})
	}
	for _, change := range []struct{ name, from, to string }{
		{"missing proof", "prepared seq=2 view=1 digest=aaaa", "prepared seq=9 view=1 digest=aaaa"},
		{"wrong request", "req=(A, J, 1) prepares=5", "req=(A, I, 1) prepares=5"},
	} {
		t.Run("gate/"+change.name, func(t *testing.T) {
			if _, ok := overlapHistoryFor(set, strings.ReplaceAll(a, change.from, change.to)); ok {
				t.Fatalf("invalid baseline evidence enabled overlap normalisation: %s", change.name)
			}
		})
	}
	set.Attacks.Equiv = nil
	if _, ok := overlapHistoryFor(set, a); ok {
		t.Fatal("a CSV without equivocation must not enable this rule")
	}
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
