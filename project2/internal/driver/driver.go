// Package driver runs the CSV test files: it configures the replicas for each
// set, drives the ten clients, and implements the PrintLog / PrintDB /
// PrintStatus / PrintView inspection commands.
package driver

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"pbftbank/internal/bench"
	"pbftbank/internal/client"
	"pbftbank/internal/msg"
	"pbftbank/internal/node"
	"pbftbank/internal/testcase"
)

// Config holds the tunables of one driver run.
type Config struct {
	Auto bool
	// Summary shortens the report --auto prints to the per-set result block
	// and the datastore table. The whole report is still rendered -- --summary
	// selects sections of it to print, so printall can still replay the rest --
	// and it does nothing on its own: --auto is the only mode that prints a
	// report without being asked to.
	Summary        bool
	Verbose        bool
	Sets           []int
	Stagger        time.Duration
	ClientTimeout  time.Duration
	ReplicaTimeout time.Duration
	Delay          time.Duration
	// The client retry rule. MinAttempts is the floor below which no
	// request is abandoned; ClientStallWindow is how long the hub must go
	// without a reply for *any* client before it may abandon one; MaxAttempts
	// is the hard cap. A zero ClientStallWindow means four client timer
	// periods and a zero MaxAttempts means the hub's default of 20.
	MinAttempts       int
	ClientStallWindow time.Duration
	MaxAttempts       int
	SetDeadline       time.Duration
	// The three bonus features, all off unless their own parameter is given.
	//
	// CheckpointPeriod is how many executed requests separate two checkpoints
	// at every replica; zero disables checkpointing altogether. FastPathWait is
	// how long the collector waits for all 3f+1 prepares before falling back to
	// the commit phase; zero turns the optimistic fast path off and runs the
	// original two-phase protocol. ThresholdSignatures makes the vote messages
	// carry Shoup threshold signature shares and the certificates one combined
	// signature instead of a quorum of ed25519 votes.
	CheckpointPeriod    int
	FastPathWait        time.Duration
	ThresholdSignatures bool
	// The SmallBank account population a flush seeds. RunBench sets these for
	// the duration of a benchmark; a CSV set leaves them at zero.
	BenchAccounts int
	BenchChecking int
	BenchSavings  int
	// The stall hook: each replica in StallNodes alternates between holding
	// everything it sends for StallFor and sending freely for StallRunFor,
	// starting once it has sent StallAfter messages in the set and lasting
	// StallCycles stalls (zero means the rest of the set). It reproduces
	// replicas that an oversubscribed machine keeps taking off the CPU.
	// Nothing on the command line sets these; the view-change regression test
	// does.
	StallNodes  []string
	StallFor    time.Duration
	StallRunFor time.Duration
	StallAfter  int
	StallCycles int
}

// DefaultConfig returns the tuned defaults documented in the README.
func DefaultConfig() Config {
	return Config{
		Stagger:           10 * time.Millisecond,
		ClientTimeout:     3 * time.Second,
		ReplicaTimeout:    1200 * time.Millisecond,
		Delay:             150 * time.Millisecond,
		MinAttempts:       4,
		ClientStallWindow: 0, // four client timer periods
		MaxAttempts:       client.DefaultMaxAttempts,
		// The three bonus features are off. Each of them changes what the
		// replicas send and how long a set takes, and a bonus feature may not
		// change the output of a plain run: they are switched on by
		// --checkpoint-period, --fast-path and --threshold-signatures, and by
		// nothing else. The README measures all three.
		CheckpointPeriod:    node.DefaultCheckpointPeriod,
		FastPathWait:        0,
		ThresholdSignatures: false,
		SetDeadline:         90 * time.Second,
	}
}

// SetResult records what happened during one test set.
type SetResult struct {
	Set        testcase.Set
	Outcomes   []client.Outcome
	Elapsed    time.Duration
	Executed   int
	NoReply    int
	Skipped    int // subset of NoReply: rows that were never transmitted
	Installed  int // views installed by at least a quorum of replicas
	Rounds     int // view-change rounds any honest live replica went through
	FinalView  int
	Balances   map[string][]int // node -> balances in client order
	Consistent bool
	Conserved  bool
	// Comparable lists, in node order, the replicas the agreement check was
	// drawn from: live, honest, not kept in the dark and still answering. The
	// first of them is the reference the others were compared against.
	// Consistent means nothing unless there are at least two.
	Comparable []string
	// Unreachable holds one line per replica that did not answer the
	// inspection calls at the end of the set. A replica that dies is a result
	// to report, not a reason to abandon the remaining sets.
	Unreachable []string
}

// Driver runs sets against a cluster.
type Driver struct {
	cfg     Config
	cluster Cluster
	hub     *client.Hub
	out     io.Writer
	// epoch is bumped by every flush and handed to all seven replicas and to
	// the client hub, so that a message left over from the previous set is
	// recognisable as such wherever it lands.
	epoch int
	// last is the report of the set that finished most recently, rendered when
	// that set completed and kept so that every mode -- and the printall prompt
	// command -- prints the same bytes. It stays nil until a set has completed.
	last renderedReport
}

// New builds a driver.
func New(cfg Config, cl Cluster, hub *client.Hub, out io.Writer) *Driver {
	return &Driver{cfg: cfg, cluster: cl, hub: hub, out: out}
}

func (d *Driver) printf(format string, a ...any) { fmt.Fprintf(d.out, format, a...) }

// ---------------------------------------------------------------------------
// Running a set
// ---------------------------------------------------------------------------

// Flush resets every replica and every client, and installs the set's live and
// Byzantine configuration.
func (d *Driver) Flush(s testcase.Set) error {
	d.epoch++
	for _, id := range msg.NodeIDs() {
		cfg := msg.SetConfig{
			SetNumber:           s.Number,
			Epoch:               d.epoch,
			Alive:               s.IsLive(id),
			ReplicaTimeoutMs:    int(d.cfg.ReplicaTimeout / time.Millisecond),
			DelayMs:             int(d.cfg.Delay / time.Millisecond),
			CheckpointPeriod:    d.cfg.CheckpointPeriod,
			FastPathWaitMs:      int(d.cfg.FastPathWait / time.Millisecond),
			ThresholdSignatures: d.cfg.ThresholdSignatures,
			BenchAccounts:       d.cfg.BenchAccounts,
			BenchChecking:       d.cfg.BenchChecking,
			BenchSavings:        d.cfg.BenchSavings,
			Verbose:             d.cfg.Verbose,
		}
		if s.IsByzantine(id) {
			cfg.Attacks = s.Attacks
		}
		if d.cfg.StallFor > 0 && contains(d.cfg.StallNodes, id) {
			cfg.StallMs = int(d.cfg.StallFor / time.Millisecond)
			cfg.StallRunMs = int(d.cfg.StallRunFor / time.Millisecond)
			cfg.StallAfterSends = d.cfg.StallAfter
			cfg.StallCycles = d.cfg.StallCycles
		}
		if _, err := d.cluster.Control(id, msg.ControlReq{Op: msg.OpFlush, Cfg: cfg}); err != nil {
			return fmt.Errorf("flushing %s for set %d: %w", id, s.Number, err)
		}
	}
	d.hub.SetTimings(d.cfg.ClientTimeout, d.cfg.MinAttempts, d.cfg.ClientStallWindow, d.cfg.MaxAttempts)
	// Reset last, so that the silence the retry rule measures starts when the
	// set does rather than when its parameters were installed.
	d.hub.Reset(d.cfg.Verbose, d.epoch)
	return nil
}

// RunSet executes the transactions of one set and returns the result.
func (d *Driver) RunSet(s testcase.Set) (SetResult, error) {
	if err := d.Flush(s); err != nil {
		return SetResult{}, err
	}
	res := SetResult{Set: s}
	outcomes := make([]client.Outcome, len(s.Txns))
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), d.cfg.SetDeadline)
	defer cancel()
	generation := d.hub.Generation()
	halted := map[string]string{}

	// Transactions are dispatched in file order. Different clients run in
	// parallel; a single client is closed-loop and waits for its previous
	// reply. Read-only rows form their own segment so that they observe the
	// state produced by the transfers written before them in the file.
	for _, seg := range segments(s.Txns) {
		if ctx.Err() != nil {
			break
		}
		var wg sync.WaitGroup
		byClient := map[string][]int{}
		var order []string
		for _, idx := range seg {
			c := s.Txns[idx].Client()
			if _, ok := byClient[c]; !ok {
				order = append(order, c)
			}
			byClient[c] = append(byClient[c], idx)
		}
		segStart := time.Now()
		for _, c := range order {
			if halted[c] != "" {
				continue
			}
			idxs := byClient[c]
			wg.Add(1)
			go func(cl string, idxs []int) {
				defer wg.Done()
				for i, idx := range idxs {
					if ctx.Err() != nil {
						return
					}
					// The client's first request is staggered by its position
					// in the file so that the leader's arrival order matches
					// the order written in the test file. Later requests of the
					// same client follow its previous reply immediately, which
					// is what a closed-loop client does.
					if i == 0 {
						if wait := time.Until(segStart.Add(time.Duration(idx) * d.cfg.Stagger)); wait > 0 {
							timer := time.NewTimer(wait)
							select {
							case <-timer.C:
							case <-ctx.Done():
								timer.Stop()
								return
							}
						}
					}
					t := s.Txns[idx]
					o := d.hub.SubmitContext(ctx, generation, cl, t.Type, t.Sender, t.Receiver, t.Amount)
					outcomes[idx] = o
					if !o.OK {
						return
					}
				}
			}(c, idxs)
		}
		// Every blocking producer operation observes ctx. Joining here also on
		// deadline prevents either a queued row or a staggered worker from
		// entering the next segment or the next set's reset.
		wg.Wait()
		for _, idx := range seg {
			o := outcomes[idx]
			if o.Req != nil && !o.OK {
				halted[s.Txns[idx].Client()] = o.GaveUp
			}
		}
	}
	deadlineReached := ctx.Err() != nil
	cancel()
	for idx, txn := range s.Txns {
		if outcomes[idx].Req != nil {
			continue
		}
		reason := "set deadline reached before submission"
		if why := halted[txn.Client()]; why != "" {
			reason = "previous request has no reply: " + why
		}
		outcomes[idx] = client.Outcome{
			Req: &msg.Request{Epoch: d.epoch, Client: txn.Client(), Type: txn.Type,
				Sender: txn.Sender, Receiver: txn.Receiver, Amount: txn.Amount},
			Skipped: true, GaveUp: reason,
		}
	}
	res.Elapsed = time.Since(start)
	res.Outcomes = outcomes
	if deadlineReached {
		d.printf("  ! set deadline reached; giving up on the remaining transactions\n")
	}

	// Wait for the replicas to stop executing, then stop them so that the
	// inspection commands see a stable state.
	d.awaitQuiescence()
	for _, id := range msg.NodeIDs() {
		_, _ = d.cluster.Control(id, msg.ControlReq{Op: msg.OpQuiesce})
	}

	res.Balances = map[string][]int{}
	for _, id := range msg.NodeIDs() {
		r, err := d.cluster.Control(id, msg.ControlReq{Op: msg.OpPrintDB})
		if err != nil {
			// A replica that has gone away costs us its row; it must not cost
			// us the report for this set or the sets that follow.
			res.Unreachable = append(res.Unreachable, fmt.Sprintf("%s: %v", id, err))
			continue
		}
		res.Balances[id] = r.Balances
		if r.View > res.FinalView && s.IsLive(id) && !s.IsByzantine(id) {
			res.FinalView = r.View
		}
	}
	res.Installed, res.Rounds = d.viewStats()
	for _, o := range res.Outcomes {
		if o.OK {
			res.Executed++
		} else {
			res.NoReply++
			if o.Skipped {
				res.Skipped++
			}
		}
	}
	res.Consistent, res.Conserved, res.Comparable = d.invariants(s, res)
	// Render the whole report here, once, while the replicas still hold the
	// state the set ended with -- this is the point --auto prints at. Every
	// mode prints a selection of these bytes and nothing re-renders, so the
	// prompt's printall is the --auto block for this set and not a second,
	// later look at the deployment.
	d.last = d.render(res)
	return res, nil
}

// awaitQuiescence waits until no replica has executed anything for a short
// while, so that the datastores compared afterwards are the ones the set
// finished with.
//
// A fixed pause was not enough. The clients need only f+1 replies, so a set can
// complete while a straggler is still working through its backlog -- and on a
// busy machine that straggler is still behind when the comparison runs, which
// the report then calls a disagreement. It is not one: the replica had not
// disagreed, it had not finished. So the driver watches the replicas' execution
// counters instead of guessing, and gives up after a bounded wait so a replica
// that is genuinely stuck cannot hang the run.
func (d *Driver) awaitQuiescence() {
	const (
		poll   = 100 * time.Millisecond
		stable = 3 // consecutive polls with no execution anywhere
	)
	deadline := time.Now().Add(quiesceLimit)
	last := map[string]int{}
	quiet := 0
	for time.Now().Before(deadline) {
		time.Sleep(poll)
		moved := false
		for _, id := range msg.NodeIDs() {
			r, err := d.cluster.Control(id, msg.ControlReq{Op: msg.OpPrintDB})
			if err != nil {
				continue
			}
			if prev, seen := last[id]; !seen || prev != r.Stats.Executed {
				moved = true
			}
			last[id] = r.Stats.Executed
		}
		if moved {
			quiet = 0
			continue
		}
		if quiet++; quiet >= stable {
			return
		}
	}
}

// quiesceLimit bounds the wait above. It is generous because the only cost of
// waiting is the report arriving later, while the cost of not waiting is a
// straggler being reported as a disagreement.
const quiesceLimit = 10 * time.Second

// viewStats counts the views that a quorum of replicas actually installed and
// the number of view-change rounds that were started.
func (d *Driver) viewStats() (installed, rounds int) {
	holders := map[int]int{}
	seen := map[int]bool{}
	for _, id := range msg.NodeIDs() {
		r, err := d.cluster.Control(id, msg.ControlReq{Op: msg.OpPrintView})
		if err != nil {
			continue
		}
		for _, nv := range r.NewViews {
			holders[nv.View]++
		}
		for _, line := range r.Lines {
			var v int
			if _, err := fmt.Sscanf(line, "view-change round for view %d", &v); err == nil {
				seen[v] = true
			}
		}
	}
	for _, c := range holders {
		if c >= msg.Quorum {
			installed++
		}
	}
	return installed, len(seen)
}

// segments splits the transaction list into maximal runs of the same kind so
// that a read-only row is issued only after the transfers listed before it.
func segments(txns []testcase.Txn) [][]int {
	var out [][]int
	var cur []int
	var kind msg.ReqType
	for i, t := range txns {
		if len(cur) > 0 && t.Type != kind {
			out = append(out, cur)
			cur = nil
		}
		kind = t.Type
		cur = append(cur, i)
	}
	if len(cur) > 0 {
		out = append(out, cur)
	}
	return out
}

// invariants checks that money is conserved on every live replica and that the
// live replicas that can be compared agree on the final state. It also returns
// the replicas the agreement check was drawn from, so that the report can say
// what was compared against what.
//
// A replica may be compared when it is live, honest, still answering, and not
// a target of an in-dark attack — a replica kept in the dark legitimately falls
// behind, because checkpointing is not implemented. The first such replica is
// the reference and every other one is compared against it. Picking the
// reference by that rule rather than taking the first live replica is what
// makes the check mean something in set 10, where the first live replica, n1,
// is itself an in-dark target: excluding it from the comparison but leaving it
// as the reference compared nothing at all, so the check reported agreement
// whatever the replicas held.
func (d *Driver) invariants(s testcase.Set, res SetResult) (consistent, conserved bool, comparable []string) {
	consistent, conserved = true, true
	for _, id := range s.Live {
		bal, ok := res.Balances[id]
		if !ok {
			// The replica did not answer; SetResult.Unreachable already says so.
			continue
		}
		sum := 0
		for _, b := range bal {
			sum += b
		}
		if sum != 10*msg.NumClients {
			conserved = false
		}
		if s.IsByzantine(id) || darkTarget(s, id) {
			continue
		}
		comparable = append(comparable, id)
		if !equalInts(res.Balances[comparable[0]], bal) {
			consistent = false
		}
	}
	return
}

// agreement renders the agreement verdict together with the replicas it was
// drawn from. A set can leave fewer than two replicas that may legitimately be
// compared — every other one is Byzantine, kept in the dark or gone — and there
// "true" would claim a check that never ran.
func (r SetResult) agreement() string {
	n := len(r.Comparable)
	if n < 2 {
		word := "replicas"
		if n == 1 {
			word = "replica"
		}
		return fmt.Sprintf("n/a (%d comparable %s)", n, word)
	}
	return fmt.Sprintf("%v (%d comparable replicas, reference %s)", r.Consistent, n, r.Comparable[0])
}

// darkTarget reports whether a Byzantine replica in this set was configured to
// keep id in the dark. Such a replica legitimately falls behind, because
// checkpointing is not implemented.
func darkTarget(s testcase.Set, id string) bool {
	return len(s.Byzantine) > 0 && s.Attacks.IsDark(id)
}

func contains(xs []string, x string) bool {
	for _, s := range xs {
		if s == x {
			return true
		}
	}
	return false
}

func equalInts(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// ---------------------------------------------------------------------------
// Reporting
// ---------------------------------------------------------------------------

// Section names one block of a set's report. A set's report is rendered once,
// when the set completes, and what each mode prints is a selection of its
// sections: --auto prints all of them, --auto --summary the result block and
// the datastore table, the prompt the result block, and printall all of them
// again -- from the same bytes, so none of them can drift apart.
type Section uint

const (
	SecSummary Section = 1 << iota
	SecDB
	SecStatus
	SecView
	SecCheckpoints
	SecLogs
)

const (
	// AllSections is the whole report: what --auto prints after every set and
	// what printall repeats.
	AllSections = SecSummary | SecDB | SecStatus | SecView | SecCheckpoints | SecLogs
	// SummarySections is what --auto --summary leaves standing: the per-set
	// result block and the datastore table, and nothing that walks the
	// replicas one by one.
	SummarySections = SecSummary | SecDB
)

// renderedReport is one set's report as it was rendered when the set finished:
// its sections in the order the assignment asks for them, each with the text it
// produced. Keeping the text rather than the material to produce it is what
// makes the report a single object: --auto prints all of it, --auto --summary
// two of its sections, and printall replays every byte of it however long
// afterwards.
type renderedReport []renderedSection

// renderedSection is one block of a rendered report.
type renderedSection struct {
	id   Section
	text string
}

// text concatenates the sections in want, in report order.
func (r renderedReport) text(want Section) string {
	var b strings.Builder
	for _, s := range r {
		if s.id&want != 0 {
			b.WriteString(s.text)
		}
	}
	return b.String()
}

// render renders one set's whole report by walking the replicas once. The order
// of the sections lives here and nowhere else: the result block, PrintDB,
// PrintStatus, PrintView, PrintCheckpoints when checkpointing was asked for,
// then PrintLog for all seven replicas.
//
// Every section is rendered whatever mode the driver is in, including
// --auto --summary and the interactive prompt, because the sections a mode
// does not print are exactly the ones printall has to be able to produce later
// -- and by then the deployment may have moved on.
func (d *Driver) render(res SetResult) renderedReport {
	rep := renderedReport{
		{SecSummary, d.capture(func() { d.Summary(res) })},
		{SecDB, d.capture(d.PrintDB)},
		{SecStatus, d.capture(d.PrintAllStatus)},
		{SecView, d.capture(d.PrintView)},
	}
	// Only when checkpointing was asked for. The prompt command stays
	// available either way, and says so when nothing was configured.
	if d.cfg.CheckpointPeriod > 0 {
		rep = append(rep, renderedSection{SecCheckpoints, d.capture(d.PrintCheckpoints)})
	}
	return append(rep, renderedSection{SecLogs, d.capture(d.PrintAllLogs)})
}

// capture returns what a print function writes instead of letting it out. The
// driver prints from a single goroutine -- Run, the prompt and the rendering
// above all run on it -- so lending the writer to a buffer for the duration of
// the call is enough, and it keeps the print functions the same functions the
// prompt commands call.
func (d *Driver) capture(f func()) string {
	var buf bytes.Buffer
	prev := d.out
	d.out = &buf
	defer func() { d.out = prev }()
	f()
	return buf.String()
}

// Report prints the sections in want of the report of the set that finished
// most recently. It never renders: the bytes were produced when the set ended.
func (d *Driver) Report(want Section) {
	d.printf("%s", d.last.text(want))
}

// autoSections is the report --auto prints: all of it, or, with --summary, the
// result block and the datastore table alone.
func (d *Driver) autoSections() Section {
	if d.cfg.Summary {
		return SummarySections
	}
	return AllSections
}

// PrintAll is the printall prompt command: it replays, for the set that
// finished most recently, the report that was rendered when that set completed
// -- the whole of it, byte for byte what --auto prints for a set.
//
// It does not go back to the replicas. That is the point of it: anything that
// changes the deployment between the set and the command -- a 'bench' run,
// which flushes the cluster, or a message that arrives late -- would otherwise
// leave one half of the report describing the set and the other half describing
// the present, and the two would contradict each other. The individual prompt
// commands (printdb, printstatus, printlog, printview, printcheckpoints) do ask
// the live system, which is what they are for; printall is a replay.
//
// It asks for AllSections rather than autoSections because --summary shortens
// --auto and has nothing to say at a prompt that only --auto's absence
// produces.
func (d *Driver) PrintAll() {
	if d.last == nil {
		d.printf("no set has completed yet\n")
		return
	}
	d.Report(AllSections)
}

// Summary prints the per-set result table.
func (d *Driver) Summary(res SetResult) {
	s := res.Set
	d.printf("\n=== Set %d ===\n", s.Number)
	d.printf("live=%v byzantine=%v attack=%s\n", s.Live, s.Byzantine, s.AttackRaw)
	d.printf("transactions: %d, replied: %d, no reply: %d, elapsed: %s\n",
		len(s.Txns), res.Executed, res.NoReply, ms(res.Elapsed))
	if res.Skipped > 0 {
		d.printf("  %d unanswered transaction(s) were skipped before submission\n", res.Skipped)
	}
	for _, o := range res.Outcomes {
		if o.Req == nil {
			continue
		}
		d.printf("  %s\n", o.String())
	}
	var lat time.Duration
	n := 0
	for _, o := range res.Outcomes {
		if o.OK {
			lat += o.Latency
			n++
		}
	}
	if n > 0 {
		tps := 0.0
		if res.Elapsed > 0 {
			tps = float64(n) / res.Elapsed.Seconds()
		}
		d.printf("throughput: %.1f replies/s over %s, average latency %.1f ms\n",
			tps, ms(res.Elapsed), float64(lat)/float64(n)/float64(time.Millisecond))
	}
	d.printf("highest view installed on an honest live replica: %d; view changes completed: %d; view-change rounds started: %d\n",
		res.FinalView, res.Installed, res.Rounds)
	d.printf("money conserved on every live replica: %v; honest live replicas agree: %s\n",
		res.Conserved, res.agreement())
	for _, u := range res.Unreachable {
		d.printf("  ! replica did not answer the inspection calls: %s\n", u)
	}
}

// PrintDB prints the datastore of every replica.
func (d *Driver) PrintDB() {
	d.printf("\n-- PrintDB --\n")
	clients := msg.ClientIDs()
	d.printf("%-6s %-6s", "node", "view")
	for _, c := range clients {
		d.printf(" %4s", c)
	}
	d.printf("  %6s\n", "total")
	for _, id := range msg.NodeIDs() {
		r, err := d.cluster.Control(id, msg.ControlReq{Op: msg.OpPrintDB})
		if err != nil {
			d.printf("%-6s <unreachable: %v>\n", id, err)
			continue
		}
		sum := 0
		d.printf("%-6s %-6d", id, r.View)
		for _, b := range r.Balances {
			d.printf(" %4d", b)
			sum += b
		}
		d.printf("  %6d\n", sum)
	}
}

// PrintStatus prints the status of one sequence number at every replica.
func (d *Driver) PrintStatus(seq int) {
	d.printf("PrintStatus(%d):", seq)
	for _, id := range msg.NodeIDs() {
		r, err := d.cluster.Control(id, msg.ControlReq{Op: msg.OpPrintStatus, Seq: seq})
		if err != nil {
			d.printf(" %s=?", id)
			continue
		}
		d.printf(" %s=%-2s", id, r.Status)
	}
	d.printf("\n")
}

// AllSeqs returns every sequence number any replica has a log entry for.
func (d *Driver) AllSeqs() []int {
	set := map[int]bool{}
	for _, id := range msg.NodeIDs() {
		r, err := d.cluster.Control(id, msg.ControlReq{Op: msg.OpPrintDB})
		if err != nil {
			continue
		}
		for _, s := range r.Seqs {
			set[s] = true
		}
	}
	out := make([]int, 0, len(set))
	for s := range set {
		out = append(out, s)
	}
	sort.Ints(out)
	return out
}

// PrintAllStatus prints PrintStatus for every sequence number in play.
func (d *Driver) PrintAllStatus() {
	seqs := d.AllSeqs()
	d.printf("\n-- PrintStatus (all sequence numbers) --\n")
	if len(seqs) == 0 {
		d.printf("(no consensus instance was started)\n")
		return
	}
	for _, s := range seqs {
		d.PrintStatus(s)
	}
}

// PrintLog prints one replica's log.
func (d *Driver) PrintLog(id string) {
	r, err := d.cluster.Control(id, msg.ControlReq{Op: msg.OpPrintLog})
	if err != nil {
		d.printf("PrintLog(%s): <unreachable: %v>\n", id, err)
		return
	}
	d.printf("\n-- PrintLog(%s) --\n", id)
	for _, l := range r.Lines {
		d.printf("%s\n", l)
	}
}

// PrintAllLogs prints every replica's log.
func (d *Driver) PrintAllLogs() {
	for _, id := range msg.NodeIDs() {
		d.PrintLog(id)
	}
}

// PrintView prints every new-view message exchanged during the current set,
// together with the view-change messages it carries.
func (d *Driver) PrintView() {
	d.printf("\n-- PrintView --\n")
	type entry struct {
		dump    msg.NewViewDump
		holders []string
	}
	byView := map[int]*entry{}
	var views []int
	var rounds []string
	seenRound := map[string]bool{}
	for _, id := range msg.NodeIDs() {
		r, err := d.cluster.Control(id, msg.ControlReq{Op: msg.OpPrintView})
		if err != nil {
			continue
		}
		for _, nv := range r.NewViews {
			e, ok := byView[nv.View]
			if !ok {
				e = &entry{dump: nv}
				byView[nv.View] = e
				views = append(views, nv.View)
			}
			e.holders = append(e.holders, id)
		}
		for _, line := range r.Lines {
			if !seenRound[line] {
				seenRound[line] = true
				rounds = append(rounds, id+": "+line)
			}
		}
	}
	sort.Ints(views)
	if len(views) == 0 {
		d.printf("no NEW-VIEW message was exchanged during this set\n")
	}
	for _, v := range views {
		e := byView[v]
		nv := e.dump
		d.printf("NEW-VIEW view=%d leader=%s accepted by [%s]\n", nv.View, nv.Leader, strings.Join(e.holders, ", "))
		d.printf("  V (%d view-change messages):\n", len(nv.ViewChanges))
		for _, vc := range nv.ViewChanges {
			// The checkpoint certificate and the digest of min-s are what
			// checkpointing adds to a VIEW-CHANGE. Without it C is empty for
			// every replica in every set, so the columns are left out rather
			// than printed as a row of zeroes the plain protocol never showed.
			chk := ""
			if d.cfg.CheckpointPeriod > 0 {
				chk = fmt.Sprintf("checkpoint-certificate=%d%s ", vc.NumC, digestSuffix(vc.MinSDig))
			}
			d.printf("    VIEW-CHANGE from=%s new-view=%d min-s=%d %sprepared=%d\n",
				vc.From, vc.NewView, vc.MinS, chk, len(vc.Prepared))
			for _, p := range vc.Prepared {
				d.printf("      prepared seq=%d view=%d digest=%s req=%s prepares=%d\n",
					p.Seq, p.View, p.Digest, p.Summary, p.NumPrepares)
			}
			for _, p := range vc.FastVotes {
				d.printf("      fast-vote seq=%d view=%d digest=%s req=%s\n",
					p.Seq, p.View, p.Digest, p.Summary)
			}
		}
		d.printf("  O (%d pre-prepares for the new view):\n", len(nv.O))
		for _, o := range nv.O {
			d.printf("      PRE-PREPARE seq=%d digest=%s req=%s\n", o.Seq, o.Digest, o.Summary)
		}
	}
	if len(rounds) > 0 {
		d.printf("view-change rounds observed:\n")
		for _, r := range rounds {
			d.printf("  %s\n", r)
		}
	}
}

func digestSuffix(d string) string {
	if d == "" {
		return ""
	}
	return " digest=" + d
}

// PrintCheckpoints reports every replica's checkpointing state: the period it
// is running, how far it has executed, the checkpoints it holds and how many
// replicas agreed on each, which of them are stable, and any state it fetched
// from a peer.
func (d *Driver) PrintCheckpoints() {
	d.printf("\n-- PrintCheckpoints --\n")
	any := false
	for _, id := range msg.NodeIDs() {
		r, err := d.cluster.Control(id, msg.ControlReq{Op: msg.OpPrintCheckpoints})
		if err != nil {
			d.printf("%-4s <unreachable: %v>\n", id, err)
			continue
		}
		c := r.Checkpoints
		d.printf("%-4s period=%-4d executed-to=%-4d stable=%d", id, c.Period, c.LastExec, c.StableSeq)
		if c.StableSeq > 0 {
			d.printf(" digest=%s", c.StableDig)
		}
		d.printf("\n")
		for _, p := range c.Points {
			any = true
			own := p.Digest
			if own == "" {
				own = "(not reached)"
			}
			d.printf("      seq=%-4d own=%-13s matching=%d/%d stable=%-5v from=[%s]\n",
				p.Seq, own, p.Matching, p.Total, p.Stable, strings.Join(p.Signers, ", "))
		}
		for _, t := range c.Transfers {
			any = true
			d.printf("      %s\n", t)
		}
	}
	if !any {
		if d.cfg.CheckpointPeriod <= 0 {
			d.printf("checkpointing is off; run with --checkpoint-period <n> to switch it on\n")
			return
		}
		d.printf("no replica reached a checkpoint in this set "+
			"(the period is %d executed requests)\n", d.cfg.CheckpointPeriod)
	}
}

// ---------------------------------------------------------------------------
// Interactive loop
// ---------------------------------------------------------------------------

// Run processes the selected sets, prompting between them unless --auto was
// given.
func (d *Driver) Run(sets []testcase.Set, in io.Reader) error {
	want := map[int]bool{}
	for _, s := range d.cfg.Sets {
		want[s] = true
	}
	rd := bufio.NewReader(in)
	var failed []int
	for _, s := range sets {
		if len(want) > 0 && !want[s.Number] {
			continue
		}
		d.printf("\n#############################################################\n")
		d.printf("Running set %d (%d transactions)\n", s.Number, len(s.Txns))
		// RunSet renders the set's whole report as it finishes; what follows
		// only chooses how much of it to print.
		if _, err := d.RunSet(s); err != nil {
			// Setting a set up can fail, for instance because a replica has
			// died, but that is this set's problem. Say so where the report
			// would have been and carry on with the next one.
			d.printf("\n!! set %d could not be run: %v\n", s.Number, err)
			failed = append(failed, s.Number)
			continue
		}
		if d.cfg.Auto {
			d.Report(d.autoSections())
			continue
		}
		d.Report(SecSummary)
		if quit := d.prompt(rd, s); quit {
			break
		}
	}
	if len(failed) > 0 {
		return fmt.Errorf("could not run set(s) %v; see the messages above", failed)
	}
	return nil
}

func (d *Driver) prompt(rd *bufio.Reader, s testcase.Set) bool {
	d.printf("\nSet %d finished. Type 'help' for the available commands, 'next' to continue.\n", s.Number)
	for {
		d.printf("set %d> ", s.Number)
		line, err := rd.ReadString('\n')
		if err != nil {
			return true
		}
		fields := strings.Fields(strings.TrimSpace(line))
		if len(fields) == 0 {
			continue
		}
		switch strings.ToLower(fields[0]) {
		case "next", "n", "skip":
			return false
		case "quit", "q", "exit":
			return true
		case "printdb", "db":
			d.PrintDB()
		case "printview", "view":
			d.PrintView()
		case "printcheckpoints", "checkpoints", "cp":
			d.PrintCheckpoints()
		case "printall", "all":
			d.PrintAll()
		case "bench", "smallbank":
			cfg := bench.DefaultConfig()
			if len(fields) > 1 {
				n, err := strconv.Atoi(fields[1])
				if err != nil || n <= 0 {
					d.printf("usage: bench [operations]\n")
					continue
				}
				cfg.Ops = n
			}
			res, err := d.RunBench(cfg)
			if err != nil {
				d.printf("bench: %v\n", err)
				continue
			}
			d.PrintBench(res)
			d.printf("\nThe cluster has been flushed for the benchmark; " +
				"'next' starts the following set from a clean state.\n" +
				"printall still replays the report of the set that ran before it; " +
				"printdb and the other print commands show the cluster as it is now.\n")
		case "printstatus", "status":
			if len(fields) < 2 {
				d.PrintAllStatus()
				continue
			}
			n, err := strconv.Atoi(fields[1])
			if err != nil {
				d.printf("usage: printstatus <sequence number>\n")
				continue
			}
			d.PrintStatus(n)
		case "printlog", "log":
			if len(fields) < 2 {
				d.PrintAllLogs()
				continue
			}
			d.PrintLog(fields[1])
		case "help", "h", "?":
			d.printf("  next              run the next set\n")
			d.printf("  skip              same as next\n")
			d.printf("  printdb           balances at every replica\n")
			d.printf("  printstatus [seq] status of one sequence number (or all) at every replica\n")
			d.printf("  printlog [node]   log of one replica (or all)\n")
			d.printf("  printview         every NEW-VIEW message of this set\n")
			d.printf("  printcheckpoints  the checkpoints and state transfers of this set\n")
			d.printf("  printall          the report of the last completed set, exactly as --auto printed it\n")
			d.printf("  bench [ops]       run the SmallBank benchmark (default %d operations)\n",
				bench.DefaultConfig().Ops)
			d.printf("  quit              stop\n")
			d.printf("The five print commands ask the replicas as they are now; " +
				"printall replays what\nwas rendered when the set finished, " +
				"so after a benchmark the two can differ.\n")
		default:
			d.printf("unknown command %q; type 'help'\n", fields[0])
		}
	}
}
