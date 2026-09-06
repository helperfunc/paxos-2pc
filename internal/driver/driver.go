package driver

import (
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"paxosbank/internal/client"
	"paxosbank/internal/hrtime"
	"paxosbank/internal/msg"
	"paxosbank/internal/testcase"
	"paxosbank/internal/transport"
)

// Options configures a Runner.
type Options struct {
	Cluster Cluster
	Clients []string
	Sets    []testcase.Set
	Only    map[int]bool // if non-empty, only these set numbers are run
	Auto    bool
	Verbose bool
	Out     io.Writer

	// Summary shortens the --auto report of each set to its transactions and
	// the datastore. It does nothing without Auto: at the prompt the print
	// functions are commands, so there is no dump to shorten.
	Summary bool

	// CheckpointPeriod is what the replicas were started with. The driver only
	// needs to know whether it is positive: checkpointing is a bonus feature,
	// so --auto dumps PrintCheckpoints only when it has been switched on. The
	// printcheckpoints command is available either way.
	CheckpointPeriod int

	ClientTimeout   time.Duration
	MaxSends        int
	SettleAfterLive time.Duration
	ConvergeTimeout time.Duration
}

type inboxSetter interface{ setInbox(transport.Inbox) }

// Runner executes test sets against a Cluster.
type Runner struct {
	opts    Options
	cluster Cluster
	clients *client.Set
	out     io.Writer

	live map[string]bool

	// The set that was run last, kept so that its report can be printed again
	// by the prompt's printall.
	outcomes []client.Outcome     // what its transactions returned
	elapsed  time.Duration        // how long they took
	late     []client.LateOutcome // the late outcomes it reported
	lastSet  int
	reported bool // false until the first set has been reported
}

// NewRunner wires the client set to the cluster.
func NewRunner(opts Options) *Runner {
	if opts.Out == nil {
		opts.Out = io.Discard
	}
	if opts.ClientTimeout == 0 {
		opts.ClientTimeout = time.Second
	}
	if opts.MaxSends == 0 {
		opts.MaxSends = 5
	}
	if opts.SettleAfterLive == 0 {
		opts.SettleAfterLive = 300 * time.Millisecond
	}
	if opts.ConvergeTimeout == 0 {
		opts.ConvergeTimeout = 20 * time.Second
	}
	r := &Runner{
		opts:    opts,
		cluster: opts.Cluster,
		out:     opts.Out,
		live:    make(map[string]bool),
	}
	for _, id := range opts.Cluster.Nodes() {
		r.live[id] = true
	}
	r.clients = client.New(client.Config{
		Clients:  opts.Clients,
		Nodes:    opts.Cluster.Nodes(),
		Timeout:  opts.ClientTimeout,
		MaxSends: opts.MaxSends,
		Send:     opts.Cluster.Send,
	})
	if s, ok := opts.Cluster.(inboxSetter); ok {
		s.setInbox(r.clients)
	}
	return r
}

// Close stops the client threads. The cluster is the caller's to close.
func (r *Runner) Close() { r.clients.Close() }

// Clients exposes the client set (used by the REPL for the believed leader).
func (r *Runner) Clients() *client.Set { return r.clients }

func (r *Runner) printf(format string, a ...any) { fmt.Fprintf(r.out, format, a...) }

// Sets returns the parsed test sets.
func (r *Runner) Sets() []testcase.Set { return r.opts.Sets }

// Outcomes returns the outcomes of the most recently executed set.
func (r *Runner) Outcomes() []client.Outcome { return r.outcomes }

// ---------------------------------------------------------------- set running

// RunSet executes one test set: it applies the set's live-node list, feeds the
// transactions to the clients (failing the leader where the file says LF), and
// waits for the replicas to settle.
func (r *Runner) RunSet(s testcase.Set) {
	r.lastSet = s.Number
	r.outcomes = nil
	r.printf("\n================ SET %d ================\n", s.Number)
	r.printf("live nodes: %s\n", strings.Join(s.LiveNodes, ", "))

	wanted := make(map[string]bool, len(s.LiveNodes))
	for _, id := range s.LiveNodes {
		wanted[id] = true
	}
	for _, id := range r.cluster.Nodes() {
		_ = r.cluster.BeginSet(id, s.Number)
	}
	r.clients.BeginSet(s.Number)
	// Disconnect first, then reconnect, so a quorum is never briefly oversized.
	for _, id := range r.cluster.Nodes() {
		if !wanted[id] {
			_ = r.cluster.SetLive(id, false)
			r.live[id] = false
		}
	}
	for _, id := range r.cluster.Nodes() {
		if wanted[id] {
			_ = r.cluster.SetLive(id, true)
			r.live[id] = true
		}
	}
	time.Sleep(r.opts.SettleAfterLive)

	start := hrtime.Now()
	var inflight []<-chan client.Outcome
	drain := func() {
		for _, ch := range inflight {
			r.outcomes = append(r.outcomes, <-ch)
		}
		inflight = nil
	}
	for _, step := range s.Steps {
		if step.FailLead {
			drain() // let everything issued so far finish first
			r.failLeader()
			continue
		}
		inflight = append(inflight, r.clients.Submit(step.Txn))
	}
	drain()
	elapsed := hrtime.Since(start)

	r.waitConverge(r.opts.ConvergeTimeout)
	r.reportSet(s, elapsed)
}

func (r *Runner) failLeader() {
	leader := r.findLeader()
	if leader == "" {
		r.printf("LF: no leader is currently known; nothing to fail\n")
		return
	}
	_ = r.cluster.SetLive(leader, false)
	r.live[leader] = false
	r.printf("LF: failed the current leader %s\n", leader)
}

// findLeader asks every connected replica whether it is the leader, and falls
// back to the node the clients believe in.
func (r *Runner) findLeader() string {
	best := ""
	var bb msg.Ballot
	for _, id := range r.cluster.Nodes() {
		if !r.live[id] {
			continue
		}
		st, err := r.cluster.Status(id)
		if err != nil || !st.IsLeader {
			continue
		}
		if best == "" || st.Ballot.Cmp(bb) > 0 {
			best, bb = id, st.Ballot
		}
	}
	if best != "" {
		return best
	}
	if cl := r.clients.Leader(); cl != "" && r.live[cl] {
		return cl
	}
	return ""
}

type snapshot struct {
	lastExec int
	db       string
}

// waitConverge waits until every connected replica reports the same execution
// point and the same datastore, and that has held still for a few polls.
func (r *Runner) waitConverge(limit time.Duration) {
	deadline := time.Now().Add(limit)
	stable := 0
	var prev string
	for time.Now().Before(deadline) {
		cur, ok := r.snapshotLive()
		if ok && cur == prev {
			stable++
			if stable >= 3 {
				return
			}
		} else {
			stable = 0
		}
		prev = cur
		time.Sleep(150 * time.Millisecond)
	}
	r.printf("note: replicas did not fully converge within %s\n", limit)
}

// snapshotLive returns a fingerprint of the connected replicas plus whether
// they currently agree.
func (r *Runner) snapshotLive() (string, bool) {
	var parts []string
	agree := true
	first := ""
	seen := false
	for _, id := range r.cluster.Nodes() {
		if !r.live[id] {
			continue
		}
		st, err := r.cluster.Status(id)
		if err != nil {
			return "", false
		}
		s := snapshot{lastExec: st.LastExec, db: msg.FormatDB(st.Balances)}
		f := fmt.Sprintf("%d|%s", s.lastExec, s.db)
		if !seen {
			first, seen = f, true
		} else if f != first {
			agree = false
		}
		parts = append(parts, id+":"+f)
	}
	return strings.Join(parts, ";"), agree
}

// sections selects which of the print functions a set report dumps. --auto has
// always dumped every one of them; --summary keeps the datastore alone, and at
// the prompt none of them belong in the report, because they are commands.
type sections uint

const (
	secDB sections = 1 << iota
	secCheckpoints
	secView
	secStatus
	secLog

	sectionsNone    sections = 0
	sectionsSummary          = secDB
	sectionsFull             = secDB | secCheckpoints | secView | secStatus | secLog
)

// autoSections is what the report of a set that has just run dumps.
func (r *Runner) autoSections() sections {
	switch {
	case !r.opts.Auto:
		return sectionsNone
	case r.opts.Summary:
		return sectionsSummary
	default:
		return sectionsFull
	}
}

// reportSet reports the set that has just run, and keeps what printReport
// needs to print the same report again for printall.
func (r *Runner) reportSet(s testcase.Set, elapsed time.Duration) {
	r.elapsed = elapsed
	// Taken once, here, rather than where they are printed: they are this
	// set's, and printall has to be able to print the same section again.
	r.late = r.clients.TakeLate()
	r.reported = true
	r.printReport(r.autoSections())
	_ = s
}

// printReport prints the report of the set that ran last: its transaction
// results, then the sections sec selects, then the late outcomes. It is the
// only place a set report is formatted - --auto asks for every section,
// --auto --summary for the datastore alone, and the prompt's printall prints
// the whole of it again - so the three cannot drift apart.
func (r *Runner) printReport(sec sections) {
	r.printf("\n-- transactions --\n")
	var lat time.Duration
	done := 0
	for _, o := range r.outcomes {
		r.printf("  %-12s ts=%-3d %-9s %6.0f ms (sends=%d)\n",
			o.Txn, o.TS, o.Result, float64(o.Latency.Microseconds())/1000, o.Sends)
		if o.Result != client.NoReply {
			lat += o.Latency
			done++
		}
	}
	if done > 0 {
		r.printf("  %d/%d replied, avg latency %.0f ms, throughput %.1f txn/s (wall %.2fs)\n",
			done, len(r.outcomes), float64(lat.Microseconds())/1000/float64(done),
			float64(done)/r.elapsed.Seconds(), r.elapsed.Seconds())
	} else if len(r.outcomes) > 0 {
		r.printf("  0/%d replied (wall %.2fs)\n", len(r.outcomes), r.elapsed.Seconds())
	}
	if _, agree := r.snapshotLive(); !agree {
		r.printf("  WARNING: connected replicas do not agree on the datastore\n")
	}
	if sec&secDB != 0 {
		r.PrintDB(false)
	}
	if sec&secCheckpoints != 0 && r.opts.CheckpointPeriod > 0 {
		r.PrintCheckpoints()
	}
	if sec&secView != 0 {
		r.PrintView()
	}
	if sec&secStatus != 0 {
		r.PrintStatusAll()
	}
	if sec&secLog != 0 {
		for _, id := range r.cluster.Nodes() {
			r.PrintLog(id)
		}
	}
	// Last, and only if there are any: the late outcomes are an addition to
	// this report, so they are appended after every section the set has always
	// printed rather than displacing one of them.
	r.printLate(r.late)
}

// PrintAll prints the whole report of the most recently completed set again:
// the same sections --auto dumps, in the same order, from the same function.
// It is the printall command.
func (r *Runner) PrintAll() {
	if !r.reported {
		r.printf("no set has completed yet\n")
		return
	}
	r.printReport(sectionsFull)
}

// reportLate takes the late outcomes that have arrived since they were last
// taken and prints them. A set takes its own in reportSet; this is what the
// final report uses for the ones that arrived after the last set.
func (r *Runner) reportLate() { r.printLate(r.clients.TakeLate()) }

// printLate lists the replies that arrived during this set for requests
// whose client had already given up - including requests issued in an earlier
// set, which is the normal case: an abandoned request completes once a quorum
// comes back (sets 5 -> 6 of testcases.csv), or is reported superseded once a
// newer request from the same client has committed ahead of it.
func (r *Runner) printLate(late []client.LateOutcome) {
	if len(late) == 0 {
		return
	}
	r.printf("\n-- late outcomes (replies for requests their client had given up on) --\n")
	for _, l := range late {
		r.printf("  %s %-12s ts=%-3d %-10s (issued in set %d, %.0f ms after giving up)\n",
			l.Client, l.Txn, l.TS, l.Result, l.Set,
			float64(l.After.Microseconds())/1000)
	}
}

// FinalReport closes the run: it reports any late outcome that arrived after
// the last set was reported, and then every request whose fate is still
// unknown. Together with the per-set late outcomes this accounts for every
// request the clients ever issued.
func (r *Runner) FinalReport() {
	r.printf("\n================ FINAL REPORT ================\n")
	r.reportLate()
	unresolved := r.clients.Unresolved()
	if len(unresolved) == 0 {
		r.printf("every request issued in this run ended in a reported state\n")
		return
	}
	r.printf("requests whose outcome is still unknown (%d):\n", len(unresolved))
	for _, a := range unresolved {
		r.printf("  %s\n", a)
	}
}

// ------------------------------------------------------------ print functions

// PrintDB prints the datastore of every replica. It shows the ten clients
// A..J unless all is set, in which case it shows every key, including the
// SmallBank accounts the benchmark writes (spec bonus 2).
func (r *Runner) PrintDB(all bool) {
	keys := r.opts.Clients
	if all {
		keys = nil
	}
	r.printf("\n-- PrintDB --\n")
	for _, id := range r.cluster.Nodes() {
		db, err := r.cluster.DB(id)
		if err != nil {
			r.printf("  %s: error: %v\n", id, err)
			continue
		}
		mark := " "
		if !r.live[id] {
			mark = "*"
		}
		r.printf("  %s%s %s\n", id, mark, msg.FormatDBKeys(db, keys))
	}
	r.printf("  (* = disconnected)\n")
}

// PrintLog prints one replica's Paxos log.
func (r *Runner) PrintLog(id string) {
	lines, err := r.cluster.Log(id)
	if err != nil {
		r.printf("\n-- PrintLog %s -- error: %v\n", id, err)
		return
	}
	st, _ := r.cluster.Status(id)
	r.printf("\n-- PrintLog %s -- (live=%v leader=%v view=%s lastExec=%d pending=%d)\n",
		id, st.Live, st.IsLeader, st.Ballot, st.LastExec, st.Pending)
	if st.Checkpoint > 0 {
		r.printf("  checkpointed through %d (every entry at or below it is discarded)\n",
			st.Checkpoint)
	}
	if len(lines) == 0 {
		if st.Checkpoint > 0 {
			r.printf("  (nothing above the checkpoint)\n")
			return
		}
		r.printf("  (empty)\n")
		return
	}
	for _, l := range lines {
		r.printf("  %s\n", l)
	}
}

// PrintStatus prints the A/C/E/X status of one sequence number at every
// replica.
func (r *Runner) PrintStatus(seq int) {
	r.printf("\n-- PrintStatus seq=%d --\n", seq)
	var parts []string
	for _, id := range r.cluster.Nodes() {
		s, err := r.cluster.SeqStatus(id, seq)
		if err != nil {
			s = "?"
		}
		parts = append(parts, fmt.Sprintf("%s:%s", id, s))
	}
	r.printf("  %s\n", strings.Join(parts, "  "))
}

// PrintStatusAll prints a status table covering every sequence number any
// replica has heard of.
func (r *Runner) PrintStatusAll() {
	high := 0
	for _, id := range r.cluster.Nodes() {
		st, err := r.cluster.Status(id)
		if err == nil && st.MaxSeq > high {
			high = st.MaxSeq
		}
	}
	r.printf("\n-- PrintStatus (all sequence numbers) --\n")
	if high == 0 {
		r.printf("  (no instances yet)\n")
		return
	}
	r.printf("  seq  %s\n", strings.Join(r.cluster.Nodes(), "  "))
	for s := 1; s <= high; s++ {
		var parts []string
		for _, id := range r.cluster.Nodes() {
			v, err := r.cluster.SeqStatus(id, s)
			if err != nil {
				v = "?"
			}
			parts = append(parts, fmt.Sprintf("%-2s", v))
		}
		r.printf("  %-4d %s\n", s, strings.Join(parts, "  "))
	}
}

// PrintCheckpoints lists the checkpoints every replica holds. Only the last
// one of each is protocol state - the spec has a node discard every earlier
// checkpoint once a new one is installed - but the whole history is kept so
// that a run can be followed.
func (r *Runner) PrintCheckpoints() {
	r.printf("\n-- PrintCheckpoints --\n")
	for _, id := range r.cluster.Nodes() {
		cps, err := r.cluster.Checkpoints(id)
		if err != nil {
			r.printf("  %s: error: %v\n", id, err)
			continue
		}
		if len(cps) == 0 {
			r.printf("  %s: no checkpoint yet\n", id)
			continue
		}
		r.printf("  %s: in force %s\n", id, cps[len(cps)-1])
		for i := len(cps) - 2; i >= 0; i-- {
			r.printf("      discarded %s\n", cps[i])
		}
	}
}

// PrintView prints every new-view message exchanged, grouped by test set. The
// records are collected from all replicas and merged by ballot, so a new-view
// is shown even if the leader that sent it is now disconnected.
func (r *Runner) PrintView() {
	merged := make(map[msg.Ballot]msg.ViewRecord)
	for _, id := range r.cluster.Nodes() {
		vs, err := r.cluster.Views(id)
		if err != nil {
			continue
		}
		for _, v := range vs {
			if cur, ok := merged[v.Ballot]; !ok || len(v.Entries) > len(cur.Entries) {
				merged[v.Ballot] = v
			}
		}
	}
	all := make([]msg.ViewRecord, 0, len(merged))
	for _, v := range merged {
		all = append(all, v)
	}
	sort.Slice(all, func(i, j int) bool { return all[i].Ballot.Cmp(all[j].Ballot) < 0 })

	r.printf("\n-- PrintView --\n")
	cur := make([]msg.ViewRecord, 0, len(all))
	for _, v := range all {
		if v.Set == r.lastSet {
			cur = append(cur, v)
		}
	}
	r.printf("  new-view messages in set %d: %d\n", r.lastSet, len(cur))
	for _, v := range cur {
		r.printView(v)
	}
	if len(all) > len(cur) {
		r.printf("  --- earlier sets (%d more new-view messages) ---\n", len(all)-len(cur))
		for _, v := range all {
			if v.Set != r.lastSet {
				r.printView(v)
			}
		}
	}
	r.printf("  total new-view messages since startup: %d\n", len(all))
}

func (r *Runner) printView(v msg.ViewRecord) {
	above := ""
	if v.ChkSeq > 0 {
		above = fmt.Sprintf(", above checkpoint %d", v.ChkSeq)
	}
	r.printf("  <NEW-VIEW, %s, AcceptLog> (set %d, %d entries%s)\n",
		v.Ballot, v.Set, len(v.Entries), above)
	for _, e := range v.Entries {
		r.printf("      %s\n", e)
	}
}

// PrintState prints a compact per-replica status table.
func (r *Runner) PrintState() {
	r.printf("\n-- node state --\n")
	for _, id := range r.cluster.Nodes() {
		st, err := r.cluster.Status(id)
		if err != nil {
			r.printf("  %s: error: %v\n", id, err)
			continue
		}
		role := "backup"
		if st.IsLeader {
			role = "LEADER"
		}
		r.printf("  %s live=%-5v %-6s view=%-8s promised=%-8s lastExec=%-3d maxSeq=%-3d pending=%d\n",
			id, st.Live, role, st.Ballot, st.Promised, st.LastExec, st.MaxSeq, st.Pending)
	}
	hints := r.clients.Hints()
	names := make([]string, 0, len(hints))
	for c := range hints {
		names = append(names, c)
	}
	sort.Strings(names)
	parts := make([]string, 0, len(names))
	for _, c := range names {
		parts = append(parts, c+"="+hints[c])
	}
	r.printf("  believed leader per client: %s\n", strings.Join(parts, " "))
}
