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

	// The set that was run last: what its transactions returned, its number,
	// and the report rendered when it completed. The report is kept so that
	// the prompt's printall can replay it; it is nil until a set completes.
	outcomes []client.Outcome
	lastSet  int
	report   []reportSection
	// Keep progress when a control operation fails after earlier steps completed.
	runningSet bool
	nextStep   int
	setElapsed time.Duration
	lfTarget   string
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
func (r *Runner) RunSet(s testcase.Set) error {
	if r.runningSet && r.lastSet != s.Number {
		return fmt.Errorf("set %d is unfinished; resume it or explicitly skip it", r.lastSet)
	}
	if !r.runningSet {
		if err := r.beginSet(s); err != nil {
			return err
		}
	}
	start := hrtime.Now()
	var inflight []<-chan client.Outcome
	drain := func() {
		for _, ch := range inflight {
			r.outcomes = append(r.outcomes, <-ch)
		}
		inflight = nil
	}
	for i := r.nextStep; i < len(s.Steps); i++ {
		step := s.Steps[i]
		if step.FailLead {
			drain() // let everything issued so far finish first
			if err := r.failLeader(); err != nil {
				r.setElapsed += hrtime.Since(start)
				return fmt.Errorf("set %d: %w", s.Number, err)
			}
		} else {
			inflight = append(inflight, r.clients.Submit(step.Txn))
		}
		r.nextStep = i + 1
	}
	drain()
	r.setElapsed += hrtime.Since(start)
	r.waitConverge(r.opts.ConvergeTimeout)
	r.reportSet(r.setElapsed)
	r.runningSet = false
	return nil
}

func (r *Runner) beginSet(s testcase.Set) error {
	wanted := make(map[string]bool, len(s.LiveNodes))
	for _, id := range s.LiveNodes {
		wanted[id] = true
	}
	for _, id := range r.cluster.Nodes() {
		if err := r.cluster.BeginSet(id, s.Number); err != nil {
			return fmt.Errorf("set %d: begin set on %s: %w", s.Number, id, err)
		}
	}
	// Disconnect first, then reconnect, so a quorum is never briefly oversized.
	for _, id := range r.cluster.Nodes() {
		if !wanted[id] {
			if err := r.setLive(id, false); err != nil {
				return fmt.Errorf("set %d: %w", s.Number, err)
			}
		}
	}
	for _, id := range r.cluster.Nodes() {
		if wanted[id] {
			if err := r.setLive(id, true); err != nil {
				return fmt.Errorf("set %d: %w", s.Number, err)
			}
		}
	}
	r.lastSet = s.Number
	r.outcomes = nil
	r.runningSet = true
	r.nextStep = 0
	r.setElapsed = 0
	r.lfTarget = ""
	r.clients.BeginSet(s.Number)
	r.printf("\n================ SET %d ================\n", s.Number)
	r.printf("live nodes: %s\n", strings.Join(s.LiveNodes, ", "))
	time.Sleep(r.opts.SettleAfterLive)

	return nil
}

// A failed control reply leaves the operation's outcome unknown. Stop the
// workload and query actual node status instead of recording the requested state.
func (r *Runner) setLive(id string, live bool) error {
	if err := r.cluster.SetLive(id, live); err != nil {
		action := "disconnect"
		if live {
			action = "reconnect"
		}
		return fmt.Errorf("%s %s: %w", action, id, err)
	}
	return nil
}

func (r *Runner) failLeader() error {
	leader := r.lfTarget
	retrying := leader != ""
	if leader == "" {
		var err error
		leader, err = r.findLeader()
		if err != nil {
			return fmt.Errorf("LF: %w", err)
		}
		r.lfTarget = leader
	}
	if leader == "" {
		r.printf("LF: no leader is currently known; nothing to fail\n")
		return nil
	}
	if err := r.setLive(leader, false); err != nil {
		return fmt.Errorf("LF: %w", err)
	}
	if retrying {
		r.printf("LF: confirmed disconnection of target %s\n", leader)
	} else {
		r.printf("LF: failed the current leader %s\n", leader)
	}
	r.lfTarget = ""
	return nil
}

// findLeader asks every connected replica whether it is the leader, and falls
// back to the node the clients believe in.
func (r *Runner) findLeader() (string, error) {
	best := ""
	var bb msg.Ballot
	for _, id := range r.cluster.Nodes() {
		st, err := r.cluster.Status(id)
		if err != nil {
			return "", fmt.Errorf("status %s: %w", id, err)
		}
		if !st.Live || !st.IsLeader {
			continue
		}
		if best == "" || st.Ballot.Cmp(bb) > 0 {
			best, bb = id, st.Ballot
		}
	}
	if best != "" {
		return best, nil
	}
	if cl := r.clients.Leader(); cl != "" {
		st, err := r.cluster.Status(cl)
		if err != nil {
			return "", fmt.Errorf("status %s: %w", cl, err)
		}
		if st.Live {
			return cl, nil
		}
	}
	return "", nil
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
		st, err := r.cluster.Status(id)
		if err != nil {
			return "", false
		}
		if !st.Live {
			continue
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

// ------------------------------------------------------------- the set report
//
// A set's report is rendered once, when the set completes: the whole report,
// every section, in every mode. What a mode prints is a selection from what
// was rendered - --auto prints all of it, --auto --summary the transactions
// and the datastore, and at the prompt the print functions are commands of
// their own, so the report itself prints only the transactions and what §4.12
// appends.
//
// printall then replays the stored sections verbatim, which is what makes it
// *identical* to the --auto block of that set rather than merely equivalent to
// it: nothing is formatted twice, and nothing is measured again, so anything
// that changes the deployment afterwards - a bench, a late reply - cannot make
// the two halves of the block contradict each other.

// sectionID identifies one section of a set report.
type sectionID uint

const (
	secTransactions sectionID = iota
	secDB
	secCheckpoints
	secView
	secStatus
	secLog
	secLate
)

// reportSection is one rendered section: what it is, and the text it rendered
// to, ready to be written out as it stands.
type reportSection struct {
	id   sectionID
	text string
}

// sectionSet is a set of section ids: which sections of a rendered report get
// printed.
type sectionSet uint

func (s sectionSet) has(id sectionID) bool { return s&(1<<id) != 0 }

const (
	// At the prompt: the per-transaction results, and the late outcomes §4.12
	// appends. The print functions are commands there, so the report does not
	// dump them - but it has still rendered them, for printall.
	sectionsPrompt sectionSet = 1<<secTransactions | 1<<secLate
	// --auto --summary: those plus the datastore, and nothing else.
	sectionsSummary = sectionsPrompt | 1<<secDB
	// --auto, and printall: the whole report, whatever sections it holds. Not
	// a list, so that a section added later cannot be left out of the replay.
	sectionsAll = ^sectionSet(0)
)

// printedSections is the part of a set's report this mode prints.
func (r *Runner) printedSections() sectionSet {
	switch {
	case !r.opts.Auto:
		return sectionsPrompt
	case r.opts.Summary:
		return sectionsSummary
	default:
		return sectionsAll
	}
}

// reportSet renders the report of the set that has just run and prints the
// part of it this mode shows. Rendering happens here, where --auto has always
// printed the report, so the plain --auto output is unchanged and every
// section describes the same moment: the one the set completed at.
func (r *Runner) reportSet(elapsed time.Duration) {
	r.report = r.renderReport(elapsed)
	r.printSections(r.report, r.printedSections())
}

// renderReport formats the whole report of the set that ran last - every
// section, in the order --auto prints them - without printing any of it. It is
// the only place a set report is formatted, and the only place the replicas
// are read for one.
func (r *Runner) renderReport(elapsed time.Duration) []reportSection {
	// Collected once, here: they are this set's late outcomes, and the report
	// is rendered from them. One that arrives while the rest of the report is
	// being rendered is not lost - it belongs to the next set's report, or to
	// the final one (§4.12).
	late := r.clients.TakeLate()

	var out []reportSection
	add := func(id sectionID, print func()) {
		if text := r.render(print); text != "" {
			out = append(out, reportSection{id: id, text: text})
		}
	}
	add(secTransactions, func() { r.printTransactions(elapsed) })
	add(secDB, func() { r.PrintDB(false) })
	if r.opts.CheckpointPeriod > 0 {
		// Checkpointing is a bonus feature: with it off there is nothing to
		// say, and the default report must stay what it always was (§6.6).
		add(secCheckpoints, r.PrintCheckpoints)
	}
	add(secView, r.PrintView)
	add(secStatus, r.PrintStatusAll)
	for _, id := range r.cluster.Nodes() {
		add(secLog, func() { r.PrintLog(id) })
	}
	// Last, and only if there are any: the late outcomes are an addition to
	// this report, so they are appended after every section the set has always
	// printed rather than displacing one of them.
	add(secLate, func() { r.printLate(late) })
	return out
}

// render runs one print function with the driver's output captured, and hands
// back what it printed. The very same functions the prompt's commands call do
// the formatting, so a rendered section is byte for byte what printing it
// directly would have produced. Reports are rendered from the goroutine that
// runs the sets, which is the only one that ever prints, so the swap is safe.
func (r *Runner) render(print func()) string {
	var b strings.Builder
	prev := r.out
	r.out = &b
	defer func() { r.out = prev }()
	print()
	return b.String()
}

// printSections writes out the sections sel selects, verbatim. They were
// rendered when the set completed; nothing here formats anything, and nothing
// here asks the replicas anything.
func (r *Runner) printSections(secs []reportSection, sel sectionSet) {
	for _, sec := range secs {
		if sel.has(sec.id) {
			_, _ = io.WriteString(r.out, sec.text)
		}
	}
}

// printTransactions prints what the set's transactions returned: one line per
// transaction, the totals, and a warning if the connected replicas disagree.
func (r *Runner) printTransactions(elapsed time.Duration) {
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
			float64(done)/elapsed.Seconds(), elapsed.Seconds())
	} else if len(r.outcomes) > 0 {
		r.printf("  0/%d replied (wall %.2fs)\n", len(r.outcomes), elapsed.Seconds())
	}
	if _, agree := r.snapshotLive(); !agree {
		r.printf("  WARNING: connected replicas do not agree on the datastore\n")
	}
}

// PrintAll replays the report of the set that completed last, exactly as
// --auto printed it: the sections rendered when that set completed, verbatim.
// It is the printall command. The other print commands query the live system,
// so once something has changed the deployment - a bench, or a late reply -
// the two can legitimately differ, and it is this one that keeps saying what
// the set did.
func (r *Runner) PrintAll() {
	if r.report == nil {
		r.printf("no set has completed yet\n")
		return
	}
	r.printSections(r.report, sectionsAll)
}

// reportLate takes the late outcomes that have arrived since they were last
// taken and prints them. A set takes its own when its report is rendered; this
// is what the final report uses for the ones that arrived after that.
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
		st, err := r.cluster.Status(id)
		if err != nil {
			r.printf("  %s: error: %v\n", id, err)
			continue
		}
		mark := " "
		if !st.Live {
			mark = "*"
		}
		r.printf("  %s%s %s\n", id, mark, msg.FormatDBKeys(st.Balances, keys))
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
	st, statusErr := r.cluster.Status(id)
	if statusErr != nil {
		r.printf("\n-- PrintLog %s -- (status unavailable: %v)\n", id, statusErr)
	} else {
		r.printf("\n-- PrintLog %s -- (live=%v leader=%v view=%s lastExec=%d pending=%d)\n",
			id, st.Live, st.IsLeader, st.Ballot, st.LastExec, st.Pending)
	}
	if statusErr == nil && st.Checkpoint > 0 {
		r.printf("  checkpointed through %d (every entry at or below it is discarded)\n",
			st.Checkpoint)
	}
	if len(lines) == 0 {
		if statusErr == nil && st.Checkpoint > 0 {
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
	unavailable := false
	for _, id := range r.cluster.Nodes() {
		s, err := r.cluster.SeqStatus(id, seq)
		if err != nil {
			s = "?"
			unavailable = true
		}
		parts = append(parts, fmt.Sprintf("%s:%s", id, s))
	}
	r.printf("  %s\n", strings.Join(parts, "  "))
	if unavailable {
		r.printf("  (? = unavailable: control call failed)\n")
	}
}

// PrintStatusAll prints a status table covering every sequence number any
// replica has heard of.
func (r *Runner) PrintStatusAll() {
	high := 0
	var unavailable []string
	for _, id := range r.cluster.Nodes() {
		st, err := r.cluster.Status(id)
		if err != nil {
			unavailable = append(unavailable, id)
		}
		if err == nil && st.MaxSeq > high {
			high = st.MaxSeq
		}
	}
	r.printf("\n-- PrintStatus (all sequence numbers) --\n")
	if len(unavailable) > 0 {
		r.printf("  status unavailable for %s: control call failed\n", strings.Join(unavailable, ", "))
	}
	if high == 0 {
		if len(unavailable) > 0 {
			r.printf("  (no sequence numbers available from the responding nodes)\n")
		} else {
			r.printf("  (no instances yet)\n")
		}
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
