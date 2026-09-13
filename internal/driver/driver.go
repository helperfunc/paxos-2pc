// Package driver runs test sets against the deployment and implements the
// interactive functions the project requires: PrintBalance, PrintDB,
// PrintView, Performance, PrintReshard and the benchmark.
package driver

import (
	"fmt"
	"io"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"time"

	"shardbank/internal/bench"
	"shardbank/internal/client"
	"shardbank/internal/msg"
	"shardbank/internal/reshard"
	"shardbank/internal/testcase"
)

// Options configure a driver.
type Options struct {
	Client  *client.Client
	Out     io.Writer
	Window  int  // maximum number of transactions in flight
	Serial  bool // closed-loop client: one transaction at a time
	Verbose bool

	// Summary shortens the report --auto prints after each set to the
	// results, PrintDB and the invariant line.  It has no effect on any other
	// way of running a set.
	Summary bool

	// Consistency is the level given to a command whose CSV row names none.
	// Empty means msg.Unspecified -- the specification's own behaviour, which
	// is what every supplied test file gets.
	Consistency string
}

// Driver executes test sets and the interactive commands.
type Driver struct {
	cl    *client.Client
	out   io.Writer
	win   int
	vb    bool
	lvl   string // default consistency level for rows that name none
	cfg   msg.Config
	epoch int64   // incremented by every flush and handed to all endpoints
	auto  section // the sections --auto asks for: secAuto, or secSummary

	// last is whatever ran last, a benchmark included, and is what
	// Performance reports; lastSet is the last completed test set, which the
	// prompt's printall reprints.
	last    *SetResult
	lastSet *SetResult
}

// SetResult records what happened while a test set ran.
type SetResult struct {
	Set     testcase.Set
	Results []client.Result
	Events  []string // one report line per F/R command, in CSV order
	Wall    time.Duration
	Stats   client.Stats

	// Live is the set of nodes the set ran with. Note records unresolved locks
	// or active replicas still catching up when the settling deadline expired.
	// Both are retained so the report can be reprinted exactly.
	Live map[string]bool
	Note string

	// Final holds, per transaction id, the outcome the leader ended up
	// recording for an eventual-consistency write the client only saw
	// "accepted" for.
	Final map[string]string

	// Report is the whole report of this set, rendered section by section at
	// the moment the set completed and never rendered again.  What each mode
	// prints is a selection from it, and printall replays it verbatim.
	Report Report
}

// New creates a driver.
func New(o Options) *Driver {
	w := o.Window
	if o.Serial || w <= 0 {
		w = 1
	}
	if o.Serial {
		w = 1
	}
	auto := secAuto
	if o.Summary {
		auto = secSummary
	}
	return &Driver{cl: o.Client, out: o.Out, win: w, vb: o.Verbose,
		lvl: msg.NormLevel(o.Consistency), cfg: o.Client.Config(),
		auto: auto}
}

// levelOf reports the consistency level a command runs at: the one the CSV row
// named, or the driver's default.
func (d *Driver) levelOf(c testcase.Cmd) string {
	if c.Level != "" {
		return c.Level
	}
	return d.lvl
}

func (d *Driver) printf(f string, a ...any) { fmt.Fprintf(d.out, f, a...) }

func (d *Driver) nodes() []string { return d.cl.AllNodes() }

// WaitReady blocks until every node answers an administrative ping.
func (d *Driver) WaitReady(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		reps := d.cl.AdminAll(d.nodes(), func(string) *msg.Message {
			return &msg.Message{Kind: msg.AdminStatus}
		})
		for id, r := range reps {
			if r.Status == "storage_error" {
				return fmt.Errorf("driver: %s storage error: %s", id, r.Text)
			}
		}
		if len(reps) == len(d.nodes()) {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("driver: only %d/%d nodes responded", len(reps), len(d.nodes()))
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// Flush resets the entire system state: every node recreates its database,
// drops its log, locks, WAL, views and leadership, and the client forgets its
// leaders, statistics and history.  Nodes outside live start the set
// disconnected.
//
// The flush also opens a new epoch and hands it to every endpoint, the client
// included, inside the configuration.  A message of the previous set that is
// still queued or in flight therefore carries the old epoch when it arrives and
// is dropped instead of being taken for work of the new set.  A disconnected
// replica is flushed too -- administrative messages reach it -- so it is in the
// current epoch when R(ni) reconnects it.
func (d *Driver) Flush(live map[string]bool) error {
	d.epoch++
	cfg := d.cfg
	cfg.Overrides = nil
	cfg.Live = live
	cfg.Epoch = d.epoch
	clientCfg := cfg
	clientCfg.Live = nil // the driver injects failures; clients discover them by retry
	d.cl.SetConfig(clientCfg)
	d.cl.ResetStats()
	d.cl.ClearHistory()
	reps := d.cl.AdminAll(d.nodes(), func(string) *msg.Message {
		return &msg.Message{Kind: msg.AdminFlush, Config: cfg}
	})
	if len(reps) != len(d.nodes()) {
		return fmt.Errorf("driver: flush acknowledged by %d/%d nodes", len(reps), len(d.nodes()))
	}
	for _, id := range d.nodes() {
		if r := reps[id]; !r.OK {
			return fmt.Errorf("driver: flush rejected by %s: %s", id, r.Text)
		}
	}
	return nil
}

// RunSet executes one test set and reports it the way the prompt does: the
// results of every row, with the rest of the report rendered and kept for
// printall.
func (d *Driver) RunSet(s testcase.Set) (*SetResult, error) {
	return d.runSet(s, secResults)
}

// runSet executes one test set: flush, then each segment of transactions in
// turn, applying the F and R commands between segments.  When the set is over
// the whole report is rendered once, and sec says which of its sections are
// printed now; the rest of the buffer is what printall replays later.  The
// selection is a parameter rather than driver state so that an automatic run
// cannot leave the prompt reporting sets differently afterwards.
func (d *Driver) runSet(s testcase.Set, sec section) (*SetResult, error) {
	total := d.cfg.Clusters * d.cfg.PerCluster
	live := s.LiveSet(total)
	if err := d.Flush(live); err != nil {
		return nil, err
	}

	res := &SetResult{Set: s, Live: live}
	start := time.Now()
	for _, seg := range s.Segments() {
		out := d.runSegment(seg.Txns)
		res.Results = append(res.Results, out...)
		for _, c := range seg.After {
			res.Events = append(res.Events, d.applyControl(c))
		}
	}
	res.Wall = time.Since(start)
	res.Stats = d.cl.Snapshot(res.Wall)
	res.Note = d.settle(4 * time.Second)
	res.Final = d.finalOutcomes(res.Results)
	d.last, d.lastSet = res, res
	res.Report = d.render(res)
	d.printf("%s", res.Report.Select(sec))
	return res, nil
}

// finalOutcomes asks the replicas what became of writes for which the client
// only received "accepted". The bounded settle wait may end with transactions
// unresolved; those remain unknown. The first definite recorded outcome from
// a replica of the sender's cluster is reported.
func (d *Driver) finalOutcomes(res []client.Result) map[string]string {
	var ids []string
	for _, r := range res {
		if r.Accepted() {
			ids = append(ids, r.Txn.ID)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	reps := d.cl.AdminAll(d.nodes(), func(string) *msg.Message {
		return &msg.Message{Kind: msg.AdminOutcome, TxnIDs: ids}
	})
	out := make(map[string]string, len(ids))
	for _, id := range ids {
		out[id] = "unknown"
	}
	for _, r := range reps {
		for i, id := range r.TxnIDs {
			if i >= len(r.Statuses) || r.Statuses[i] == "pending" {
				continue
			}
			if cur, ok := out[id]; ok && cur == "unknown" {
				out[id] = r.Statuses[i]
			}
		}
	}
	return out
}

// settle waits for the replicas to finish resolving transactions the client
// has already given up on.  A client that exhausts its retry budget while a
// two-phase commit is still in flight would otherwise observe a shard in which
// the coordinator has debited the sender but has not yet run its abort round.
// It also verifies the "no lock is left held" property: every lock is released
// when the transaction that took it commits or aborts.
//
// A follower that missed an entire first round has no local lock. Also wait
// for active replicas to reach the highest executed prefix observed in their
// own cluster. Failed replicas keep their stale diagnostic state; this wait
// neither updates them nor requires them to catch up. A timeout is reported.
func (d *Driver) settle(timeout time.Duration) string {
	deadline := time.Now().Add(timeout)
	for {
		reps := d.cl.AdminAll(d.nodes(), func(string) *msg.Message {
			return &msg.Message{Kind: msg.AdminStatus}
		})
		held := 0
		prefix := map[int]int{}
		for id, r := range reps {
			if r.Status == "storage_error" {
				return fmt.Sprintf("  note: %s has a storage error; set could not settle: %s\n", id, r.Text)
			}
			held += len(r.Items)
			if r.Status != "failed" {
				cl := msg.ClusterOfNode(msg.NodeIndex(id), d.cfg.PerCluster)
				if r.Seq > prefix[cl] {
					prefix[cl] = r.Seq
				}
			}
		}
		var lagging []string
		for id, r := range reps {
			cl := msg.ClusterOfNode(msg.NodeIndex(id), d.cfg.PerCluster)
			if r.Status != "failed" && r.Seq < prefix[cl] {
				lagging = append(lagging, fmt.Sprintf("%s(seq=%d,target=%d)", id, r.Seq, prefix[cl]))
			}
		}
		if held == 0 && len(lagging) == 0 {
			return ""
		}
		if time.Now().After(deadline) {
			var stuck []string
			for n, r := range reps {
				if len(r.Items) > 0 {
					stuck = append(stuck, fmt.Sprintf("%s%v", n, r.Items))
				}
			}
			var note string
			if len(stuck) > 0 {
				sort.Strings(stuck)
				note = fmt.Sprintf("  note: locks still held after the set: %s\n", strings.Join(stuck, " "))
			}
			if len(lagging) > 0 {
				sort.Strings(lagging)
				note += fmt.Sprintf("  note: active replicas still catching up after the set: %s\n", strings.Join(lagging, " "))
			}
			return note
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func sortedLive(live map[string]bool) []string {
	var out []string
	for k, v := range live {
		if v {
			out = append(out, k)
		}
	}
	sort.Slice(out, func(i, j int) bool { return msg.NodeIndex(out[i]) < msg.NodeIndex(out[j]) })
	return out
}

// runSegment submits a batch of transactions with at most win in flight.  A
// read-only request acts as a barrier: everything submitted before it is
// allowed to finish first, so a balance query never observes a transfer that
// the client has not yet been told about.
func (d *Driver) runSegment(cmds []testcase.Cmd) []client.Result {
	out := make([]client.Result, len(cmds))
	var wg sync.WaitGroup
	sem := make(chan struct{}, d.win)
	flush := func() { wg.Wait() }
	for i, c := range cmds {
		if c.Op == testcase.Read {
			flush()
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(i int, c testcase.Cmd) {
			defer wg.Done()
			defer func() { <-sem }()
			out[i] = d.cl.SubmitAt(c.Sender, c.Receiver, c.Amount,
				c.Op == testcase.Read, d.levelOf(c))
		}(i, c)
	}
	wg.Wait()
	return out
}

// applyControl fails or recovers one node between two segments and returns
// the line the set report prints for it.  Nothing is written here: the report
// lists events and transactions in the order the CSV spells them.
func (d *Driver) applyControl(c testcase.Cmd) string {
	kind := msg.AdminFail
	verb := "fail"
	if c.Op == testcase.Recover {
		kind = msg.AdminRecover
		verb = "recover"
	}
	rep, err := d.cl.Admin(c.Node, &msg.Message{Kind: kind})
	if err != nil {
		return fmt.Sprintf("  %s(%s): no acknowledgment (%v)",
			strings.ToUpper(verb[:1]), c.Node, err)
	}
	if !rep.OK {
		return fmt.Sprintf("  %s(%s): rejected (%s)", strings.ToUpper(verb[:1]), c.Node, rep.Text)
	}
	// Give the cluster a moment to notice the change before the next segment.
	time.Sleep(150 * time.Millisecond)
	return fmt.Sprintf("  -- %s %s --", verb, c.Node)
}

// section names one block of the report a finished set gets.  A set is always
// reported in full into its buffer; a section is the unit a mode selects from
// it.
type section uint

const (
	secResults   section = 1 << iota // the heading and one line per row
	secDB                            // PrintDB
	secView                          // PrintView
	secPerf                          // Performance
	secInvariant                     // the invariant check
)

// secAuto is the whole report: what --auto prints after every set, and what
// the prompt's printall replays for the set that ran last.  secSummary is what
// --auto --summary keeps of it -- what the set did to the data and whether the
// money still adds up, and nothing about how the protocol got there.  The
// prompt prints secResults when a set finishes and keeps the rest in the
// buffer.
const (
	secAuto    = secResults | secDB | secView | secPerf | secInvariant
	secSummary = secResults | secDB | secInvariant
)

// Report is one set's report, rendered once when the set completed: every
// section, in the order --auto prints them.  Keeping the sections apart rather
// than as one string is what lets --summary select from the buffer instead of
// rendering a second, differently timed report.
type Report []reportSection

// reportSection is one block of a report: which section it is and the text it
// rendered to.
type reportSection struct {
	id   section
	text string
}

// String is the whole report, exactly as --auto printed it.
func (rep Report) String() string { return rep.Select(secAuto) }

// Select returns the sections sec asks for, in report order.  Nothing is
// re-rendered and nothing is re-queried: a selection is a filter over text that
// was fixed when the set ended.
func (rep Report) Select(sec section) string {
	var b strings.Builder
	for _, s := range rep {
		if s.id&sec != 0 {
			b.WriteString(s.text)
		}
	}
	return b.String()
}

// render renders every section of a finished set's report, in the order --auto
// prints them, and returns the buffer.  This is the one moment at which a set is
// reported: the live queries the sections make -- PrintDB, PrintView, the
// invariant check -- all happen here, at the point an automatic run prints them,
// and every later showing of this set is a selection from what they returned.
// A set therefore reads the deployment exactly once, so the halves of its report
// cannot contradict each other and nothing that happens afterwards (a bench, a
// late reply) can change what it says.
func (d *Driver) render(r *SetResult) Report {
	return Report{
		{secResults, d.capture(func() { d.reportSet(r) })},
		{secDB, d.capture(func() { d.printf("\n"); d.PrintDB() })},
		{secView, d.capture(func() { d.printf("\n"); d.PrintView() })},
		{secPerf, d.capture(func() { d.printf("\n"); d.performance(r) })},
		{secInvariant, d.capture(func() {
			d.printf("\n")
			if d.Verify() {
				d.printf("  invariant: total balance preserved\n")
			}
		})},
	}
}

// capture runs fn with the driver's output redirected into a buffer and returns
// what it wrote.  Every print function writes through d.printf, so a section
// rendered this way is byte for byte the text printing it would have produced.
func (d *Driver) capture(fn func()) string {
	prev := d.out
	var b strings.Builder
	d.out = &b
	defer func() { d.out = prev }()
	fn()
	return b.String()
}

// PrintAll reprints the report of the set that ran last, exactly as --auto
// printed it.  It is a replay of the buffer rendered when that set completed,
// not a fresh look at the deployment, so it is the same bytes --auto emitted --
// no live re-query, and nothing that has happened since can move it.
func (d *Driver) PrintAll() {
	if d.lastSet == nil {
		d.printf("no set has completed yet\n")
		return
	}
	d.printf("%s", d.lastSet.Report)
}

// reportSet prints the heading of the set, the note the settling wait left, and
// one line per row of the test set, in the order the CSV lists them, so an F or
// R appears between the transactions it separates.
func (d *Driver) reportSet(r *SetResult) {
	d.printf("\n=== set %d ===\n", r.Set.Number)
	d.printf("live nodes: %s\n", strings.Join(sortedLive(r.Live), ", "))
	d.printf("%s", r.Note)
	idx, ev := 0, 0
	for _, c := range r.Set.Cmds {
		if c.Op == testcase.Fail || c.Op == testcase.Recover {
			if ev < len(r.Events) {
				d.printf("%s\n", r.Events[ev])
				ev++
			}
			continue
		}
		if idx >= len(r.Results) {
			break
		}
		res := r.Results[idx]
		idx++
		switch {
		case c.Op == testcase.Read:
			switch {
			case res.Status != msg.StatusReadOK:
				d.printf("  %-22s -> %s\n", c.String(), res.Status)
			case res.Txn.Stale():
				// A sequential or eventual read is answered by whichever
				// replica the client happened to pick, so naming it is part of
				// the answer.  Under the specification's own level the leader
				// always answers, and the line stays as it was.
				d.printf("  %-22s -> %d (%s)\n", c.String(), res.Balance, orDash(res.From))
			default:
				d.printf("  %-22s -> %d\n", c.String(), res.Balance)
			}
		default:
			d.printf("  %-22s -> %s (%.0fms, %s%s)%s\n", c.String(), res.Status,
				float64(res.Latency.Microseconds())/1000, orDash(res.From),
				retryText(res.Retries), finalText(r.Final, res))
		}
	}
	d.printf("  set wall time %.3fs, %d/%d committed", r.Wall.Seconds(), r.Stats.Commits, r.Stats.Total)
	if r.Stats.Accepted > 0 {
		d.printf(", %d accepted (%s)", r.Stats.Accepted, tallyFinal(r.Final))
	}
	d.printf("\n")
}

// finalText names, next to an "accepted" reply, the outcome the leader ended up
// recording for it -- the answer a later read would give.
func finalText(final map[string]string, res client.Result) string {
	if !res.Accepted() {
		return ""
	}
	st, ok := final[res.Txn.ID]
	if !ok {
		return ""
	}
	return " -> " + st
}

// tallyFinal summarises the eventual writes of a set by their final outcome.
func tallyFinal(final map[string]string) string {
	if len(final) == 0 {
		return "no outcome recorded"
	}
	counts := map[string]int{}
	for _, st := range final {
		counts[st]++
	}
	keys := make([]string, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%d %s", counts[k], k))
	}
	return strings.Join(parts, ", ")
}

// retryText names the re-submissions a transfer needed to get past a lock.
func retryText(n int) string {
	switch n {
	case 0:
		return ""
	case 1:
		return ", 1 retry"
	default:
		return fmt.Sprintf(", %d retries", n)
	}
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// --------------------------------------------------------- print functions

// PrintBalance reports the balance of one item on every node of its cluster,
// in the format required by the project: "n4: 8, n5: 8, n6: 10".
func (d *Driver) PrintBalance(id int) {
	cfg := d.cl.Config()
	cl := cfg.ClusterOf(id)
	nodes := msg.NodesOf(cl, cfg.PerCluster)
	reps := d.cl.AdminAll(nodes, func(string) *msg.Message {
		return &msg.Message{Kind: msg.AdminPrintBalance, Items: []int{id}}
	})
	parts := make([]string, 0, len(nodes))
	for _, n := range nodes {
		r, ok := reps[n]
		switch {
		case !ok:
			parts = append(parts, n+": ?")
		case !r.OK && r.Text != "":
			parts = append(parts, n+": error ("+r.Text+")")
		case !r.OK:
			parts = append(parts, n+": -")
		default:
			parts = append(parts, fmt.Sprintf("%s: %d", n, r.Balance))
		}
	}
	d.printf("%s\n", strings.Join(parts, ", "))
}

// PrintDB queries every node in parallel and prints the balance of every item
// modified during the current test set.
func (d *Driver) PrintDB() {
	nodes := d.nodes()
	reps := d.cl.AdminAll(nodes, func(string) *msg.Message {
		return &msg.Message{Kind: msg.AdminPrintDB}
	})
	var failures []string
	for _, id := range nodes {
		r, ok := reps[id]
		if !ok {
			failures = append(failures, id+": no reply")
		} else if !r.OK {
			failures = append(failures, id+": "+r.Text)
		}
	}
	if len(failures) > 0 {
		d.printf("PrintDB: database query failed: %s\n", strings.Join(failures, "; "))
		return
	}
	union := map[int]bool{}
	for _, r := range reps {
		for _, id := range r.Items {
			union[id] = true
		}
	}
	ids := make([]int, 0, len(union))
	for id := range union {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	if len(ids) == 0 {
		d.printf("PrintDB: no data items were modified in this set\n")
		return
	}
	d.printf("PrintDB: %d modified item(s)\n", len(ids))
	cfg := d.cl.Config()
	for _, n := range nodes {
		r, ok := reps[n]
		if !ok {
			d.printf("  %s: no reply\n", n)
			continue
		}
		vals := map[int]int64{}
		for i, id := range r.Items {
			if i < len(r.Values) {
				vals[id] = r.Values[i]
			}
		}
		var b strings.Builder
		for _, id := range ids {
			if cfg.ClusterOf(id) != msg.ClusterOfNode(msg.NodeIndex(n), cfg.PerCluster) {
				continue
			}
			if b.Len() > 0 {
				b.WriteString(", ")
			}
			if v, ok := vals[id]; ok {
				fmt.Fprintf(&b, "%d: %d", id, v)
			} else {
				fmt.Fprintf(&b, "%d: unchanged", id)
			}
		}
		if b.Len() == 0 {
			b.WriteString("(no items of this shard were modified)")
		}
		d.printf("  %s: %s\n", n, b.String())
	}
	sum, per, err := d.clusterTotals()
	if err != nil {
		d.printf("  system total unavailable: %v\n", err)
		return
	}
	var parts []string
	for cl := 1; cl <= cfg.Clusters; cl++ {
		parts = append(parts, fmt.Sprintf("c%d=%d", cl, per[cl]))
	}
	d.printf("  shard totals from the most up-to-date replica of each cluster: %s\n",
		strings.Join(parts, " "))
	d.printf("  system total: %d (expected %d)\n", sum, int64(cfg.Items)*cfg.Start)
}

// clusterTotals asks every node for its shard total and keeps, per cluster,
// the answer of the replica that has executed the most log entries.  A
// disconnected replica is stale by construction, so it must not be used to
// check the global balance invariant.
func (d *Driver) clusterTotals() (int64, map[int]int64, error) {
	cfg := d.cl.Config()
	reps := d.cl.AdminAll(d.nodes(), func(string) *msg.Message {
		return &msg.Message{Kind: msg.AdminStatus}
	})
	per := map[int]int64{}
	best := map[int]int{}
	seen := map[int]bool{}
	for n, r := range reps {
		if r.Status == "storage_error" {
			return 0, nil, fmt.Errorf("%s: %s", n, r.Text)
		}
		cl := msg.ClusterOfNode(msg.NodeIndex(n), cfg.PerCluster)
		if !seen[cl] || r.Seq > best[cl] || (r.Seq == best[cl] && r.OK) {
			seen[cl] = true
			best[cl] = r.Seq
			per[cl] = r.Balance
		}
	}
	var sum int64
	for cl := 1; cl <= cfg.Clusters; cl++ {
		if !seen[cl] {
			return 0, nil, fmt.Errorf("no database total available for c%d", cl)
		}
		sum += per[cl]
	}
	return sum, per, nil
}

// PrintView prints every NEW-VIEW message exchanged since the start of the
// test set, with its parameters.
func (d *Driver) PrintView() {
	reps := d.cl.AdminAll(d.nodes(), func(string) *msg.Message {
		return &msg.Message{Kind: msg.AdminPrintView}
	})
	type rec struct {
		v        msg.NewViewRecord
		received []string
	}
	byView := map[string]*rec{}
	var order []string
	for _, r := range reps {
		for _, v := range r.Views {
			k := fmt.Sprintf("%d/%d.%d", v.Cluster, v.Ballot.Round, v.Ballot.Node)
			e, ok := byView[k]
			if !ok {
				e = &rec{v: v}
				byView[k] = e
				order = append(order, k)
			}
			if v.Node == v.Leader {
				e.v = v // the leader's copy is the message that was sent
			} else {
				e.received = append(e.received, v.Node)
			}
		}
	}
	if len(order) == 0 {
		d.printf("PrintView: no view change happened in this set\n")
		return
	}
	sort.Slice(order, func(i, j int) bool {
		a, b := byView[order[i]].v, byView[order[j]].v
		if a.Cluster != b.Cluster {
			return a.Cluster < b.Cluster
		}
		if a.Ballot.Round != b.Ballot.Round {
			return a.Ballot.Round < b.Ballot.Round
		}
		return a.Ballot.Node < b.Ballot.Node
	})
	d.printf("PrintView: %d new-view message(s)\n", len(order))
	for _, k := range order {
		e := byView[k]
		v := e.v
		sort.Slice(e.received, func(i, j int) bool {
			return msg.NodeIndex(e.received[i]) < msg.NodeIndex(e.received[j])
		})
		d.printf("  <NEW-VIEW, ballot=(%d,%d), cluster=c%d, leader=%s, entries=%d%s>%s\n",
			v.Ballot.Round, v.Ballot.Node, v.Cluster, v.Leader, v.Entries,
			noopText(v.Noops), receivedText(e.received))
		if len(v.Seqs) > 0 {
			d.printf("      log: %s\n", entryList(v.Seqs, v.Phases))
		}
		d.printf("      commit-upto=%d\n", v.CommitUpto)
		for _, entry := range v.Log {
			d.printf("      ACCEPT ballot=(%d,%d) seq=%d phase=%s second=%t committed=%t abort-vote=%t req=%s client=%s ts=%d txn=(%d,%d,%d) read-only=%t level=%s\n",
				entry.Ballot.Round, entry.Ballot.Node, entry.Seq, entry.Phase.String(), entry.Second,
				entry.Committed, entry.AbortVote, entry.Txn.ID, entry.Txn.Client, entry.Txn.TS,
				entry.Txn.Sender, entry.Txn.Receiver, entry.Txn.Amount, entry.Txn.ReadOnly, entry.Txn.Level)
		}
	}
}

func noopText(noops []int) string {
	if len(noops) == 0 {
		return ""
	}
	return fmt.Sprintf(", no-ops=%v", noops)
}

func receivedText(r []string) string {
	if len(r) == 0 {
		return ""
	}
	return " received by " + strings.Join(r, ",")
}

func entryList(seqs []int, phases []string) string {
	var b strings.Builder
	for i, s := range seqs {
		if i > 0 {
			b.WriteString(" ")
		}
		p := "?"
		if i < len(phases) {
			p = phases[i]
		}
		fmt.Fprintf(&b, "%d:%s", s, p)
	}
	return b.String()
}

// Performance prints throughput and average latency of whatever ran last, a
// benchmark included.  It is the prompt's command, and like the other prompt
// commands it speaks about the live system rather than about a stored report.
func (d *Driver) Performance() { d.performance(d.last) }

// performance prints the figures of one run.  A set's report names the set's
// own figures, which is why the run is a parameter: the section is rendered
// while the set is still what ran last, and stays that way afterwards.
func (d *Driver) performance(r *SetResult) {
	if r == nil {
		d.printf("Performance: nothing has been run yet\n")
		return
	}
	s := r.Stats
	d.printf("Performance (measured at the client, send -> reply)\n")
	d.printf("  transactions submitted : %d\n", s.Total)
	d.printf("  replies received       : %d\n", s.Replied)
	d.printf("  committed              : %d\n", s.Commits)
	if s.Accepted > 0 {
		d.printf("  accepted (eventual)    : %d (%s)\n", s.Accepted, tallyFinal(r.Final))
	}
	d.printf("  wall time              : %.3f s\n", s.Wall.Seconds())
	d.printf("  throughput             : %.1f %s txn/s\n", s.Throughp, countedAs(s))
	d.printf("  latency  mean/median   : %.2f ms / %.2f ms\n", ms(s.Mean), ms(s.Median))
	d.printf("  latency  p99/max       : %.2f ms / %.2f ms\n", ms(s.P99), ms(s.Max))
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// countedAs names what the throughput figure counts.  Only an eventual write is
// ever counted before it commits, so a run without one says "committed" exactly
// as it did before the levels existed.
func countedAs(s client.Stats) string {
	if s.Accepted > 0 {
		return "completed"
	}
	return "committed"
}

// --------------------------------------------------------------- resharding

// PrintReshard runs the resharding function over the recorded transaction
// history, prints the relocated records as (item, cSrc, cDst) triplets and
// then carries the movement out.
func (d *Driver) PrintReshard(last int) {
	cfg := d.cl.Config()
	hist := d.cl.History()
	if last > 0 && len(hist) > last {
		hist = hist[len(hist)-last:]
	}
	var edges [][]int
	cur := map[int]int{}
	for _, t := range hist {
		if t.ReadOnly {
			continue // a single-vertex hyperedge carries no locality information
		}
		edges = append(edges, []int{t.Sender, t.Receiver})
		cur[t.Sender] = cfg.ClusterOf(t.Sender)
		cur[t.Receiver] = cfg.ClusterOf(t.Receiver)
	}
	if len(edges) == 0 {
		d.printf("PrintReshard: no transfer history to analyse\n")
		return
	}
	h := reshard.Build(edges, cur, cfg.Clusters)
	h.Sizes = shardSizes(cfg)
	before := reshard.Cut(h, h.Part)
	next := reshard.Partition(h)
	after := reshard.Cut(h, next)
	moves := reshard.Diff(h.Part, next)
	d.printf("PrintReshard: %d transactions, %d touched items, cross-shard %d -> %d\n",
		len(edges), len(h.Part), before, after)
	if len(moves) == 0 {
		d.printf("  no records need to be moved\n")
		return
	}
	var parts []string
	for _, m := range moves {
		parts = append(parts, fmt.Sprintf("(%d, c%d, c%d)", m.Item, m.From, m.To))
	}
	d.printf("  %s\n", strings.Join(parts, ", "))
	if err := d.Move(moves); err != nil {
		d.printf("  data movement failed: %v\n", err)
		return
	}
	d.printf("  %d record(s) relocated and the shard mapping updated on every node\n", len(moves))
}

// shardSizes counts how many data items each cluster currently holds under
// the active mapping.  The partitioner keeps these within a tolerance so the
// shards stay balanced.
func shardSizes(cfg msg.Config) []int {
	out := make([]int, cfg.Clusters)
	for id := 1; id <= cfg.Items; id++ {
		cl := cfg.ClusterOf(id)
		if cl >= 1 && cl <= cfg.Clusters {
			out[cl-1]++
		}
	}
	return out
}

// ---------------------------------------------------------------- benchmark

// BenchParams configure a benchmark run.
type BenchParams struct {
	N        int
	ReadPct  int
	CrossPct int
	Skew     float64
	Window   int
	Seed     int64

	// Level is the consistency level every generated transaction runs at.
	// Empty falls back to the driver's default.
	Level string
}

// Benchmark generates a YCSB-style workload, submits it and reports the
// resulting throughput and latency.
func (d *Driver) Benchmark(p BenchParams) {
	cfg := d.cl.Config()
	if p.N <= 0 {
		p.N = 3000
	}
	if p.Window <= 0 {
		p.Window = 64
	}
	if p.Seed == 0 {
		p.Seed = time.Now().UnixNano()
	}
	if p.Level == "" {
		p.Level = d.lvl
	}
	p.Level = msg.NormLevel(p.Level)
	g := bench.New(bench.Params{
		N: p.N, ReadPct: p.ReadPct, CrossPct: p.CrossPct, Skew: p.Skew,
		Items: cfg.Items, Clusters: cfg.Clusters, Amount: 1, Seed: p.Seed,
	})
	if err := g.Err(); err != nil {
		d.printf("Benchmark failed: %v\n", err)
		return
	}
	ops := g.All()
	// The benchmark flush below restores the initial range mapping.
	cfg.Overrides = nil
	reads, intra, cross := bench.Describe(ops, cfg)
	d.printf("Benchmark: n=%d read=%d%% cross=%d%% skew=%.2f window=%d consistency=%s\n",
		p.N, p.ReadPct, p.CrossPct, p.Skew, p.Window, p.Level)
	d.printf("  generated mix: %d read-only, %d intra-shard, %d cross-shard\n", reads, intra, cross)

	live := map[string]bool{}
	for _, n := range d.nodes() {
		live[n] = true
	}
	if err := d.Flush(live); err != nil {
		d.printf("  flush failed: %v\n", err)
		return
	}
	// Warm the leaders up exactly as a test set does: the first request of
	// each cluster goes to its first node.
	d.warmLeaders()

	res := make([]client.Result, len(ops))
	sem := make(chan struct{}, p.Window)
	var wg sync.WaitGroup
	start := time.Now()
	for i, o := range ops {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int, o bench.Op) {
			defer wg.Done()
			defer func() { <-sem }()
			t := d.cl.NextTxnAt(o.Sender, o.Receiver, o.Amount, o.ReadOnly, p.Level)
			res[i] = d.cl.Do(t)
		}(i, o)
	}
	wg.Wait()
	wall := time.Since(start)
	stats := d.cl.Snapshot(wall)
	d.last = &SetResult{Wall: wall, Stats: stats, Results: res}
	// An eventual run is only finished once the writes it answered early have
	// worked their way through consensus, so wait for the locks to go before
	// asking what became of them.
	if stats.Accepted > 0 {
		d.printf("%s", d.settle(10*time.Second))
	}
	d.last.Final = d.finalOutcomes(res)

	var aborted, failed, noreply int
	for _, r := range res {
		switch r.Status {
		case msg.StatusAborted:
			aborted++
		case msg.StatusFailed:
			failed++
		case "noreply":
			noreply++
		}
	}
	d.printf("  outcomes: %d committed, %d read, %d aborted, %d insufficient funds, %d no reply\n",
		stats.Commits, reads, aborted, failed, noreply)
	if stats.Accepted > 0 {
		d.printf("  accepted before consensus: %d, final outcome %s\n",
			stats.Accepted, tallyFinal(d.last.Final))
	}
	d.printf("  wall time %.3f s\n", wall.Seconds())
	d.printf("  throughput %.1f %s txn/s (%.1f replies/s, %.1f per cluster)\n",
		stats.Throughp, countedAs(stats),
		float64(stats.Replied)/wall.Seconds(), stats.Throughp/float64(cfg.Clusters))
	d.printf("  latency mean %.2f ms, median %.2f ms, p99 %.2f ms, max %.2f ms\n",
		ms(stats.Mean), ms(stats.Median), ms(stats.P99), ms(stats.Max))
}

// warmLeaders sends one cheap read to the first node of every cluster so the
// elections happen before the measurement starts.
func (d *Driver) warmLeaders() {
	cfg := d.cl.Config()
	var wg sync.WaitGroup
	for cl := 1; cl <= cfg.Clusters; cl++ {
		wg.Add(1)
		go func(cl int) {
			defer wg.Done()
			id := (cl-1)*(cfg.Items/cfg.Clusters) + 1
			d.cl.Do(d.cl.NextTxn(id, 0, 0, true))
		}(cl)
	}
	wg.Wait()
	d.cl.ResetStats()
}

// Verify checks the global invariants after a set: the sum of all balances is
// unchanged, and every up-to-date replica of a cluster agrees on every item
// modified in the set.
func (d *Driver) Verify() bool {
	cfg := d.cl.Config()
	sum, _, err := d.clusterTotals()
	if err != nil {
		d.printf("  invariant check unavailable: %v\n", err)
		return false
	}
	want := int64(cfg.Items) * cfg.Start
	ok := true
	if sum != want {
		d.printf("  invariant VIOLATED: total balance %d, expected %d\n", sum, want)
		ok = false
	}
	reps := d.cl.AdminAll(d.nodes(), func(string) *msg.Message {
		return &msg.Message{Kind: msg.AdminStatus}
	})
	dbs := d.cl.AdminAll(d.nodes(), func(string) *msg.Message {
		return &msg.Message{Kind: msg.AdminPrintDB}
	})
	for _, id := range d.nodes() {
		r, statusOK := reps[id]
		db, dbOK := dbs[id]
		if !statusOK || !dbOK || !db.OK || r.Status == "storage_error" {
			d.printf("  invariant check unavailable: %s database/status query failed\n", id)
			return false
		}
	}
	best := map[int]int{}
	for n, r := range reps {
		cl := msg.ClusterOfNode(msg.NodeIndex(n), cfg.PerCluster)
		if r.Seq > best[cl] {
			best[cl] = r.Seq
		}
	}
	vals := map[int]map[int]int64{}
	for n, r := range reps {
		cl := msg.ClusterOfNode(msg.NodeIndex(n), cfg.PerCluster)
		if r.Seq != best[cl] {
			continue // legitimately behind: disconnected or still catching up
		}
		db, has := dbs[n]
		if !has {
			continue
		}
		if vals[cl] == nil {
			vals[cl] = map[int]int64{}
		}
		for i, id := range db.Items {
			if i >= len(db.Values) {
				continue
			}
			if prev, seen := vals[cl][id]; seen && prev != db.Values[i] {
				d.printf("  invariant VIOLATED: replicas of c%d disagree on item %d (%d vs %d on %s)\n",
					cl, id, prev, db.Values[i], n)
				ok = false
			}
			vals[cl][id] = db.Values[i]
		}
	}
	return ok
}

// Status prints a one-line summary of every node, for debugging.
func (d *Driver) Status() {
	reps := d.cl.AdminAll(d.nodes(), func(string) *msg.Message {
		return &msg.Message{Kind: msg.AdminStatus}
	})
	for _, n := range d.nodes() {
		if r, ok := reps[n]; ok {
			d.printf("  %s: %s\n", n, r.Text)
		} else {
			d.printf("  %s: no reply\n", n)
		}
	}
	d.printf("  client: epoch=%d stale=%d\n", d.cl.Epoch(), d.cl.StaleDropped())
}

// RandSeed exposes a deterministic seed helper for tests.
func RandSeed() int64 { return rand.Int63() }
