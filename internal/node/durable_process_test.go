package node

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"shardbank/internal/msg"
)

type processCommand struct {
	Message                          *msg.Message
	Tick, HoldBeforeCommit, HoldSend bool
}
type processReply struct {
	Ready, Handled, BeforeCommit bool
	Message                      *msg.Message
	State                        []byte
}
type processTransport struct {
	out  *json.Encoder
	hold bool
}

func (p *processTransport) Addr() string { return "pipe-test" }
func (p *processTransport) Close() error { return nil }
func (p *processTransport) Send(_ string, m *msg.Message) {
	if err := p.out.Encode(processReply{Message: m}); err != nil {
		os.Exit(91)
	}
	if p.hold {
		time.Sleep(24 * time.Hour)
	}
}

// The parent kills this OS process. No Close/defer runs on crash. Pipe framing
// only gives the test deterministic message delivery and crash boundaries.
func TestDurableProcessHelper(t *testing.T) {
	if os.Getenv("SHARDBANK_CRASH_HELPER") != "1" {
		t.Skip("subprocess helper")
	}
	cfg := msg.Config{Clusters: 2, PerCluster: 3, Items: 20, Start: 10}
	n, err := New(Options{ID: os.Getenv("SHARDBANK_CRASH_ID"), Dir: os.Getenv("SHARDBANK_CRASH_DIR"), Config: cfg, Durable: true, Resume: os.Getenv("SHARDBANK_CRASH_RESUME") == "1"})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(92)
	}
	out := json.NewEncoder(os.Stdout)
	tr := &processTransport{out: out}
	n.SetTransport(tr)
	state, err := n.encodeState()
	if err != nil {
		os.Exit(93)
	}
	if err = out.Encode(processReply{Ready: true, State: state}); err != nil {
		os.Exit(94)
	}
	in := json.NewDecoder(os.Stdin)
	for {
		var command processCommand
		if err = in.Decode(&command); err != nil {
			os.Exit(0)
		}
		tr.hold = command.HoldSend
		if command.HoldBeforeCommit {
			n.mu.Lock()
			_ = n.durableEvent(func() {
				if command.Tick {
					n.tickState()
				} else {
					n.handle(command.Message)
				}
				_ = out.Encode(processReply{BeforeCommit: true})
				time.Sleep(24 * time.Hour)
			}, nil)
			n.mu.Unlock()
		} else if command.Tick {
			n.tick()
		} else {
			n.Handle(command.Message)
		}
		state, err = n.encodeState()
		if err != nil {
			os.Exit(95)
		}
		if err = out.Encode(processReply{Handled: true, State: state}); err != nil {
			os.Exit(96)
		}
	}
}

type subprocessNode struct {
	t       *testing.T
	cmd     *exec.Cmd
	in      *json.Encoder
	replies chan processReply
	errors  chan error
	stderr  bytes.Buffer
	state   nodeImage
	stopped bool
}

func spawnDurableProcess(t *testing.T, id, dir string, resume bool) *subprocessNode {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	p := &subprocessNode{t: t, replies: make(chan processReply, 256), errors: make(chan error, 1)}
	p.cmd = exec.Command(exe, "-test.run=^TestDurableProcessHelper$")
	p.cmd.Env = append(os.Environ(), "SHARDBANK_CRASH_HELPER=1", "SHARDBANK_CRASH_ID="+id, "SHARDBANK_CRASH_DIR="+dir)
	if resume {
		p.cmd.Env = append(p.cmd.Env, "SHARDBANK_CRASH_RESUME=1")
	}
	stdin, err := p.cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	p.in = json.NewEncoder(stdin)
	stdout, err := p.cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	p.cmd.Stderr = &p.stderr
	if err = p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.kill)
	go func() {
		d := json.NewDecoder(bufio.NewReader(stdout))
		for {
			var r processReply
			if e := d.Decode(&r); e != nil {
				p.errors <- e
				return
			}
			p.replies <- r
		}
	}()
	r := p.next()
	if !r.Ready {
		t.Fatalf("helper did not start: %+v", r)
	}
	p.decode(r.State)
	return p
}

func (p *subprocessNode) decode(raw []byte) {
	p.t.Helper()
	s, e := decodeState(raw)
	if e != nil {
		p.t.Fatal(e)
	}
	p.state = s
}
func (p *subprocessNode) next() processReply {
	p.t.Helper()
	select {
	case r := <-p.replies:
		return r
	case e := <-p.errors:
		p.kill()
		p.t.Fatalf("helper exited: %v %s", e, p.stderr.String())
	case <-time.After(15 * time.Second):
		p.kill()
		p.t.Fatalf("helper timeout: %s", p.stderr.String())
	}
	return processReply{}
}
func (p *subprocessNode) kill() {
	if p.stopped {
		return
	}
	p.stopped = true
	_ = p.cmd.Process.Kill()
	_ = p.cmd.Wait()
}
func (p *subprocessNode) exchange(c processCommand) []*msg.Message {
	p.t.Helper()
	if e := p.in.Encode(c); e != nil {
		p.t.Fatal(e)
	}
	var messages []*msg.Message
	for {
		r := p.next()
		if r.Message != nil {
			messages = append(messages, r.Message)
		}
		if r.Handled {
			p.decode(r.State)
			return messages
		}
	}
}
func (p *subprocessNode) hold(c processCommand) processReply {
	p.t.Helper()
	deadline := time.Now().Add(time.Second)
	for {
		if e := p.in.Encode(c); e != nil {
			p.t.Fatal(e)
		}
		r := p.next()
		if !r.Handled {
			return r
		}
		if !c.Tick || time.Now().After(deadline) {
			p.t.Fatal("crash boundary was not reached")
		}
		// On Windows an immediate tick can equal electAt at clock resolution.
		// Drive ordinary ticks until the timer actually expires; never inject
		// authority or move the node's clock to manufacture the crash boundary.
		p.decode(r.State)
		time.Sleep(time.Millisecond)
	}
}
func (p *subprocessNode) balance(id int) int64 {
	p.t.Helper()
	messages := p.exchange(processCommand{Message: &msg.Message{Kind: msg.AdminPrintBalance, Items: []int{id}, From: "client"}})
	for _, m := range messages {
		if m.Kind == msg.AdminReply && m.OK {
			return m.Balance
		}
	}
	p.t.Fatal("balance query failed")
	return 0
}

func committedMessage(id string, x msg.Txn, phase msg.Phase, second bool) *msg.Message {
	b := msg.Ballot{Round: 5, Node: msg.NodeIndex(id)}
	e := msg.Entry{Seq: 1, Phase: phase, Second: second, Txn: x, Ballot: b, Committed: true}
	return &msg.Message{Kind: msg.Commit, From: id, Ballot: b, Entries: []msg.Entry{e}}
}

func TestDurableSubprocessPromiseAndAcceptSurviveKill(t *testing.T) {
	for _, phase := range []string{"promise", "accept", "accept_second", "issued"} {
		t.Run(phase, func(t *testing.T) {
			dir := t.TempDir()
			p := spawnDurableProcess(t, "n1", dir, false)
			b := msg.Ballot{Round: 5, Node: 2}
			x := txn("accepted", 1, 2, 3)
			var event processCommand
			switch phase {
			case "promise":
				event.Message = &msg.Message{Kind: msg.Prepare, From: "n2", Ballot: b}
			case "accept":
				event.Message = &msg.Message{Kind: msg.Accept, From: "n2", Ballot: b, Seq: 1, Phase: msg.Intra, Txn: x, Entries: []msg.Entry{{Seq: 1, Phase: msg.Intra, Txn: x, Ballot: b}}}
			case "accept_second":
				x = txn("accepted-second", 1, 11, 3)
				p.exchange(processCommand{Message: committedMessage("n1", x, msg.Prep, false)})
				event.Message = &msg.Message{Kind: msg.Accept, From: "n2", Ballot: b, Seq: 1, Phase: msg.Cmt, Second: true, Txn: x, Entries: []msg.Entry{{Seq: 1, Phase: msg.Cmt, Second: true, Txn: x, Ballot: b}}}
			case "issued":
				p.exchange(processCommand{Message: &msg.Message{Kind: msg.Request, Txn: x}})
				event.Tick = true
			}
			event.HoldSend = true
			r := p.hold(event)
			if r.Message == nil {
				t.Fatal("no dependent outgoing message")
			}
			ballot := r.Message.Ballot
			p.kill()
			p = spawnDurableProcess(t, "n1", dir, true)
			if p.state.Promised != ballot || p.state.IsLeader || p.state.Candidate || len(p.state.Votes) != 0 {
				t.Fatal("restart forgot stable ballot or trusted old votes")
			}
			if phase == "accept" {
				e := p.state.SeqLog[1]
				if e == nil || e.Txn.ID != x.ID || e.Committed || p.balance(1) != 10 {
					t.Fatal("accepted entry lost or executed early")
				}
			}
			if phase == "accept_second" {
				e := p.state.CALog[1]
				if e == nil || e.Txn.ID != x.ID || e.Committed || p.state.CADone[1] || !p.state.Prep[x.ID] || len(p.state.WAL[x.ID]) != 1 || p.balance(1) != 7 {
					t.Fatal("accepted second round lost or finalized before consensus")
				}
			}
			if phase == "issued" {
				r = p.hold(processCommand{Tick: true, HoldSend: true})
				if r.Message == nil || !ballot.Less(r.Message.Ballot) {
					t.Fatal("restart reused a previously issued ballot")
				}
			} else {
				messages := p.exchange(processCommand{Message: &msg.Message{Kind: msg.Accept, From: "n2", Ballot: msg.Ballot{Round: 4, Node: 2}}})
				if len(messages) != 0 {
					t.Fatal("restart accepted a lower ballot")
				}
			}
		})
	}
}

func TestDurableSubprocessPrepareAndFinalizationBoundaries(t *testing.T) {
	for _, name := range []string{"prepare_before_commit", "prepare_after_commit", "abort_before_commit", "abort_after_commit", "commit_after_commit", "intra_reply"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			id := "n4"
			item := 11
			x := txn("crash-transfer", 1, 11, 3)
			if name == "intra_reply" {
				id = "n1"
				item = 1
				x = txn("crash-intra", 1, 2, 3)
			}
			p := spawnDurableProcess(t, id, dir, false)
			phase, second := msg.Prep, false
			if name == "intra_reply" {
				phase = msg.Intra
			} else if name == "abort_before_commit" || name == "abort_after_commit" || name == "commit_after_commit" {
				p.exchange(processCommand{Message: committedMessage(id, x, msg.Prep, false)})
				phase, second = msg.Abrt, true
				if name == "commit_after_commit" {
					phase = msg.Cmt
				}
			}
			before := name == "prepare_before_commit" || name == "abort_before_commit"
			r := p.hold(processCommand{Message: committedMessage(id, x, phase, second), HoldBeforeCommit: before, HoldSend: !before})
			if before && !r.BeforeCommit {
				t.Fatal("missed precommit boundary")
			}
			if !before && r.Message == nil {
				t.Fatal("missed postcommit send boundary")
			}
			p.kill()
			p = spawnDurableProcess(t, id, dir, true)
			want := int64(13)
			prepared := true
			switch name {
			case "prepare_before_commit":
				want = 10
				prepared = false
			case "abort_after_commit":
				want = 10
				prepared = false
			case "commit_after_commit":
				prepared = false
			case "intra_reply":
				want = 7
				prepared = false
			}
			if got := p.balance(item); got != want {
				t.Fatalf("reopened balance=%d want %d", got, want)
			}
			if (len(p.state.WAL[x.ID]) != 0) != prepared || (len(p.state.Locks) != 0) != prepared {
				t.Fatalf("WAL/locks do not match atomic balance state: %+v", p.state)
			}
			if name == "abort_after_commit" || name == "commit_after_commit" || name == "intra_reply" {
				messages := p.exchange(processCommand{Message: &msg.Message{Kind: msg.Request, Txn: x}})
				found := false
				for _, m := range messages {
					if m.Kind == msg.Reply {
						found = true
						if m.Status != p.state.Done[x.ID].Status {
							t.Fatal("duplicate outcome changed")
						}
					}
				}
				if !found || p.balance(item) != want || p.state.LastExec != 1 {
					t.Fatal("lost reply/dedup state or applied duplicate twice")
				}
			}
		})
	}
}

// Six real processes run both three-replica shards. Only PREPARED delivery is
// withheld before the crash. Recovery uses normal elections, decision inquiry,
// consensus and retries; the test never injects a COMMIT/ABORT after restart.
func TestDurableWholeClusterPreparedRecoveryAfterKill(t *testing.T) {
	dir := t.TempDir()
	nodes := map[string]*subprocessNode{}
	for i := 1; i <= 6; i++ {
		id := msg.NodeID(i)
		nodes[id] = spawnDurableProcess(t, id, dir, false)
	}
	var queue []*msg.Message
	send := func(id string, c processCommand) { queue = append(queue, nodes[id].exchange(c)...) }
	dropPrepared := true
	drain := func() {
		for steps := 0; len(queue) > 0; steps++ {
			if steps > 2000 {
				t.Fatal("protocol delivery did not quiesce")
			}
			m := queue[0]
			queue = queue[1:]
			if dropPrepared && m.Kind == msg.TPCPrepared {
				continue
			}
			if _, ok := nodes[m.To]; ok {
				send(m.To, processCommand{Message: m})
			}
		}
	}
	x := txn("whole-cluster-in-doubt", 1, 11, 3)
	send("n1", processCommand{Message: &msg.Message{Kind: msg.Request, Txn: x}})
	send("n1", processCommand{Tick: true})
	drain()
	send("n4", processCommand{Tick: true})
	drain()
	for id, p := range nodes {
		if !p.state.Prep[x.ID] || len(p.state.WAL[x.ID]) != 1 || p.state.CADone[1] {
			t.Fatalf("%s was not durably prepared before crash", id)
		}
	}
	for _, p := range nodes {
		p.kill()
	}
	for i := 1; i <= 6; i++ {
		id := msg.NodeID(i)
		nodes[id] = spawnDurableProcess(t, id, dir, true)
	}
	dropPrepared = false
	deadline := time.Now().Add(8 * time.Second)
	for {
		for i := 1; i <= 6; i++ {
			send(msg.NodeID(i), processCommand{Tick: true})
			drain()
		}
		finished := true
		for _, p := range nodes {
			finished = finished && p.state.CADone[1]
		}
		if finished {
			break
		}
		if time.Now().After(deadline) {
			for id, p := range nodes {
				t.Logf("%s: %+v", id, p.state)
			}
			t.Fatal("ordinary protocol did not resolve durable prepared state")
		}
		time.Sleep(10 * time.Millisecond)
	}
	status := nodes["n1"].state.Done[x.ID].Status
	if status != msg.StatusSuccess && status != msg.StatusAborted {
		t.Fatalf("unexpected recovered outcome %s", status)
	}
	for id, p := range nodes {
		if len(p.state.WAL) != 0 || len(p.state.Locks) != 0 || p.state.Done[x.ID].Status != status {
			t.Fatalf("%s did not converge on the recovered outcome", id)
		}
		item, want := 1, int64(10)
		if msg.NodeIndex(id) > 3 {
			item = 11
		}
		if status == msg.StatusSuccess {
			want = 7
			if item == 11 {
				want = 13
			}
		}
		if got := p.balance(item); got != want {
			t.Fatalf("%s balance(%d)=%d, want %d for %s", id, item, got, want, status)
		}
	}
	if nodes["n1"].balance(1)+nodes["n4"].balance(11) != 20 {
		t.Fatal("whole-cluster crash changed money")
	}
}
