package driver

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"paxosbank/internal/msg"
	"paxosbank/internal/testcase"
	"paxosbank/internal/transport"
)

// This scripted control endpoint isolates the driver's error handling. Client
// replies are immediate; offline_queries_test.go exercises real replica state.
type controlCluster struct {
	Cluster
	mu           sync.Mutex
	states       map[string]msg.NodeStatus
	inbox        transport.Inbox
	failLive     func(string, bool) error
	applyOnError bool
	beginErr     error
	statusErr    map[string]error
	calls        []string
	requests     []msg.Request
}

func newControlCluster() *controlCluster {
	c := &controlCluster{states: map[string]msg.NodeStatus{}, statusErr: map[string]error{}}
	for _, id := range c.Nodes() {
		c.states[id] = msg.NodeStatus{ID: id, Live: true, IsLeader: id == "n1",
			Ballot: msg.Ballot{Round: 1, Node: 1}, Balances: map[string]int{"A": 10, "B": 10}}
	}
	return c
}

func (c *controlCluster) Nodes() []string                { return []string{"n1", "n2", "n3", "n4", "n5"} }
func (c *controlCluster) setInbox(in transport.Inbox)    { c.inbox = in }
func (c *controlCluster) BeginSet(_ string, _ int) error { return c.beginErr }
func (c *controlCluster) SetLive(id string, live bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, fmt.Sprintf("%s=%t", id, live))
	var err error
	if c.failLive != nil {
		err = c.failLive(id, live)
	}
	if err == nil || c.applyOnError {
		st := c.states[id]
		st.Live = live
		if !live {
			st.IsLeader = false
		}
		c.states[id] = st
		if id == "n1" && !live {
			// A new leader may already exist when a failed LF reply is retried.
			next := c.states["n2"]
			next.IsLeader = true
			next.Ballot = msg.Ballot{Round: 2, Node: 2}
			c.states["n2"] = next
		}
	}
	return err
}
func (c *controlCluster) Status(id string) (msg.NodeStatus, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.states[id], c.statusErr[id]
}
func (c *controlCluster) Log(string) ([]msg.LogLine, error)                  { return nil, nil }
func (c *controlCluster) SeqStatus(string, int) (string, error)              { return "X", nil }
func (c *controlCluster) Views(string) ([]msg.ViewRecord, error)             { return nil, nil }
func (c *controlCluster) Checkpoints(string) ([]msg.CheckpointRecord, error) { return nil, nil }
func (c *controlCluster) Send(_ string, e msg.Envelope) {
	c.mu.Lock()
	c.requests = append(c.requests, e.Req)
	in := c.inbox
	c.mu.Unlock()
	in.Deliver(msg.Envelope{Kind: msg.KReply, Ballot: msg.Ballot{Round: 2, Node: 2},
		Client: e.Req.Client, TS: e.Req.TS, Result: msg.ResultSuccess})
}

func controlRunner(t *testing.T, c *controlCluster, sets []testcase.Set, auto bool) (*Runner, *bytes.Buffer) {
	t.Helper()
	out := &bytes.Buffer{}
	r := NewRunner(Options{Cluster: c, Clients: []string{"A", "B"}, Sets: sets,
		Auto: auto, Out: out, ClientTimeout: time.Second, MaxSends: 1,
		SettleAfterLive: time.Nanosecond, ConvergeTimeout: time.Nanosecond})
	t.Cleanup(r.Close)
	return r, out
}

func controlSet(number int, live []string) testcase.Set {
	return testcase.Set{Number: number, LiveNodes: live,
		Steps: []testcase.Step{{Txn: msg.Txn{From: "A", To: "B", Amt: 1}}}}
}

func TestControlFailureStopsAutomaticRunBeforeTransactions(t *testing.T) {
	for _, action := range []string{"begin", "disconnect", "reconnect"} {
		for _, applied := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/applied=%t", action, applied), func(t *testing.T) {
				c := newControlCluster()
				failure := errors.New("control reply failed")
				wanted := []string{"n1", "n2"}
				if action == "begin" {
					c.beginErr = failure
				} else {
					if action == "reconnect" {
						wanted = c.Nodes()
						st := c.states["n3"]
						st.Live = false
						c.states["n3"] = st
					}
					c.applyOnError = applied
					c.failLive = func(id string, live bool) error {
						if id == "n3" && live == (action == "reconnect") {
							return failure
						}
						return nil
					}
				}
				r, out := controlRunner(t, c, []testcase.Set{controlSet(5, wanted), controlSet(6, c.Nodes())}, true)
				if err := r.Run(strings.NewReader("")); !errors.Is(err, failure) || !strings.Contains(err.Error(), action) {
					t.Fatalf("error = %v, want contextual %s failure", err, action)
				}
				if len(c.requests) != 0 || len(r.Outcomes()) != 0 {
					t.Fatal("transactions were submitted after failed setup")
				}
				if strings.Contains(out.String(), "All ") || strings.Contains(out.String(), "SET 6") || len(r.report) != 0 {
					t.Fatalf("failed run was reported complete: %s", out.String())
				}
				out.Reset()
				r.PrintDB(false)
				st, _ := c.Status("n3")
				if got := strings.Contains(out.String(), "n3*"); got != !st.Live {
					t.Fatalf("offline marker = %v, actual live = %v: %s", got, st.Live, out.String())
				}
			})
		}
	}
}

func TestLFControlFailureResumesWithoutRepeatingTransactionsOrChangingTarget(t *testing.T) {
	for _, applied := range []bool{false, true} {
		t.Run(fmt.Sprintf("applied=%t", applied), func(t *testing.T) {
			c := newControlCluster()
			failure := errors.New("lost LF reply")
			failed := false
			c.applyOnError = applied
			c.failLive = func(id string, live bool) error {
				if id == "n1" && !live && !failed {
					failed = true
					return failure
				}
				return nil
			}
			s := controlSet(6, c.Nodes())
			s.Steps = append(s.Steps, testcase.Step{FailLead: true}, testcase.Step{Txn: msg.Txn{From: "B", To: "A", Amt: 2}})
			r, out := controlRunner(t, c, nil, true)
			if err := r.RunSet(s); !errors.Is(err, failure) {
				t.Fatalf("error = %v", err)
			}
			if len(c.requests) != 1 || len(r.Outcomes()) != 1 || len(r.report) != 0 {
				t.Fatalf("wrong progress after LF failure: %d requests, %d outcomes", len(c.requests), len(r.Outcomes()))
			}
			if strings.Contains(out.String(), "LF: failed") {
				t.Fatal("failed LF reported as successful")
			}
			callsBeforeBench := len(c.calls)
			if _, err := r.Bench(BenchOptions{Accounts: 2, Ops: 1}); err == nil || !strings.Contains(err.Error(), "unfinished") {
				t.Fatalf("benchmark was allowed to change a paused case's topology: %v", err)
			}
			if len(c.calls) != callsBeforeBench || len(c.requests) != 1 {
				t.Fatal("benchmark touched the paused case")
			}
			if err := r.RunSet(controlSet(7, c.Nodes())); err == nil {
				t.Fatal("a different set silently discarded the paused case")
			}
			if err := r.RunSet(s); err != nil {
				t.Fatal(err)
			}
			if len(c.requests) != 2 || len(r.Outcomes()) != 2 || c.requests[0].Txn.From != "A" || c.requests[1].Txn.From != "B" {
				t.Fatalf("replayed or lost transactions: %+v", c.requests)
			}
			var disconnects []string
			for _, call := range c.calls {
				if strings.HasSuffix(call, "=false") {
					disconnects = append(disconnects, call)
				}
			}
			if strings.Join(disconnects, ",") != "n1=false,n1=false" {
				t.Fatalf("LF changed target on retry: %v", disconnects)
			}
		})
	}
}

func TestControlFailureLeavesInteractiveQueriesAndRetryAvailable(t *testing.T) {
	c := newControlCluster()
	failed := false
	c.failLive = func(id string, live bool) error {
		if id == "n3" && !live && !failed {
			failed = true
			return errors.New("disconnect failed")
		}
		return nil
	}
	r, out := controlRunner(t, c, []testcase.Set{controlSet(5, []string{"n1", "n2"})}, false)
	commands := "next\nprintdb\nprintlog n3\nprintstatus 1\nnext\nquit\n"
	if err := r.Run(strings.NewReader(commands)); err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{"run: set 5: disconnect n3", "-- PrintDB --", "-- PrintLog n3 -- (live=true", "n3:X"} {
		if !strings.Contains(out.String(), expected) {
			t.Fatalf("missing %q: %s", expected, out.String())
		}
	}
	if len(c.requests) != 1 || len(r.report) == 0 {
		t.Fatal("next did not retry and complete the same case")
	}
}

func TestBenchmarkStopsOnReconnectFailure(t *testing.T) {
	c := newControlCluster()
	failure := errors.New("reconnect failed")
	c.failLive = func(id string, _ bool) error {
		if id == "n3" {
			return failure
		}
		return nil
	}
	r, out := controlRunner(t, c, nil, true)
	res, err := r.Bench(BenchOptions{Accounts: 2, Ops: 1})
	if !errors.Is(err, failure) || res.Ops != 0 || len(c.requests) != 0 || strings.Contains(out.String(), "funding") {
		t.Fatalf("benchmark continued after failure: result=%+v err=%v", res, err)
	}
}

func TestSkippingFailedLFDiscardsResumeState(t *testing.T) {
	c := newControlCluster()
	c.failLive = func(id string, live bool) error {
		if id == "n1" && !live {
			return errors.New("LF failed")
		}
		return nil
	}
	s := controlSet(6, c.Nodes())
	s.Steps = append(s.Steps, testcase.Step{FailLead: true})
	r, _ := controlRunner(t, c, []testcase.Set{s}, false)
	if err := r.Run(strings.NewReader("next\nskip\nquit\n")); err != nil {
		t.Fatal(err)
	}
	if r.runningSet || r.lfTarget != "" {
		t.Fatal("skip kept the failed LF pending")
	}
	if _, err := r.Bench(BenchOptions{Accounts: 2, Ops: 1}); err != nil {
		t.Fatalf("benchmark after explicit skip: %v", err)
	}
}

func TestUnavailableStatusIsNotReportedAsOfflineOrNoLeader(t *testing.T) {
	c := newControlCluster()
	failure := errors.New("status unreachable")
	c.statusErr["n3"] = failure
	unconfirmed := c.states["n3"]
	unconfirmed.Checkpoint = 7
	c.states["n3"] = unconfirmed
	r, out := controlRunner(t, c, nil, true)
	r.PrintDB(false)
	r.PrintLog("n3")
	r.PrintStatusAll()
	if strings.Contains(out.String(), "n3*") || strings.Contains(out.String(), "live=false") || !strings.Contains(out.String(), "status unavailable") {
		t.Fatalf("invented node status: %s", out.String())
	}
	if strings.Contains(out.String(), "checkpointed through") || strings.Contains(out.String(), "no instances yet") {
		t.Fatalf("used metadata from a failed status query: %s", out.String())
	}
	if err := r.failLeader(); !errors.Is(err, failure) {
		t.Fatalf("LF ignored status failure: %v", err)
	}
	if len(c.calls) != 0 {
		t.Fatal("LF changed topology with unknown node status")
	}
}
