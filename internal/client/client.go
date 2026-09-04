// Package client hosts the ten banking clients A..J.
//
// The spec allows the clients to live in one process as long as each of them
// keeps its own timer and its own state, which is what this package does: one
// goroutine and one timer per client, and each client is closed-loop (it waits
// for the reply to its previous request before issuing the next one). Clients
// belonging to different letters run in parallel.
package client

import (
	"sync"
	"time"

	"paxosbank/internal/msg"
)

// Outcome of one submitted transaction.
type Outcome struct {
	Client  string
	Txn     msg.Txn
	TS      int64
	Result  string // msg.ResultSuccess, msg.ResultFailed or NoReply
	Latency time.Duration
	Sends   int // how many times the request was transmitted
}

// NoReply is the recorded result of a transaction the client gave up on.
const NoReply = "no reply"

// SendFunc hands one envelope to a node.
type SendFunc func(node string, e msg.Envelope)

// Config parameterises the client set.
type Config struct {
	Clients  []string // "A".."J"
	Nodes    []string // "n1".."n5"
	Timeout  time.Duration
	MaxSends int // total transmissions before the client gives up
	Send     SendFunc
}

// Set is the collection of ten clients.
type Set struct {
	cfg Config

	mu     sync.Mutex
	ts     int64
	leader string // the node the clients currently believe is the leader

	inbox  map[string]chan msg.Envelope
	queues map[string]chan job
	wg     sync.WaitGroup
	once   sync.Once
}

type job struct {
	txn  msg.Txn
	done chan Outcome
}

// New starts the client goroutines.
func New(cfg Config) *Set {
	if cfg.Timeout == 0 {
		cfg.Timeout = time.Second
	}
	if cfg.MaxSends == 0 {
		cfg.MaxSends = 5 // first send plus four retries
	}
	s := &Set{
		cfg:    cfg,
		leader: "n1", // before any reply is seen, requests go to n1
		inbox:  make(map[string]chan msg.Envelope),
		queues: make(map[string]chan job),
	}
	// Build both maps completely before starting any goroutine, so nothing
	// reads a map that is still being written.
	for _, c := range cfg.Clients {
		s.inbox[c] = make(chan msg.Envelope, 256)
		s.queues[c] = make(chan job, 256)
	}
	for _, c := range cfg.Clients {
		s.wg.Add(1)
		go s.run(c, s.queues[c])
	}
	return s
}

// Deliver routes an inbound reply to the client it belongs to. It satisfies
// transport.Inbox.
func (s *Set) Deliver(e msg.Envelope) {
	if e.Kind != msg.KReply {
		return
	}
	ch, ok := s.inbox[e.Client]
	if !ok {
		return
	}
	select {
	case ch <- e:
	default:
	}
}

// Submit hands a transaction to its sender's client thread. The returned
// channel yields the outcome once the client has a reply or has given up.
func (s *Set) Submit(t msg.Txn) <-chan Outcome {
	done := make(chan Outcome, 1)
	q, ok := s.queues[t.From]
	if !ok {
		done <- Outcome{Client: t.From, Txn: t, Result: "unknown client"}
		return done
	}
	q <- job{txn: t, done: done}
	return done
}

// Leader returns the node the clients currently believe is the leader.
func (s *Set) Leader() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.leader
}

// Close stops the client goroutines.
func (s *Set) Close() {
	s.once.Do(func() {
		for _, q := range s.queues {
			close(q)
		}
		s.wg.Wait()
	})
}

func (s *Set) run(id string, q chan job) {
	defer s.wg.Done()
	for j := range q {
		j.done <- s.execute(id, j.txn)
	}
}

func (s *Set) nextTS() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ts++
	return s.ts
}

func (s *Set) noteLeader(b msg.Ballot) {
	if b.IsZero() {
		return
	}
	s.mu.Lock()
	s.leader = b.LeaderID()
	s.mu.Unlock()
}

// execute drives one request to completion: send to the believed leader, and
// on every timer expiry re-broadcast it to all nodes, until a matching reply
// arrives or the client gives up.
func (s *Set) execute(id string, t msg.Txn) Outcome {
	ts := s.nextTS()
	req := msg.Request{Client: id, TS: ts, Txn: t}
	env := msg.Envelope{Kind: msg.KRequest, From: msg.ClientID, Req: req}
	ch := s.inbox[id]
	start := time.Now()

	// Drop replies left over from an earlier, abandoned request.
	for drained := false; !drained; {
		select {
		case <-ch:
		default:
			drained = true
		}
	}

	for sends := 1; ; sends++ {
		if sends == 1 {
			s.cfg.Send(s.Leader(), env)
		} else {
			// Timer expired: the client does not know who is alive, so it
			// broadcasts the request to every node.
			for _, n := range s.cfg.Nodes {
				s.cfg.Send(n, env)
			}
		}
		timer := time.NewTimer(s.cfg.Timeout)
		got := false
		var result string
	wait:
		for {
			select {
			case rep := <-ch:
				s.noteLeader(rep.Ballot)
				if rep.TS == ts {
					got, result = true, rep.Result
					break wait
				}
				// A stale reply for a request we already gave up on.
			case <-timer.C:
				break wait
			}
		}
		timer.Stop()
		if got {
			return Outcome{Client: id, Txn: t, TS: ts, Result: result,
				Latency: time.Since(start), Sends: sends}
		}
		if sends >= s.cfg.MaxSends {
			return Outcome{Client: id, Txn: t, TS: ts, Result: NoReply,
				Latency: time.Since(start), Sends: sends}
		}
	}
}
