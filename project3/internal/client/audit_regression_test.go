package client_test

import (
	"testing"
	"time"

	"shardbank/internal/client"
	"shardbank/internal/msg"
)

type timeoutRecorder struct {
	cl       *client.Client
	messages []*msg.Message
}

func (s *timeoutRecorder) Send(to string, m *msg.Message) {
	c := *m
	s.messages = append(s.messages, &c)
	if to == "n3" {
		s.cl.Handle(&msg.Message{Kind: msg.Reply, From: to, Txn: m.Txn, Status: msg.StatusSuccess})
	}
}
func (*timeoutRecorder) Addr() string { return "audit" }
func (*timeoutRecorder) Close() error { return nil }

func TestTimedOutTransferBroadcastsSameRequestWithoutLiveNodeKnowledge(t *testing.T) {
	cl := client.New(client.Options{Config: msg.Config{Clusters: 3, PerCluster: 3, Items: 9000,
		Live: map[string]bool{"n1": true}}, Retries: 2, Timeout: 10 * time.Millisecond})
	r := &timeoutRecorder{cl: cl}
	cl.SetTransport(r)
	result := cl.Submit(1, 2, 1, false)
	if !result.Committed() {
		t.Fatalf("retry did not reach the actual leader: %+v", result)
	}
	if len(r.messages) != 4 || r.messages[0].To != "n1" {
		t.Fatalf("initial unicast plus one broadcast expected: %+v", r.messages)
	}
	for i, to := range []string{"n1", "n2", "n3"} {
		if m := r.messages[i+1]; m.To != to || m.Txn.ID != r.messages[0].Txn.ID {
			t.Fatalf("retry changed identity or omitted a cluster node: %+v", m)
		}
	}
}
