package driver

import (
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"shardbank/internal/client"
	"shardbank/internal/msg"
	"shardbank/internal/reshard"
)

// This transport models acknowledged and negatively acknowledged admin storage
// operations. The real in-process resharding test also exercises the node DBs.
type moveNetwork struct {
	mu      sync.Mutex
	cl      *client.Client
	values  map[string]map[int]int64
	mapping map[string]int
	status  map[string]string
	fault   func(string, *msg.Message, *msg.Message)
}

func (n *moveNetwork) Addr() string { return "" }
func (n *moveNetwork) Close() error { return nil }
func (n *moveNetwork) Send(to string, m *msg.Message) {
	n.mu.Lock()
	defer n.mu.Unlock()
	r := &msg.Message{Kind: msg.AdminReply, From: to, ReqID: m.ReqID, OK: true}
	switch m.Kind {
	case msg.AdminStatus:
		r.Status = n.status[to]
		r.Seq, r.CommitUpto = 5, 5
	case msg.AdminExport:
		for _, item := range m.Items {
			if value, exists := n.values[to][item]; exists {
				r.Items = append(r.Items, item)
				r.Values = append(r.Values, value)
			}
		}
	case msg.AdminImport:
		for i, item := range m.Items {
			n.values[to][item] = m.Values[i]
		}
	case msg.AdminDelete:
		for _, item := range m.Items {
			delete(n.values[to], item)
		}
	case msg.AdminSetMapping:
		n.mapping[to] = m.Config.Overrides[1]
	}
	if n.fault != nil {
		n.fault(to, m, r)
	}
	n.cl.Handle(r)
}

func moveFixture() (*Driver, *moveNetwork) {
	cfg := msg.Config{Clusters: 3, PerCluster: 3, Items: 30, Start: 10}
	cl := client.New(client.Options{Config: cfg, AdminWait: time.Second})
	n := &moveNetwork{cl: cl, values: map[string]map[int]int64{}, mapping: map[string]int{}, status: map[string]string{}}
	for i := 1; i <= 9; i++ {
		id := msg.NodeID(i)
		n.values[id], n.mapping[id], n.status[id] = map[int]int64{}, 1, "ready"
		if i <= 3 {
			n.values[id][1] = 37
		}
	}
	cl.SetTransport(n)
	return New(Options{Client: cl, Out: io.Discard}), n
}

func TestMoveRequiresCompleteActiveConsistentSources(t *testing.T) {
	for _, fail := range []string{"failed", "busy", "missing", "disagree", "behind"} {
		t.Run(fail, func(t *testing.T) {
			d, n := moveFixture()
			switch fail {
			case "failed", "busy":
				n.status["n1"] = fail
			case "missing":
				delete(n.values["n1"], 1)
			case "disagree":
				n.values["n1"][1] = 10
			case "behind":
				n.fault = func(to string, m, r *msg.Message) {
					if to == "n1" && m.Kind == msg.AdminStatus {
						r.Seq, r.CommitUpto = 4, 4
					}
				}
			}
			if err := d.Move([]reshard.Move{{Item: 1, From: 1, To: 2}}); err == nil {
				t.Fatal("unsafe source accepted")
			}
			if n.values["n2"][1] != 37 || len(n.values["n4"]) != 0 || d.cl.ClusterOf(1) != 1 {
				t.Fatal("failed preflight changed data or mapping")
			}
		})
	}
}

func TestMoveVerifiesEveryImportAndRollsBackPartialMapping(t *testing.T) {
	for _, fail := range []string{"negative_import", "corrupt_import", "negative_mapping"} {
		t.Run(fail, func(t *testing.T) {
			d, n := moveFixture()
			n.fault = func(to string, m, r *msg.Message) {
				if to != "n4" {
					return
				}
				switch {
				case fail == "negative_import" && m.Kind == msg.AdminImport:
					r.OK = false
				case fail == "corrupt_import" && m.Kind == msg.AdminImport:
					n.values[to][1]++
				case fail == "negative_mapping" && m.Kind == msg.AdminSetMapping && m.Config.Overrides[1] == 2:
					r.OK = false
				}
			}
			if err := d.Move([]reshard.Move{{Item: 1, From: 1, To: 2}}); err == nil {
				t.Fatal("failed import/mapping accepted")
			}
			for i := 1; i <= 9; i++ {
				id := msg.NodeID(i)
				if n.mapping[id] != 1 {
					t.Fatalf("mapping on %s was not restored", id)
				}
				if i <= 3 && n.values[id][1] != 37 {
					t.Fatalf("source data lost on %s", id)
				}
				if i >= 4 && len(n.values[id]) != 0 {
					t.Fatalf("staged copies not cleaned on %s", id)
				}
			}
		})
	}
}

func TestMoveRetainsBothCopiesWhenMappingRollbackIsUncertain(t *testing.T) {
	d, n := moveFixture()
	n.fault = func(to string, m, r *msg.Message) {
		if m.Kind == msg.AdminSetMapping && to == "n4" {
			r.OK = false
		}
	}
	err := d.Move([]reshard.Move{{Item: 1, From: 1, To: 2}})
	if err == nil || !strings.Contains(err.Error(), "mapping rollback incomplete") {
		t.Fatalf("expected explicit partial failure, got %v", err)
	}
	for i := 1; i <= 6; i++ {
		if n.values[msg.NodeID(i)][1] != 37 {
			t.Fatalf("recovery copy lost on n%d", i)
		}
	}
}

func TestMovePublishesVerifiedCopiesBeforeRemovingSources(t *testing.T) {
	d, n := moveFixture()
	n.fault = func(to string, m, r *msg.Message) {
		if m.Kind != msg.AdminDelete || msg.NodeIndex(to) > 3 {
			return
		}
		for i := 1; i <= 9; i++ {
			if n.mapping[msg.NodeID(i)] != 2 {
				t.Errorf("source deletion preceded mapping acknowledgement")
			}
		}
		for i := 4; i <= 6; i++ {
			if n.values[msg.NodeID(i)][1] != 37 {
				t.Errorf("source deletion preceded complete copies")
			}
		}
	}
	if err := d.Move([]reshard.Move{{Item: 1, From: 1, To: 2}}); err != nil {
		t.Fatal(err)
	}
	if d.cl.ClusterOf(1) != 2 {
		t.Fatal("client mapping not updated")
	}
	for i := 1; i <= 3; i++ {
		if len(n.values[msg.NodeID(i)]) != 0 {
			t.Fatal("source record not removed")
		}
	}
}
