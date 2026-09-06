package driver

import (
	"bytes"
	"strings"
	"testing"

	"pbftbank/internal/client"
	"pbftbank/internal/msg"
	"pbftbank/internal/testcase"
)

// The agreement check compares every replica that may legitimately be compared
// against a reference replica chosen the same way. It used to take the first
// live replica as the reference, which in set 10 is n1 — an in-dark target, and
// therefore excluded from the comparison. Nothing was then compared against
// anything and the report said the replicas agreed however far apart they were.
// These tests pin both halves: the check fires when a comparable replica
// diverges, and set 10 draws its comparison from the replicas that are neither
// Byzantine nor in the dark.

// skewedCluster moves one unit from A to B in the datastore that one replica
// reports. Money is still conserved there, so agreement is the only invariant
// it breaks. From the driver's side this is indistinguishable from a replica
// that executed something the others did not.
type skewedCluster struct {
	Cluster
	node string
}

func (s *skewedCluster) Control(id string, req msg.ControlReq) (msg.ControlResp, error) {
	r, err := s.Cluster.Control(id, req)
	if err != nil || id != s.node || req.Op != msg.OpPrintDB || len(r.Balances) < 2 {
		return r, err
	}
	bal := append([]int(nil), r.Balances...)
	bal[0]--
	bal[1]++
	r.Balances = bal
	return r, nil
}

// runSet10 runs set 10 of the official test file against cl and returns the
// result together with the report the driver printed.
func runSet10(t *testing.T, build func(Cluster) Cluster) (SetResult, string) {
	t.Helper()
	set := loadSet(t, "../../tests/testcases.csv", 10)
	cfg := testTune()
	mem := NewMemCluster(false)
	defer mem.Close()
	var cl Cluster = mem
	if build != nil {
		cl = build(mem)
	}
	hub := client.New(mem.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
	var out bytes.Buffer
	d := New(cfg, cl, hub, &out)
	res, err := d.RunSet(set)
	if err != nil {
		t.Fatalf("set 10: %v", err)
	}
	d.Summary(res)
	return res, out.String()
}

// TestAgreementCheckFires corrupts the datastore of one comparable replica and
// requires the report to say so. Both the reference replica and one of the
// replicas compared against it are tried, because a reference that is never
// compared is exactly the defect.
func TestAgreementCheckFires(t *testing.T) {
	for _, victim := range []string{"n3", "n4"} {
		t.Run(victim, func(t *testing.T) {
			res, out := runSet10(t, func(c Cluster) Cluster {
				return &skewedCluster{Cluster: c, node: victim}
			})
			if res.Consistent {
				t.Errorf("%s holds a different datastore, but the set reports agreement", victim)
			}
			if !res.Conserved {
				t.Errorf("the skew moves a unit rather than creating one; money must still be conserved")
			}
			want := "money conserved on every live replica: true; honest live replicas agree: false"
			if !strings.Contains(out, want) {
				t.Errorf("the report does not contain %q:\n%s", want, out)
			}
		})
	}
}

// TestSet10ComparesTheReplicasThatCanBeCompared pins the comparison set of the
// set the defect hid in: n1 and n2 are the in-dark targets and n7 is the
// Byzantine node keeping them there, so the check must run over n3..n6 with n3
// as the reference.
func TestSet10ComparesTheReplicasThatCanBeCompared(t *testing.T) {
	res, out := runSet10(t, nil)
	want := []string{"n3", "n4", "n5", "n6"}
	if strings.Join(res.Comparable, ",") != strings.Join(want, ",") {
		t.Errorf("the agreement check compared %v, want %v", res.Comparable, want)
	}
	if !res.Consistent || !res.Conserved {
		t.Errorf("set 10 should hold both invariants: conserved=%v consistent=%v (balances %v)",
			res.Conserved, res.Consistent, res.Balances)
	}
	line := "honest live replicas agree: true (4 comparable replicas, reference n3)"
	if !strings.Contains(out, line) {
		t.Errorf("the report does not name the comparison set:\n%s", out)
	}
}

// TestAgreementIsNotClaimedWithoutTwoReplicas covers the other way the check
// can be empty: a set that leaves fewer than two comparable replicas must say
// so rather than report agreement. invariants only reads the set and the
// result, so no cluster is needed.
func TestAgreementIsNotClaimedWithoutTwoReplicas(t *testing.T) {
	s := testcase.Set{
		Number:    99,
		Live:      []string{"n1", "n2", "n3"},
		Byzantine: []string{"n3"},
		Attacks:   msg.AttackSpec{Dark: []string{"n2"}},
	}
	res := SetResult{Set: s, Balances: map[string][]int{
		"n1": fresh, "n2": fresh, "n3": fresh,
	}}
	d := New(DefaultConfig(), nil, nil, nil)
	res.Consistent, res.Conserved, res.Comparable = d.invariants(s, res)
	if got := strings.Join(res.Comparable, ","); got != "n1" {
		t.Fatalf("compared [%s], want only n1: n2 is in the dark and n3 is Byzantine", got)
	}
	if got, want := res.agreement(), "n/a (1 comparable replica)"; got != want {
		t.Errorf("the report line is %q, want %q", got, want)
	}
}
