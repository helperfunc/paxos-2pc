package msg

import "testing"

func TestRangeMappingThreeClusters(t *testing.T) {
	cfg := Config{Clusters: 3, PerCluster: 3, Items: 9000}
	cases := map[int]int{1: 1, 3000: 1, 3001: 2, 4001: 2, 6000: 2, 6001: 3, 9000: 3}
	for id, want := range cases {
		if got := cfg.ClusterOf(id); got != want {
			t.Errorf("ClusterOf(%d) = %d, want %d", id, got, want)
		}
	}
}

func TestRangeMappingFiveClusters(t *testing.T) {
	cfg := Config{Clusters: 5, PerCluster: 5, Items: 9000}
	cases := map[int]int{1: 1, 1800: 1, 1801: 2, 3600: 2, 3601: 3, 5400: 3, 5401: 4, 7200: 4, 7201: 5, 9000: 5}
	for id, want := range cases {
		if got := cfg.ClusterOf(id); got != want {
			t.Errorf("ClusterOf(%d) = %d, want %d", id, got, want)
		}
	}
}

func TestOverridesWin(t *testing.T) {
	cfg := Config{Clusters: 3, PerCluster: 3, Items: 9000, Overrides: map[int]int{3001: 1}}
	if got := cfg.ClusterOf(3001); got != 1 {
		t.Errorf("relocated item should follow the override, got c%d", got)
	}
	if got := cfg.ClusterOf(3002); got != 2 {
		t.Errorf("neighbouring item must keep the range mapping, got c%d", got)
	}
}

func TestNodesOf(t *testing.T) {
	got := NodesOf(2, 3)
	want := []string{"n4", "n5", "n6"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("NodesOf(2,3) = %v, want %v", got, want)
		}
	}
	if g := NodesOf(3, 5); g[0] != "n11" || g[4] != "n15" {
		t.Errorf("NodesOf(3,5) = %v", g)
	}
	if ClusterOfNode(11, 5) != 3 {
		t.Errorf("n11 should be in c3 for M=5")
	}
	if ClusterOfNode(4, 3) != 2 {
		t.Errorf("n4 should be in c2 for M=3")
	}
}

func TestNodeIDRoundTrip(t *testing.T) {
	for i := 1; i <= 25; i++ {
		if NodeIndex(NodeID(i)) != i {
			t.Fatalf("round trip failed for %d", i)
		}
	}
	if NodeIndex("x9") != 0 || NodeIndex("n") != 0 || NodeIndex("nx") != 0 {
		t.Error("malformed node ids should parse to 0")
	}
}

func TestBallotOrder(t *testing.T) {
	a := Ballot{Round: 1, Node: 4}
	b := Ballot{Round: 1, Node: 5}
	c := Ballot{Round: 2, Node: 1}
	if !a.Less(b) || !b.Less(c) || a.Less(a) {
		t.Errorf("ballot ordering is wrong")
	}
	if !(Ballot{}).Zero() || (Ballot{Round: 1}).Zero() {
		t.Errorf("Zero is wrong")
	}
}

func TestPhaseSequencing(t *testing.T) {
	if !Noop.Sequenced() || !Intra.Sequenced() || !Prep.Sequenced() {
		t.Error("no-op, intra and prepare entries must execute in sequence order")
	}
	if Cmt.Sequenced() || Abrt.Sequenced() {
		t.Error("second-round entries must not be sequenced")
	}
	if Prep.String() != "P" || Cmt.String() != "C" || Abrt.String() != "A" {
		t.Error("phase names must match the specification")
	}
}
