package reshard

import "testing"

// TestObviousMove builds a hypergraph where one vertex clearly belongs in the
// other part: items 1, 2 and 3 live in c1 and all three trade with item 10,
// which sits in c2.  Moving 10 into c1 removes every cut edge.
func TestObviousMove(t *testing.T) {
	edges := [][]int{{1, 10}, {2, 10}, {3, 10}, {1, 2}}
	part := map[int]int{1: 1, 2: 1, 3: 1, 10: 2}
	h := Build(edges, part, 2)
	h.Sizes = []int{3000, 3000}
	if got := Cut(h, h.Part); got != 3 {
		t.Fatalf("the starting cut should be 3, got %d", got)
	}
	next := Partition(h)
	if got := Cut(h, next); got != 0 {
		t.Fatalf("the refined cut should be 0, got %d", got)
	}
	moves := Diff(h.Part, next)
	if len(moves) != 1 || moves[0].Item != 10 || moves[0].From != 2 || moves[0].To != 1 {
		t.Fatalf("expected exactly (10, c2, c1), got %+v", moves)
	}
}

func TestNoMoveWhenAlreadyOptimal(t *testing.T) {
	edges := [][]int{{1, 2}, {2, 3}, {10, 11}}
	part := map[int]int{1: 1, 2: 1, 3: 1, 10: 2, 11: 2}
	h := Build(edges, part, 2)
	h.Sizes = []int{3000, 3000}
	if got := Cut(h, h.Part); got != 0 {
		t.Fatalf("nothing should be cut, got %d", got)
	}
	if moves := Diff(h.Part, Partition(h)); len(moves) != 0 {
		t.Fatalf("no move was needed, got %+v", moves)
	}
}

func TestBalanceConstraintBlocksAMove(t *testing.T) {
	// Items 1 and 2 live in c1 and item 3 in c2; all three trade with each
	// other.  The only move that reduces the cut is 3 -> c1, and c1 is already
	// far above the balance tolerance, so the mapping must be left alone.
	edges := [][]int{{1, 2}, {1, 3}, {2, 3}}
	part := map[int]int{1: 1, 2: 1, 3: 2}

	tight := Build(edges, part, 2)
	tight.Sizes = []int{5000, 1000}
	tight.Tol = 0.1
	if moves := Diff(tight.Part, Partition(tight)); len(moves) != 0 {
		t.Fatalf("the balance constraint should have blocked every move, got %+v", moves)
	}

	// With balanced shards the same graph does get improved.
	loose := Build(edges, part, 2)
	loose.Sizes = []int{3000, 3000}
	loose.Tol = 0.1
	moves := Diff(loose.Part, Partition(loose))
	if len(moves) != 1 || moves[0].Item != 3 || moves[0].To != 1 {
		t.Fatalf("expected (3, c2, c1), got %+v", moves)
	}
}

func TestReadOnlyEdgesAreIgnored(t *testing.T) {
	h := Build([][]int{{5}, {5, 6}, {7}}, map[int]int{5: 1, 6: 2, 7: 3}, 3)
	if len(h.Edges) != 1 {
		t.Fatalf("single-vertex hyperedges must be dropped, got %d edges", len(h.Edges))
	}
	if _, ok := h.Part[7]; ok {
		t.Error("an item only touched by a read-only request must not become a vertex")
	}
}

func TestPartitionIsDeterministic(t *testing.T) {
	edges := [][]int{{1, 10}, {2, 10}, {3, 11}, {4, 11}, {10, 11}}
	part := map[int]int{1: 1, 2: 1, 3: 1, 4: 1, 10: 2, 11: 2}
	h := Build(edges, part, 2)
	h.Sizes = []int{3000, 3000}
	first := Partition(h)
	for i := 0; i < 20; i++ {
		next := Partition(h)
		for k, v := range first {
			if next[k] != v {
				t.Fatalf("run %d disagreed on item %d: %d vs %d", i, k, next[k], v)
			}
		}
	}
}

func TestThreeWayReduction(t *testing.T) {
	// A workload where c3's records mostly trade with c1's.
	var edges [][]int
	part := map[int]int{}
	for i := 1; i <= 20; i++ {
		part[i] = 1
	}
	for i := 6001; i <= 6005; i++ {
		part[i] = 3
		for j := 1; j <= 4; j++ {
			edges = append(edges, []int{j, i})
		}
	}
	h := Build(edges, part, 3)
	h.Sizes = []int{3000, 3000, 3000}
	before := Cut(h, h.Part)
	next := Partition(h)
	after := Cut(h, next)
	if after >= before {
		t.Fatalf("the partitioner did not reduce the cut: %d -> %d", before, after)
	}
	if after != 0 {
		t.Errorf("expected every hyperedge to become local, cut is %d", after)
	}
}
