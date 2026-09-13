// Package reshard computes a better item-to-cluster mapping from a
// transaction history.
//
// The history is modelled as a hypergraph: every data item touched by a
// transaction is a vertex, and every transaction is a hyperedge over the items
// it accesses.  A hyperedge is "cut" when its vertices do not all live in the
// same cluster, which is exactly the condition that forces the expensive
// two-phase commit path.  The partitioner therefore minimises the number of
// cut hyperedges subject to a balance constraint on the shard sizes, using
// Fiduccia-Mattheyses style passes of greedy single-vertex moves: in each pass
// every vertex is considered in turn and moved to the cluster that removes the
// most cut edges, provided the destination shard stays within the tolerance.
// Passes repeat until no move improves the cut.
package reshard

import (
	"sort"
)

// Hypergraph is the input to the partitioner.
type Hypergraph struct {
	Edges   [][]int     // each edge lists the item ids it touches
	Part    map[int]int // current cluster (1-based) of every touched item
	K       int         // number of clusters
	Tol     float64     // allowed overshoot of the average shard size, e.g. 0.1
	Passes  int         // refinement passes (default 8)
	Weights []int       // optional per-edge weight, defaults to 1

	// Sizes is the number of data items each cluster currently holds,
	// including the items no transaction touched.  The balance constraint is
	// applied to these full shard sizes: relocating a handful of hot records
	// must not be blocked just because the touched vertices happen to be
	// concentrated in one shard.  When it is nil the constraint falls back to
	// the number of touched vertices per cluster.
	Sizes []int
}

// Move records the relocation of one item.
type Move struct {
	Item int
	From int
	To   int
}

// Build turns a list of transactions into a hypergraph.  Single-item
// transactions (read-only requests) carry no locality information between
// clusters and are dropped.
func Build(txns [][]int, part map[int]int, k int) Hypergraph {
	h := Hypergraph{Part: map[int]int{}, K: k, Tol: 0.1, Passes: 8}
	for _, t := range txns {
		uniq := dedup(t)
		if len(uniq) < 2 {
			continue
		}
		h.Edges = append(h.Edges, uniq)
		for _, v := range uniq {
			if _, ok := h.Part[v]; !ok {
				h.Part[v] = part[v]
			}
		}
	}
	return h
}

func dedup(in []int) []int {
	if len(in) == 0 {
		return nil
	}
	s := append([]int(nil), in...)
	sort.Ints(s)
	out := s[:1]
	for _, v := range s[1:] {
		if v != out[len(out)-1] && v > 0 {
			out = append(out, v)
		}
	}
	if out[0] <= 0 {
		out = out[1:]
	}
	return out
}

type state struct {
	h        Hypergraph
	part     map[int]int
	counts   []map[int]int // per edge: cluster -> number of its vertices there
	incident map[int][]int // vertex -> edge indices
	sizes    []int         // per cluster: number of touched vertices
	cap      int
	weights  []int
}

func newState(h Hypergraph) *state {
	if h.Passes <= 0 {
		h.Passes = 8
	}
	if h.Tol <= 0 {
		h.Tol = 0.1
	}
	s := &state{h: h, part: map[int]int{}, incident: map[int][]int{}, sizes: make([]int, h.K+1)}
	for v, p := range h.Part {
		if p < 1 || p > h.K {
			p = 1
		}
		s.part[v] = p
	}
	total := 0
	if len(h.Sizes) >= h.K {
		for i := 0; i < h.K; i++ {
			s.sizes[i+1] = h.Sizes[i]
			total += h.Sizes[i]
		}
	} else {
		for _, p := range s.part {
			s.sizes[p]++
		}
		total = len(s.part)
	}
	s.counts = make([]map[int]int, len(h.Edges))
	s.weights = make([]int, len(h.Edges))
	for i, e := range h.Edges {
		m := map[int]int{}
		for _, v := range e {
			m[s.part[v]]++
			s.incident[v] = append(s.incident[v], i)
		}
		s.counts[i] = m
		s.weights[i] = 1
		if i < len(h.Weights) {
			s.weights[i] = h.Weights[i]
		}
	}
	avg := (total + h.K - 1) / h.K
	s.cap = int(float64(avg) * (1 + h.Tol))
	if s.cap < avg {
		s.cap = avg
	}
	return s
}

// cut reports the total weight of hyperedges spanning more than one cluster.
func (s *state) cut() int {
	total := 0
	for i, m := range s.counts {
		parts := 0
		for _, c := range m {
			if c > 0 {
				parts++
			}
		}
		if parts > 1 {
			total += s.weights[i]
		}
	}
	return total
}

func spans(m map[int]int) bool {
	parts := 0
	for _, c := range m {
		if c > 0 {
			parts++
			if parts > 1 {
				return true
			}
		}
	}
	return false
}

// gain reports how much the cut shrinks when vertex v moves to cluster to.
func (s *state) gain(v, to int) int {
	from := s.part[v]
	if from == to {
		return 0
	}
	g := 0
	for _, ei := range s.incident[v] {
		m := s.counts[ei]
		before := spans(m)
		m[from]--
		m[to]++
		after := spans(m)
		m[from]++
		m[to]--
		if before && !after {
			g += s.weights[ei]
		} else if !before && after {
			g -= s.weights[ei]
		}
	}
	return g
}

func (s *state) move(v, to int) {
	from := s.part[v]
	for _, ei := range s.incident[v] {
		m := s.counts[ei]
		m[from]--
		if m[from] == 0 {
			delete(m, from)
		}
		m[to]++
	}
	s.part[v] = to
	s.sizes[from]--
	s.sizes[to]++
}

// Partition refines the current mapping and returns the new assignment for
// every touched item.
func Partition(h Hypergraph) map[int]int {
	s := newState(h)
	verts := make([]int, 0, len(s.part))
	for v := range s.part {
		verts = append(verts, v)
	}
	sort.Ints(verts) // deterministic output
	for pass := 0; pass < h.Passes; pass++ {
		moved := 0
		for _, v := range verts {
			bestGain, bestTo := 0, 0
			for to := 1; to <= h.K; to++ {
				if to == s.part[v] || s.sizes[to] >= s.cap {
					continue
				}
				if g := s.gain(v, to); g > bestGain {
					bestGain, bestTo = g, to
				}
			}
			if bestTo != 0 {
				s.move(v, bestTo)
				moved++
			}
		}
		if moved == 0 {
			break
		}
	}
	out := make(map[int]int, len(s.part))
	for v, p := range s.part {
		out[v] = p
	}
	return out
}

// Cut reports the number of cut hyperedges under the given assignment.
func Cut(h Hypergraph, part map[int]int) int {
	c := h
	c.Part = part
	return newState(c).cut()
}

// Diff lists the relocations between two assignments, sorted by item id.
func Diff(old, new map[int]int) []Move {
	var out []Move
	for v, p := range new {
		if o, ok := old[v]; ok && o != p {
			out = append(out, Move{Item: v, From: o, To: p})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Item < out[j].Item })
	return out
}
