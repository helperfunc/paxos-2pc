package bench

import (
	"math"
	"testing"

	"shardbank/internal/msg"
)

func TestGeneratorUsesRemainderAndOnlyValidShardPairs(t *testing.T) {
	for _, items := range []int{1, 3, 5, 10, 13} {
		for _, clusters := range []int{1, 3, 5} {
			for _, cross := range []int{0, 100} {
				for _, read := range []int{0, 100} {
					g := New(Params{N: 1000, Items: items, Clusters: clusters, CrossPct: cross, ReadPct: read, Skew: .9, Seed: 21})
					if g.Err() != nil {
						continue // the impossible mixes have their own assertions below
					}
					cfg := msg.Config{Items: items, Clusters: clusters}
					for _, op := range g.All() {
						if op.Sender < 1 || op.Sender > items {
							t.Fatalf("items=%d clusters=%d invalid sender: %+v", items, clusters, op)
						}
						if !op.ReadOnly && (op.Receiver < 1 || op.Receiver > items || op.Sender == op.Receiver ||
							op.Cross != (cfg.ClusterOf(op.Sender) != cfg.ClusterOf(op.Receiver))) {
							t.Fatalf("items=%d clusters=%d invalid transfer: %+v", items, clusters, op)
						}
					}
				}
			}
		}
	}
	g := New(Params{N: 3000, Items: 10, Clusters: 3, ReadPct: 100, Seed: 5})
	seenLast := false
	for _, op := range g.All() {
		seenLast = seenLast || op.Sender == 10
	}
	if !seenLast {
		t.Fatal("the last shard's remainder item was never generated")
	}
}

func TestGeneratorRejectsImpossibleWorkloads(t *testing.T) {
	for _, p := range []Params{
		{Items: 3, Clusters: 3},
		{Items: 1, Clusters: 3, CrossPct: 100},
		{Items: 8, Clusters: 1, CrossPct: 1},
		{Items: -1}, {Clusters: -1}, {N: -1}, {Amount: -1},
		{ReadPct: 101}, {CrossPct: -1}, {Skew: math.NaN()}, {Skew: 1},
	} {
		g := New(p)
		if g.Err() == nil || g.All() != nil || g.Next() != (Op{}) {
			t.Fatalf("invalid workload should fail before generating: %+v", p)
		}
	}
	for _, p := range []Params{
		{N: 100, Items: 1, Clusters: 3, ReadPct: 100},
		{N: 100, Items: 3, Clusters: 3, CrossPct: 100},
		{N: 100, Items: 5, Clusters: 3},
	} {
		g := New(p)
		if g.Err() != nil || len(g.All()) != p.N {
			t.Fatalf("possible workload rejected: %+v: %v", p, g.Err())
		}
	}
}

func TestGeneratorUniformUsesItemPopulationNotShardCount(t *testing.T) {
	for _, mode := range []string{"read", "intra", "cross"} {
		t.Run(mode, func(t *testing.T) {
			p := Params{N: 100000, Items: 10, Clusters: 3, Seed: 71}
			if mode == "read" {
				p.ReadPct = 100
			}
			if mode == "cross" {
				p.CrossPct = 100
			}
			g := New(p)
			firstSix, fromFirst, toLast := 0, 0, 0
			for _, op := range g.All() {
				if op.Sender <= 6 {
					firstSix++
				}
				if mode == "cross" && op.Sender <= 3 {
					fromFirst++
					if op.Receiver >= 7 {
						toLast++
					}
				}
			}
			// Uniform item sampling allocates 6/10, not 2/3, to the first
			// two shards. A fixed seed and a wide 1% margin avoid timing noise.
			if firstSix < 59000 || firstSix > 61000 {
				t.Fatalf("%s: first six records received %d/100000 draws, want about 60000", mode, firstSix)
			}
			if mode == "cross" && (toLast*100 < fromFirst*55 || toLast*100 > fromFirst*59) {
				t.Fatalf("cross destinations from c1: %d/%d reached four-item c3, want about 4/7", toLast, fromFirst)
			}
		})
	}
}
