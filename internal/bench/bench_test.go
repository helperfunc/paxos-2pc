package bench

import (
	"math/rand"
	"testing"

	"shardbank/internal/msg"
)

func TestZipfUniformWhenSkewIsZero(t *testing.T) {
	z := NewZipf(100, 0, rand.New(rand.NewSource(7)))
	counts := make([]int, 100)
	const n = 100000
	for i := 0; i < n; i++ {
		counts[z.Next()]++
	}
	// With theta == 0 every key should get roughly n/100 draws.
	for i, c := range counts {
		if c < 700 || c > 1300 {
			t.Fatalf("key %d drawn %d times, expected about 1000 (not uniform)", i, c)
		}
	}
}

func TestZipfConcentratesOnHotKeys(t *testing.T) {
	z := NewZipf(1000, 0.99, rand.New(rand.NewSource(7)))
	counts := make([]int, 1000)
	const n = 100000
	for i := 0; i < n; i++ {
		counts[z.Next()]++
	}
	hot := 0
	for i := 0; i < 10; i++ {
		hot += counts[i]
	}
	if hot < n/4 {
		t.Fatalf("the 10 hottest of 1000 keys got only %d of %d draws; skew is not working", hot, n)
	}
	if counts[0] <= counts[999] {
		t.Fatalf("key 0 should be hotter than key 999 (%d vs %d)", counts[0], counts[999])
	}
}

func TestZipfStaysInRange(t *testing.T) {
	for _, theta := range []float64{0, 0.5, 0.9, 0.99, 1.5} {
		z := NewZipf(37, theta, rand.New(rand.NewSource(3)))
		for i := 0; i < 5000; i++ {
			v := z.Next()
			if v < 0 || v >= 37 {
				t.Fatalf("theta %v produced %d, out of range", theta, v)
			}
		}
	}
}

func TestGeneratorHonoursTheMix(t *testing.T) {
	cfg := msg.Config{Clusters: 3, PerCluster: 3, Items: 9000}
	g := New(Params{N: 4000, ReadPct: 25, CrossPct: 40, Skew: 0, Items: 9000, Clusters: 3, Seed: 11})
	ops := g.All()
	reads, intra, cross := Describe(ops, cfg)
	if reads+intra+cross != 4000 {
		t.Fatalf("counts do not add up: %d %d %d", reads, intra, cross)
	}
	if reads < 850 || reads > 1150 {
		t.Errorf("read share %d/4000, expected about 25%%", reads)
	}
	// 40% of the 75% read-write share should be cross-shard: about 1200.
	if cross < 1000 || cross > 1400 {
		t.Errorf("cross-shard share %d/4000, expected about 30%% of the total", cross)
	}
	for _, o := range ops {
		if o.ReadOnly {
			continue
		}
		if o.Sender == o.Receiver {
			t.Fatalf("a transfer must have two distinct records: %+v", o)
		}
		sameShard := cfg.ClusterOf(o.Sender) == cfg.ClusterOf(o.Receiver)
		if sameShard == o.Cross {
			t.Fatalf("op %+v is labelled cross=%v but the shards say otherwise", o, o.Cross)
		}
	}
}

func TestGeneratorSkewCreatesHotKeys(t *testing.T) {
	g := New(Params{N: 20000, Skew: 0.99, Items: 9000, Clusters: 3, Seed: 5})
	counts := map[int]int{}
	for _, o := range g.All() {
		counts[o.Sender]++
	}
	if len(counts) > 6000 {
		t.Errorf("a skewed workload touched %d distinct senders; it should concentrate", len(counts))
	}
	max := 0
	for _, c := range counts {
		if c > max {
			max = c
		}
	}
	if max < 200 {
		t.Errorf("the hottest key was used only %d times; skew is too weak", max)
	}
}
