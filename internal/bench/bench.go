// Package bench is a YCSB-style workload generator for the banking
// application.  It supports the three parameters the project requires:
//
//   - the share of read-only versus read-write transactions,
//   - the share of intra-shard versus cross-shard transfers,
//   - the data distribution: uniform, or zipfian with a skew parameter in
//     [0, 1) that concentrates accesses on a few hot records.
package bench

import (
	"fmt"
	"math"
	"math/rand"

	"shardbank/internal/msg"
)

// Params describe one workload.
type Params struct {
	N        int     // number of transactions to generate
	ReadPct  int     // percentage of read-only transactions, 0..100
	CrossPct int     // percentage of transfers that cross shards, 0..100
	Skew     float64 // 0 = uniform, ->1 = heavily skewed (YCSB theta)
	Items    int
	Clusters int
	Amount   int64
	Seed     int64
}

// Op is a generated transaction.
type Op struct {
	Sender   int
	Receiver int
	Amount   int64
	ReadOnly bool
	Cross    bool
}

// Zipf is the YCSB zipfian generator: it draws integers in [0, n) so that the
// probability of item i is proportional to 1/(i+1)^theta.  theta == 0 degrades
// to a uniform distribution.
type Zipf struct {
	n     int
	theta float64
	zetan float64
	alpha float64
	eta   float64
	rnd   *rand.Rand
}

// NewZipf builds a generator over n items with the given skew.
func NewZipf(n int, theta float64, rnd *rand.Rand) *Zipf {
	if n < 1 {
		n = 1
	}
	if theta < 0 || math.IsNaN(theta) {
		theta = 0
	}
	if theta > 0.999 {
		theta = 0.999
	}
	z := &Zipf{n: n, theta: theta, rnd: rnd}
	z.zetan = zeta(n, theta)
	z.alpha = 1 / (1 - theta)
	z2 := zeta(2, theta)
	z.eta = (1 - math.Pow(2.0/float64(n), 1-theta)) / (1 - z2/z.zetan)
	return z
}

func zeta(n int, theta float64) float64 {
	var s float64
	for i := 1; i <= n; i++ {
		s += 1 / math.Pow(float64(i), theta)
	}
	return s
}

// Next draws one value in [0, n).
func (z *Zipf) Next() int {
	if z.n == 1 {
		return 0
	}
	if z.theta == 0 {
		return z.rnd.Intn(z.n)
	}
	u := z.rnd.Float64()
	uz := u * z.zetan
	switch {
	case uz < 1:
		return 0
	case uz < 1+math.Pow(0.5, z.theta):
		return 1
	}
	v := int(float64(z.n) * math.Pow(z.eta*u-z.eta+1, z.alpha))
	if v < 0 {
		v = 0
	}
	if v >= z.n {
		v = z.n - 1
	}
	return v
}

// Generator produces a workload following Params.
type Generator struct {
	p   Params
	rnd *rand.Rand
	// One zipfian stream per cluster so that skew is applied within a shard;
	// this keeps the intra/cross ratio exactly as configured while still
	// creating hot keys.
	perCluster []*Zipf
	first      []int
	shards     []int
	intra      []int
	err        error
}

// New builds a generator. Err reports an impossible or invalid workload;
// Next and All return no work in that case.
func New(p Params) *Generator {
	if p.Items == 0 {
		p.Items = 9000
	}
	if p.Clusters == 0 {
		p.Clusters = 3
	}
	if p.Amount == 0 {
		p.Amount = 1
	}
	if p.Seed == 0 {
		p.Seed = 1
	}
	rnd := rand.New(rand.NewSource(p.Seed))
	g := &Generator{p: p, rnd: rnd}
	if p.Items < 1 || p.Clusters < 1 || p.N < 0 || p.Amount < 1 {
		g.err = fmt.Errorf("benchmark: items, clusters and amount must be positive; transaction count must be nonnegative")
		return g
	}
	if p.ReadPct < 0 || p.ReadPct > 100 || p.CrossPct < 0 || p.CrossPct > 100 ||
		math.IsNaN(p.Skew) || math.IsInf(p.Skew, 0) || p.Skew < 0 || p.Skew >= 1 {
		g.err = fmt.Errorf("benchmark: read and cross percentages must be in [0,100] and skew in [0,1)")
		return g
	}
	sizes := make([]int, p.Clusters)
	g.first = make([]int, p.Clusters)
	for id := 1; id <= p.Items; id++ {
		cl := msg.RangeClusterOf(id, p.Items, p.Clusters) - 1
		if sizes[cl] == 0 {
			g.first[cl] = id
		}
		sizes[cl]++
	}
	for cl, size := range sizes {
		g.perCluster = append(g.perCluster, NewZipf(size, p.Skew, rnd))
		if size > 0 {
			g.shards = append(g.shards, cl+1)
		}
		if size > 1 {
			g.intra = append(g.intra, cl+1)
		}
	}
	if p.ReadPct < 100 && p.CrossPct > 0 && len(g.shards) < 2 {
		g.err = fmt.Errorf("benchmark: cross-shard transfers require two nonempty shards")
	}
	if p.ReadPct < 100 && p.CrossPct < 100 && len(g.intra) == 0 {
		g.err = fmt.Errorf("benchmark: intra-shard transfers require a shard with two distinct items")
	}
	return g
}

// Err reports why this generator cannot produce its requested workload.
func (g *Generator) Err() error { return g.err }

// item draws an item id from cluster cl (1-based).
func (g *Generator) item(cl int) int {
	return g.first[cl-1] + g.perCluster[cl-1].Next()
}

// shard weights every eligible shard by its actual item population. Uniform
// item draws then stay uniform even when shard sizes differ. Skew continues
// to control the Zipf stream within the selected shard.
func (g *Generator) shard(eligible []int, exclude int) int {
	total := 0
	for _, cl := range eligible {
		if cl != exclude {
			total += g.perCluster[cl-1].n
		}
	}
	draw := g.rnd.Intn(total)
	for _, cl := range eligible {
		if cl == exclude {
			continue
		}
		draw -= g.perCluster[cl-1].n
		if draw < 0 {
			return cl
		}
	}
	panic("benchmark: no eligible shard")
}

// Next produces the next transaction of the workload.
func (g *Generator) Next() Op {
	if g.err != nil {
		return Op{}
	}
	if g.rnd.Intn(100) < g.p.ReadPct {
		return Op{Sender: g.item(g.shard(g.shards, 0)), ReadOnly: true}
	}
	cross := g.rnd.Intn(100) < g.p.CrossPct
	eligible := g.intra
	if cross {
		eligible = g.shards
	}
	cl := g.shard(eligible, 0)
	s := g.item(cl)
	rc := cl
	if cross {
		rc = g.shard(g.shards, cl)
	}
	r := g.item(rc)
	for attempts := 0; r == s && attempts < 32; attempts++ {
		r = g.item(rc)
	}
	if r == s {
		// Bound rejection sampling even at extreme skew. The next item is
		// guaranteed to exist in an eligible intra-shard range.
		r = g.first[cl-1] + (s-g.first[cl-1]+1)%g.perCluster[cl-1].n
	}
	return Op{Sender: s, Receiver: r, Amount: g.p.Amount, Cross: cross}
}

// All materialises the whole workload.
func (g *Generator) All() []Op {
	if g.err != nil {
		return nil
	}
	out := make([]Op, 0, g.p.N)
	for i := 0; i < g.p.N; i++ {
		out = append(out, g.Next())
	}
	return out
}

// Describe summarises the generated mix, for the benchmark report.
func Describe(ops []Op, cfg msg.Config) (reads, intra, cross int) {
	for _, o := range ops {
		switch {
		case o.ReadOnly:
			reads++
		case cfg.ClusterOf(o.Sender) == cfg.ClusterOf(o.Receiver):
			intra++
		default:
			cross++
		}
	}
	return
}
