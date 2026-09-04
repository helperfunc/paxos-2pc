// Package bench is a YCSB-style workload generator for the banking
// application.  It supports the three parameters the project requires:
//
//   - the share of read-only versus read-write transactions,
//   - the share of intra-shard versus cross-shard transfers,
//   - the data distribution: uniform, or zipfian with a skew parameter in
//     [0, 1) that concentrates accesses on a few hot records.
package bench

import (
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
	if theta < 0 {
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
	size       int
}

// New builds a generator.
func New(p Params) *Generator {
	if p.Items <= 0 {
		p.Items = 9000
	}
	if p.Clusters <= 0 {
		p.Clusters = 3
	}
	if p.Amount <= 0 {
		p.Amount = 1
	}
	if p.Seed == 0 {
		p.Seed = 1
	}
	rnd := rand.New(rand.NewSource(p.Seed))
	g := &Generator{p: p, rnd: rnd, size: p.Items / p.Clusters}
	for i := 0; i < p.Clusters; i++ {
		g.perCluster = append(g.perCluster, NewZipf(g.size, p.Skew, rnd))
	}
	return g
}

// item draws an item id from cluster cl (1-based).
func (g *Generator) item(cl int) int {
	off := (cl - 1) * g.size
	return off + g.perCluster[cl-1].Next() + 1
}

// Next produces the next transaction of the workload.
func (g *Generator) Next() Op {
	cl := g.rnd.Intn(g.p.Clusters) + 1
	s := g.item(cl)
	if g.rnd.Intn(100) < g.p.ReadPct {
		return Op{Sender: s, ReadOnly: true}
	}
	cross := g.p.Clusters > 1 && g.rnd.Intn(100) < g.p.CrossPct
	rc := cl
	if cross {
		for rc == cl {
			rc = g.rnd.Intn(g.p.Clusters) + 1
		}
	}
	r := g.item(rc)
	for r == s {
		r = g.item(rc)
	}
	return Op{Sender: s, Receiver: r, Amount: g.p.Amount, Cross: cross}
}

// All materialises the whole workload.
func (g *Generator) All() []Op {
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
