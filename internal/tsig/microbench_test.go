package tsig

import (
	"crypto/rand"
	"testing"
)

// The per-operation costs of the scheme. They are what decides how it is used:
// producing a share is two hundred times more expensive than verifying the
// combined signature, which is why the collector combines optimistically and
// only verifies the correctness proofs when that fails, and why the README
// reports an order of magnitude of throughput as the price of a constant-size
// certificate.
//
//	go test -run XXX -bench . -benchtime 30x ./internal/tsig/

func BenchmarkSignShare(b *testing.B) {
	g, _ := Quorum()
	d := digestOf("x")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = g.Sign(1, d, rand.Reader)
	}
}

func BenchmarkVerifyShare(b *testing.B) {
	g, _ := Quorum()
	d := digestOf("x")
	sh, _ := g.Sign(1, d, rand.Reader)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		g.VerifyShare(d, sh)
	}
}

func BenchmarkCombine(b *testing.B) {
	g, _ := Quorum()
	d := digestOf("x")
	var shares []*Share
	for i := 1; i <= 5; i++ {
		sh, _ := g.Sign(i, d, rand.Reader)
		shares = append(shares, sh)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = g.Combine(d, shares)
	}
}

func BenchmarkVerifySignature(b *testing.B) {
	g, _ := Quorum()
	d := digestOf("x")
	var shares []*Share
	for i := 1; i <= 5; i++ {
		sh, _ := g.Sign(i, d, rand.Reader)
		shares = append(shares, sh)
	}
	sig, _ := g.Combine(d, shares)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		g.Verify(d, sig)
	}
}
