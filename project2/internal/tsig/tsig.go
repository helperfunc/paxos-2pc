// Package tsig implements Shoup's practical threshold RSA signature scheme
// (Victor Shoup, "Practical Threshold Signatures", Eurocrypt 2000) over
// math/big, which is what lets a collector replace the 2f+1 individual
// signatures inside a certificate with one ordinary RSA signature.
//
// # The scheme
//
// The dealer picks an RSA modulus N = pq from two *safe* primes p = 2p'+1 and
// q = 2q'+1, so that the subgroup Q_N of squares modulo N is cyclic of order
// m = p'q'. It picks the usual public exponent e and the private exponent
// d = e^-1 mod m, and Shamir-shares d over Z_m with a degree t-1 polynomial
//
//	f(X) = d + a_1 X + ... + a_{t-1} X^{t-1}   (mod m),   s_i = f(i).
//
// Party i's signature share on x is
//
//	x_i = x^{2 delta s_i}   where delta = n!,
//
// and the dealer also publishes verification keys v and v_i = v^{delta s_i},
// against which a share carries a non-interactive Chaum-Pedersen proof that
// log_{x^{4delta}}(x_i^2) equals log_v(v_i) -- that is, that the share was
// produced with the same exponent the verification key commits to. That proof
// is what lets a *single bad share* be identified and dropped, which is exactly
// what the sign attacker of set 7 produces.
//
// Combining t valid shares uses Lagrange interpolation in the exponent. The
// interpolation coefficients are rational, so Shoup multiplies them by
// delta = n! to make them integers:
//
//	lambda_i = delta * prod_{j in S, j != i} (0-j)/(i-j)  is an integer,
//	w        = prod_{i in S} x_i^{2 lambda_i} = x^{4 delta^2 d},
//	so w^e   = x^{4 delta^2} = x^{e'} with e' = 4 delta^2.
//
// Since e is prime and larger than n, gcd(e', e) = 1, so the extended Euclidean
// algorithm gives a e' + b e = 1 and
//
//	y = w^a x^b   satisfies   y^e = x.
//
// y is an ordinary RSA signature: anybody holding only the public key (N, e)
// verifies it with one exponentiation, and it is the same 256 bytes however
// many parties contributed.
//
// # Why the message is squared
//
// The argument above needs x in Q_N, so the message hash is squared before it
// is signed: x = (SHA-256(m) as an integer)^2 mod N. Verification checks
// y^e == x mod N, which is the same test the signer performed, and squaring
// costs one multiplication.
//
// # Security caveat for this simulation
//
// The dealer is *trusted*: it knows d and hands out the shares, exactly as
// Shoup's scheme assumes. Worse, for this project the dealer is deterministic
// and its safe primes are compiled into the binary (see primes.go), so that all
// seven replica processes and the driver derive identical keys without a key
// distribution round and without spending a minute each on safe-prime search.
// That is the same simulation shortcut the ed25519 PKI in internal/keys takes,
// and it has the same consequence: **this key is public, the scheme as deployed
// here provides no secrecy at all, and nothing in this package should be reused
// outside the simulation.** A real deployment would run a distributed key
// generation protocol, or at least a dealer that is destroyed afterwards, and
// would never ship the modulus's factorisation in its source tree.
package tsig

import (
	"crypto/rsa"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/big"
)

// L1 is the output length in bits of the hash used inside the correctness
// proof.
const L1 = 256

var (
	one  = big.NewInt(1)
	two  = big.NewInt(2)
	four = big.NewInt(4)
)

// Group is a dealt threshold key: the public modulus, the verification keys and
// the parties' secret shares. One Group is a "t of n" access structure.
type Group struct {
	N     *big.Int
	E     *big.Int
	t     int
	n     int
	delta *big.Int // n!
	// v and vs are the verification keys: vs[i] = v^(delta*s_i) for party i,
	// indexed 1..n (vs[0] is unused).
	v  *big.Int
	vs []*big.Int
	// shares[i] is party i's secret share s_i, indexed 1..n.
	shares []*big.Int
	// eprime is 4*delta^2, and a, b satisfy a*eprime + b*E = 1.
	eprime *big.Int
	a, b   *big.Int
}

// Threshold reports how many shares a signature needs.
func (g *Group) Threshold() int { return g.t }

// Parties reports how many shares were dealt.
func (g *Group) Parties() int { return g.n }

// Public returns the group's public key. A combined signature verifies against
// it like any other RSA signature.
func (g *Group) Public() *rsa.PublicKey {
	return &rsa.PublicKey{N: new(big.Int).Set(g.N), E: int(g.E.Int64())}
}

// SigSize is the length in bytes of a combined signature.
func (g *Group) SigSize() int { return (g.N.BitLen() + 7) / 8 }

// Deal builds a t-of-n threshold key from the dealer's RSA key. The randomness
// is drawn from src, which the callers in this project make deterministic so
// that every process deals the identical key.
func Deal(p, q *big.Int, e int64, n, t int, src io.Reader) (*Group, error) {
	if t < 1 || t > n || n < 1 {
		return nil, fmt.Errorf("tsig: bad access structure %d of %d", t, n)
	}
	N := new(big.Int).Mul(p, q)
	// p = 2p'+1, q = 2q'+1, so m = p'q' = ((p-1)/2)((q-1)/2).
	pp := new(big.Int).Rsh(new(big.Int).Sub(p, one), 1)
	qq := new(big.Int).Rsh(new(big.Int).Sub(q, one), 1)
	m := new(big.Int).Mul(pp, qq)
	E := big.NewInt(e)
	if !E.ProbablyPrime(20) {
		return nil, errors.New("tsig: the public exponent must be prime")
	}
	if E.Cmp(big.NewInt(int64(n))) <= 0 {
		return nil, errors.New("tsig: the public exponent must exceed the number of parties")
	}
	d := new(big.Int).ModInverse(E, m)
	if d == nil {
		return nil, errors.New("tsig: the public exponent is not invertible modulo p'q'")
	}

	g := &Group{N: N, E: E, t: t, n: n}
	g.delta = factorial(n)

	// The sharing polynomial: f(0) = d, the rest uniform over Z_m.
	coeffs := make([]*big.Int, t)
	coeffs[0] = d
	for i := 1; i < t; i++ {
		coeffs[i] = randInt(src, m)
	}
	g.shares = make([]*big.Int, n+1)
	for i := 1; i <= n; i++ {
		g.shares[i] = polyEval(coeffs, big.NewInt(int64(i)), m)
	}

	// The verification base is a square, so it lies in Q_N.
	r := randInt(src, N)
	g.v = new(big.Int).Mod(new(big.Int).Mul(r, r), N)
	g.vs = make([]*big.Int, n+1)
	for i := 1; i <= n; i++ {
		exp := new(big.Int).Mul(g.delta, g.shares[i])
		g.vs[i] = new(big.Int).Exp(g.v, exp, N)
	}

	// e' = 4*delta^2, and the Bezout coefficients that turn w^e = x^{e'} into a
	// signature.
	g.eprime = new(big.Int).Mul(big.NewInt(4), new(big.Int).Mul(g.delta, g.delta))
	gcd := new(big.Int)
	g.a, g.b = new(big.Int), new(big.Int)
	gcd.GCD(g.a, g.b, g.eprime, E)
	if gcd.Cmp(one) != 0 {
		return nil, fmt.Errorf("tsig: gcd(4*delta^2, e) = %s, want 1", gcd)
	}
	return g, nil
}

func factorial(n int) *big.Int {
	f := big.NewInt(1)
	for i := 2; i <= n; i++ {
		f.Mul(f, big.NewInt(int64(i)))
	}
	return f
}

func polyEval(coeffs []*big.Int, x, mod *big.Int) *big.Int {
	acc := new(big.Int)
	for i := len(coeffs) - 1; i >= 0; i-- {
		acc.Mul(acc, x)
		acc.Add(acc, coeffs[i])
		acc.Mod(acc, mod)
	}
	return acc
}

// hashToGroup turns a message digest into the group element that gets signed:
// the hash read as an integer and squared, so that it lies in Q_N.
func (g *Group) hashToGroup(digest []byte) *big.Int {
	h := new(big.Int).SetBytes(digest)
	h.Mod(h, g.N)
	return h.Mul(h, h).Mod(h, g.N)
}

// Share is one party's signature share together with its correctness proof.
// It is a plain struct so that gob can carry it inside a protocol message.
type Share struct {
	Index int
	Xi    *big.Int
	Z     *big.Int
	C     *big.Int
}

// Sign produces party i's signature share on digest, with the Chaum-Pedersen
// proof that it was computed with the exponent the verification key commits to.
func (g *Group) Sign(i int, digest []byte, src io.Reader) (*Share, error) {
	if i < 1 || i > g.n {
		return nil, fmt.Errorf("tsig: no party %d", i)
	}
	x := g.hashToGroup(digest)
	// The exponent the proof is about is delta*s_i, which is what both the
	// verification key and the squared share are raised to:
	//
	//	v_i    = v^{delta s_i}
	//	x_i^2  = x^{4 delta s_i} = (x^4)^{delta s_i}
	//
	// so the two bases are v and x~ = x^4 and the common exponent is delta*s_i.
	ds := new(big.Int).Mul(g.delta, g.shares[i])

	// x_i = x^{2 delta s_i}
	xi := new(big.Int).Exp(x, new(big.Int).Mul(two, ds), g.N)
	xt := new(big.Int).Exp(x, four, g.N)
	xi2 := new(big.Int).Exp(xi, two, g.N)

	// r is uniform over [0, 2^{L(N)+2*L1}), which is what hides delta*s_i in z.
	r := randBits(src, g.N.BitLen()+2*L1)
	vr := new(big.Int).Exp(g.v, r, g.N)
	xr := new(big.Int).Exp(xt, r, g.N)

	c := g.challenge(g.vs[i], xi2, vr, xr, xt)
	z := new(big.Int).Add(new(big.Int).Mul(ds, c), r)
	return &Share{Index: i, Xi: xi, Z: z, C: c}, nil
}

// challenge is the proof's Fiat-Shamir hash. Every element is length-prefixed
// so that no two different tuples hash the same way.
func (g *Group) challenge(vi, xi2, vr, xr, xt *big.Int) *big.Int {
	h := sha256.New()
	for _, e := range []*big.Int{g.v, xt, vi, xi2, vr, xr} {
		b := e.Bytes()
		var l [4]byte
		binary.BigEndian.PutUint32(l[:], uint32(len(b)))
		h.Write(l[:])
		h.Write(b)
	}
	return new(big.Int).SetBytes(h.Sum(nil))
}

// VerifyShare checks one share's proof of correctness. A share that fails is
// the work of a faulty party and can be dropped on its own, which is the whole
// reason the proof is carried.
func (g *Group) VerifyShare(digest []byte, sh *Share) bool {
	if sh == nil || sh.Index < 1 || sh.Index > g.n || sh.Xi == nil || sh.Z == nil || sh.C == nil {
		return false
	}
	if sh.Xi.Sign() < 0 || sh.Xi.Cmp(g.N) >= 0 || sh.Z.Sign() < 0 {
		return false
	}
	x := g.hashToGroup(digest)
	xt := new(big.Int).Exp(x, four, g.N)
	xi2 := new(big.Int).Exp(sh.Xi, two, g.N)

	// v' = v^z * v_i^-c and x' = x~^z * (x_i^2)^-c must reproduce the challenge.
	viInv := new(big.Int).ModInverse(g.vs[sh.Index], g.N)
	if viInv == nil {
		return false
	}
	xi2Inv := new(big.Int).ModInverse(xi2, g.N)
	if xi2Inv == nil {
		return false
	}
	vr := new(big.Int).Mod(new(big.Int).Mul(
		new(big.Int).Exp(g.v, sh.Z, g.N),
		new(big.Int).Exp(viInv, sh.C, g.N)), g.N)
	xr := new(big.Int).Mod(new(big.Int).Mul(
		new(big.Int).Exp(xt, sh.Z, g.N),
		new(big.Int).Exp(xi2Inv, sh.C, g.N)), g.N)
	return g.challenge(g.vs[sh.Index], xi2, vr, xr, xt).Cmp(sh.C) == 0
}

// Combine interpolates t shares into one ordinary RSA signature. Any t of the n
// shares produce the identical signature; more than t are accepted and the
// first t distinct indices are used.
func (g *Group) Combine(digest []byte, shares []*Share) ([]byte, error) {
	seen := map[int]bool{}
	var use []*Share
	for _, sh := range shares {
		if sh == nil || sh.Index < 1 || sh.Index > g.n || seen[sh.Index] {
			continue
		}
		seen[sh.Index] = true
		use = append(use, sh)
		if len(use) == g.t {
			break
		}
	}
	if len(use) < g.t {
		return nil, fmt.Errorf("tsig: %d shares, need %d", len(use), g.t)
	}
	x := g.hashToGroup(digest)

	w := big.NewInt(1)
	for _, sh := range use {
		lambda := g.lagrange(use, sh.Index)
		exp := new(big.Int).Mul(two, lambda)
		term := expSigned(sh.Xi, exp, g.N)
		if term == nil {
			return nil, errors.New("tsig: a share is not invertible modulo N")
		}
		w.Mul(w, term).Mod(w, g.N)
	}
	// y = w^a * x^b, with a*e' + b*e = 1.
	wa := expSigned(w, g.a, g.N)
	xb := expSigned(x, g.b, g.N)
	if wa == nil || xb == nil {
		return nil, errors.New("tsig: cannot invert while combining")
	}
	y := new(big.Int).Mod(new(big.Int).Mul(wa, xb), g.N)

	out := make([]byte, g.SigSize())
	y.FillBytes(out)
	return out, nil
}

// lagrange is delta * prod_{j != i} (0-j)/(i-j) over the chosen set, which the
// delta factor makes an integer.
func (g *Group) lagrange(set []*Share, i int) *big.Int {
	num := big.NewInt(1)
	den := big.NewInt(1)
	for _, sh := range set {
		j := sh.Index
		if j == i {
			continue
		}
		num.Mul(num, big.NewInt(int64(-j)))
		den.Mul(den, big.NewInt(int64(i-j)))
	}
	out := new(big.Int).Mul(g.delta, num)
	return out.Quo(out, den)
}

// expSigned computes base^exp mod n for a possibly negative exponent.
func expSigned(base, exp, n *big.Int) *big.Int {
	if exp.Sign() >= 0 {
		return new(big.Int).Exp(base, exp, n)
	}
	inv := new(big.Int).ModInverse(base, n)
	if inv == nil {
		return nil
	}
	return new(big.Int).Exp(inv, new(big.Int).Neg(exp), n)
}

// Verify checks a combined signature with the group public key alone. This is
// ordinary RSA verification -- one exponentiation with the small public
// exponent -- and it is what makes a threshold certificate cheap to check even
// though it was expensive to produce.
func (g *Group) Verify(digest, sig []byte) bool {
	if len(sig) != g.SigSize() {
		return false
	}
	y := new(big.Int).SetBytes(sig)
	if y.Sign() < 0 || y.Cmp(g.N) >= 0 {
		return false
	}
	got := new(big.Int).Exp(y, g.E, g.N)
	return got.Cmp(g.hashToGroup(digest)) == 0
}
