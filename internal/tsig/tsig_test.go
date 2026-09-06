package tsig

import (
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"math/big"
	"testing"
)

func digestOf(s string) []byte {
	d := sha256.Sum256([]byte(s))
	return d[:]
}

// TestSharesCombineIntoAnOrdinaryRSASignature is the property the whole scheme
// exists for: t of the n parties, acting separately, produce a signature that
// verifies against the group public key with one ordinary RSA exponentiation.
func TestSharesCombineIntoAnOrdinaryRSASignature(t *testing.T) {
	g, err := Quorum()
	if err != nil {
		t.Fatal(err)
	}
	if g.Threshold() != Threshold || g.Parties() != Parties {
		t.Fatalf("the quorum key is %d of %d, want %d of %d",
			g.Threshold(), g.Parties(), Threshold, Parties)
	}
	d := digestOf("prepare|1|7|deadbeef")

	var shares []*Share
	for i := 1; i <= Parties; i++ {
		sh, err := g.Sign(i, d, rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		if !g.VerifyShare(d, sh) {
			t.Fatalf("party %d's own share does not verify", i)
		}
		shares = append(shares, sh)
	}

	sig, err := g.Combine(d, shares[:Threshold])
	if err != nil {
		t.Fatal(err)
	}
	if !g.Verify(d, sig) {
		t.Fatal("the combined signature does not verify")
	}
	if len(sig) != g.SigSize() {
		t.Errorf("the signature is %d bytes, want %d", len(sig), g.SigSize())
	}

	// It really is an RSA signature: y^e mod N is the signed group element, and
	// the public key alone is enough to say so.
	pub := g.Public()
	y := new(big.Int).SetBytes(sig)
	got := new(big.Int).Exp(y, big.NewInt(int64(pub.E)), pub.N)
	want := g.hashToGroup(d)
	if got.Cmp(want) != 0 {
		t.Error("the signature does not satisfy y^e = x under the public key")
	}
	if pub.N.BitLen() < 2040 {
		t.Errorf("the modulus is %d bits, want 2048", pub.N.BitLen())
	}
	var _ *rsa.PublicKey = pub
}

// TestAnySubsetOfTGivesTheSameSignature is the interpolation property: which t
// of the n parties happened to answer must not matter.
func TestAnySubsetOfTGivesTheSameSignature(t *testing.T) {
	g, err := Quorum()
	if err != nil {
		t.Fatal(err)
	}
	d := digestOf("commit|2|9|cafebabe")
	all := make([]*Share, 0, Parties)
	for i := 1; i <= Parties; i++ {
		sh, err := g.Sign(i, d, rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, sh)
	}
	first, err := g.Combine(d, all[:Threshold])
	if err != nil {
		t.Fatal(err)
	}
	// Every 5-subset of the 7, by index.
	n := Parties
	subsets := 0
	for mask := 0; mask < 1<<n; mask++ {
		if popcount(mask) != Threshold {
			continue
		}
		var pick []*Share
		for i := 0; i < n; i++ {
			if mask&(1<<i) != 0 {
				pick = append(pick, all[i])
			}
		}
		sig, err := g.Combine(d, pick)
		if err != nil {
			t.Fatalf("subset %b: %v", mask, err)
		}
		if !g.Verify(d, sig) {
			t.Fatalf("subset %b produced a signature that does not verify", mask)
		}
		if !bytes.Equal(sig, first) {
			t.Fatalf("subset %b produced a different signature", mask)
		}
		subsets++
	}
	if subsets != 21 {
		t.Fatalf("tried %d subsets, want the 21 five-subsets of seven", subsets)
	}
}

func popcount(x int) int {
	n := 0
	for ; x != 0; x &= x - 1 {
		n++
	}
	return n
}

// TestTooFewSharesCannotSign is the threshold itself.
func TestTooFewSharesCannotSign(t *testing.T) {
	g, err := Quorum()
	if err != nil {
		t.Fatal(err)
	}
	d := digestOf("prepare|1|1|abc")
	var shares []*Share
	for i := 1; i < Threshold; i++ { // one short
		sh, err := g.Sign(i, d, rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		shares = append(shares, sh)
	}
	if _, err := g.Combine(d, shares); err == nil {
		t.Fatal("four shares produced a signature under a five-of-seven key")
	}
	// Repeating one party does not make up the numbers either.
	shares = append(shares, shares[0])
	if _, err := g.Combine(d, shares); err == nil {
		t.Fatal("a repeated share was counted twice towards the threshold")
	}
}

// TestACorruptedShareIsRejectedByItsProof is what the Chaum-Pedersen proof is
// carried for: the collector can identify the one bad share and drop it,
// instead of only discovering that the combined signature is wrong.
func TestACorruptedShareIsRejectedByItsProof(t *testing.T) {
	g, err := Quorum()
	if err != nil {
		t.Fatal(err)
	}
	d := digestOf("prepare|1|4|feed")
	good, err := g.Sign(3, d, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	if !g.VerifyShare(d, good) {
		t.Fatal("a correct share was rejected")
	}
	if g.VerifyShare(d, Corrupt(good)) {
		t.Fatal("a corrupted share passed its own correctness proof")
	}
	// A share of the right shape produced with somebody else's key is caught
	// too: the proof is bound to the verification key of the index it claims.
	other, err := g.Sign(4, d, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	impostor := &Share{Index: 3, Xi: other.Xi, Z: other.Z, C: other.C}
	if g.VerifyShare(d, impostor) {
		t.Fatal("a share signed by party 4 verified as party 3's")
	}
	// And a share for a different message does not verify against this one.
	if g.VerifyShare(digestOf("prepare|1|5|feed"), good) {
		t.Fatal("a share verified against the wrong message")
	}
}

// TestOneBadShareAmongTheQuorumIsFoundAndDropped is the collector's fallback
// path in miniature: combining blindly fails, verifying the proofs finds the
// culprit, and the remaining shares still make a signature.
func TestOneBadShareAmongTheQuorumIsFoundAndDropped(t *testing.T) {
	g, err := Quorum()
	if err != nil {
		t.Fatal(err)
	}
	d := digestOf("prepare|1|11|beef")
	var shares []*Share
	for i := 1; i <= Parties; i++ {
		sh, err := g.Sign(i, d, rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		if i == 2 {
			sh = Corrupt(sh)
		}
		shares = append(shares, sh)
	}
	// Blind combination of the first five includes the bad one.
	if sig, err := g.Combine(d, shares[:Threshold]); err == nil && g.Verify(d, sig) {
		t.Fatal("a signature built from a corrupted share verified")
	}
	// Filtering by proof leaves six good shares, which combine correctly.
	var good []*Share
	for _, sh := range shares {
		if g.VerifyShare(d, sh) {
			good = append(good, sh)
		}
	}
	if len(good) != Parties-1 {
		t.Fatalf("%d shares survived verification, want %d", len(good), Parties-1)
	}
	sig, err := g.Combine(d, good)
	if err != nil {
		t.Fatal(err)
	}
	if !g.Verify(d, sig) {
		t.Fatal("the signature built from the surviving shares does not verify")
	}
}

// TestTheFullKeyNeedsEveryParty is the reason the fast path gets its own key.
func TestTheFullKeyNeedsEveryParty(t *testing.T) {
	g, err := Full()
	if err != nil {
		t.Fatal(err)
	}
	if g.Threshold() != Parties {
		t.Fatalf("the full key is %d of %d, want %d of %d", g.Threshold(), g.Parties(), Parties, Parties)
	}
	d := digestOf("prepare|1|3|1234")
	var shares []*Share
	for i := 1; i <= Parties; i++ {
		sh, err := g.Sign(i, d, rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		shares = append(shares, sh)
	}
	if _, err := g.Combine(d, shares[:Parties-1]); err == nil {
		t.Fatal("six shares produced a signature under a seven-of-seven key")
	}
	sig, err := g.Combine(d, shares)
	if err != nil {
		t.Fatal(err)
	}
	if !g.Verify(d, sig) {
		t.Fatal("the full signature does not verify")
	}
	// The two keys share a modulus but not a sharing polynomial, so a quorum
	// signature is not a full one.
	qg, err := Quorum()
	if err != nil {
		t.Fatal(err)
	}
	qsig, err := qg.Combine(d, shares[:Threshold]) // wrong shares for this key
	if err == nil && g.Verify(d, qsig) {
		t.Fatal("a quorum signature verified as a full one")
	}
}

// TestTheDealerIsDeterministic records the simulation shortcut: every process
// deals the identical key, which is what removes the key-distribution round.
func TestTheDealerIsDeterministic(t *testing.T) {
	p, _ := new(big.Int).SetString(dealerPHex, 16)
	q, _ := new(big.Int).SetString(dealerQHex, 16)
	a, err := Deal(p, q, PublicExponent, Parties, Threshold, newDetRand("pbftbank:tsig:quorum"))
	if err != nil {
		t.Fatal(err)
	}
	b, err := Deal(p, q, PublicExponent, Parties, Threshold, newDetRand("pbftbank:tsig:quorum"))
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= Parties; i++ {
		if a.shares[i].Cmp(b.shares[i]) != 0 {
			t.Fatalf("two deals gave party %d different shares", i)
		}
	}
	live, err := Quorum()
	if err != nil {
		t.Fatal(err)
	}
	if live.N.Cmp(a.N) != 0 {
		t.Fatal("the package-level key is not the one the label deals")
	}
}

// TestTheCompiledInPrimesAreSafePrimes checks the assumption the scheme rests
// on. Without p = 2p'+1 the subgroup of squares is not cyclic of order p'q' and
// the interpolation argument does not hold.
func TestTheCompiledInPrimesAreSafePrimes(t *testing.T) {
	for name, hex := range map[string]string{"p": dealerPHex, "q": dealerQHex} {
		v, ok := new(big.Int).SetString(hex, 16)
		if !ok {
			t.Fatalf("%s does not parse", name)
		}
		if v.BitLen() != 1024 {
			t.Errorf("%s is %d bits, want 1024", name, v.BitLen())
		}
		if !v.ProbablyPrime(32) {
			t.Errorf("%s is not prime", name)
		}
		half := new(big.Int).Rsh(new(big.Int).Sub(v, big.NewInt(1)), 1)
		if !half.ProbablyPrime(32) {
			t.Errorf("(%s-1)/2 is not prime, so %s is not a safe prime", name, name)
		}
	}
}
