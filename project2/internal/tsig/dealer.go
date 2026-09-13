package tsig

import (
	"crypto/rand"
	"fmt"
	"math/big"
	"sync"
)

// Parties and Threshold are the access structure this project deals: 2f+1 of
// 3f+1, five of seven. They mirror msg.N and msg.Quorum and are duplicated
// rather than imported because internal/msg carries a Share on the wire and so
// imports this package; internal/msg pins the two together with a compile-time
// assertion, so they cannot drift apart silently.
const (
	Parties   = 7
	Threshold = 5
)

// PublicExponent is the RSA public exponent. Shoup's scheme needs it prime and
// larger than the number of parties.
const PublicExponent = 65537

// The two keys this project deals.
//
//   - The **quorum** key is Threshold of Parties. It is the key behind PREPARE
//     and COMMIT certificates: a certificate is exactly the assertion that a
//     quorum voted, and one combined signature says so in constant size.
//
//   - The **full** key is Parties of Parties. It exists for the optimistic fast
//     path, which is only safe if *every* replica prepared. Reusing the quorum
//     key there would be unsound: a combined quorum signature proves five
//     signers and nothing more, so a faulty collector could present one as a
//     "full" certificate and the replicas would skip the commit phase on the
//     strength of a plain quorum. An n-of-n signature cannot be produced at all
//     without every share, which is precisely the statement the fast path has to
//     make. Each replica therefore signs a PREPARE with two shares, one per key,
//     and a COMMIT with the quorum share alone.
//
// The two keys differ only in their sharing polynomial. They share the modulus
// *and* the public exponent, so they have the identical public key, and an RSA
// signature is the unique e'th root of the padded message in Q_N: a combined
// signature under one key is bit for bit the combined signature under the other
// over the same message. Having independent polynomials does not help, because
// verification never sees a polynomial.
//
// That is why the separation the fast path needs is made at the *message*, not
// at the key: the full key signs msg.AllPreparedStatement and the quorum key
// signs msg.PreparedStatement, so a collector holding only a quorum of shares
// can produce a signature over the prepare statement and nothing else, which is
// not what a full certificate is checked against. Giving the two keys different
// moduli would work as well and cost a second safe-prime pair; the distinct
// statement costs nothing and also survives a dealer that reuses a modulus.
var (
	dealt     sync.Once
	quorumGrp *Group
	fullGrp   *Group
	dealErr   error
)

func deal() {
	p, ok := new(big.Int).SetString(dealerPHex, 16)
	if !ok {
		dealErr = fmt.Errorf("tsig: the compiled-in prime p does not parse")
		return
	}
	q, ok := new(big.Int).SetString(dealerQHex, 16)
	if !ok {
		dealErr = fmt.Errorf("tsig: the compiled-in prime q does not parse")
		return
	}
	quorumGrp, dealErr = Deal(p, q, PublicExponent, Parties, Threshold, newDetRand("pbftbank:tsig:quorum"))
	if dealErr != nil {
		return
	}
	fullGrp, dealErr = Deal(p, q, PublicExponent, Parties, Parties, newDetRand("pbftbank:tsig:full"))
}

// Quorum returns the Threshold-of-Parties key.
func Quorum() (*Group, error) {
	dealt.Do(deal)
	return quorumGrp, dealErr
}

// Full returns the Parties-of-Parties key used by the fast path.
func Full() (*Group, error) {
	dealt.Do(deal)
	return fullGrp, dealErr
}

// Sign produces party i's share of the given key on digest. The nonce inside
// the correctness proof comes from crypto/rand rather than from the
// deterministic dealer stream: repeating it across two different messages would
// leak the share itself.
func Sign(g *Group, party int, digest []byte) (*Share, error) {
	return g.Sign(party, digest, rand.Reader)
}

// Corrupt damages a share so that its correctness proof no longer verifies. It
// models the invalid-signature attack in the threshold setting: the share keeps
// the right shape and the right party index, so the failure surfaces where it
// should, at the proof, and the collector can drop that one share rather than
// losing the whole certificate.
func Corrupt(sh *Share) *Share {
	if sh == nil {
		return nil
	}
	bad := &Share{
		Index: sh.Index,
		Xi:    new(big.Int).Set(sh.Xi),
		Z:     new(big.Int).Set(sh.Z),
		C:     new(big.Int).Set(sh.C),
	}
	bad.Xi.Xor(bad.Xi, one)
	return bad
}

// CombineValid combines shares into a signature, and says how many it had to
// throw away to do it.
//
// It combines optimistically first: verifying one share's correctness proof
// costs an exponentiation with a full-width exponent, while verifying the
// *combined* signature costs one exponentiation with the small public exponent
// -- two hundred times less. So the collector tries the shares it has, checks
// the result against the public key, and only when that fails does it pay for
// the proofs, drop the shares that fail them, and try again. In the ordinary
// case, where every share is good, nobody ever verifies a proof; in the
// presence of a sign attacker the proofs are what identify the bad share
// instead of merely condemning the certificate.
func CombineValid(g *Group, digest []byte, shares []*Share) (sig []byte, dropped int, err error) {
	if sig, err := g.Combine(digest, shares); err == nil && g.Verify(digest, sig) {
		return sig, 0, nil
	}
	good := make([]*Share, 0, len(shares))
	for _, sh := range shares {
		if g.VerifyShare(digest, sh) {
			good = append(good, sh)
		}
	}
	dropped = len(shares) - len(good)
	sig, err = g.Combine(digest, good)
	if err != nil {
		return nil, dropped, err
	}
	if !g.Verify(digest, sig) {
		return nil, dropped, fmt.Errorf("tsig: the combined signature does not verify")
	}
	return sig, dropped, nil
}
