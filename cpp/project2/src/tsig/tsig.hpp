// Shoup's practical threshold RSA signature scheme (Victor Shoup, "Practical
// Threshold Signatures", Eurocrypt 2000) over libtommath, which is what lets a
// collector replace the 2f+1 individual signatures inside a certificate with
// one ordinary RSA signature.
//
// # The scheme
//
// The dealer picks an RSA modulus N = pq from two *safe* primes p = 2p'+1 and
// q = 2q'+1, so that the subgroup Q_N of squares modulo N is cyclic of order
// m = p'q'. It picks the usual public exponent e and the private exponent
// d = e^-1 mod m, and Shamir-shares d over Z_m with a degree t-1 polynomial
//
//     f(X) = d + a_1 X + ... + a_{t-1} X^{t-1}   (mod m),   s_i = f(i).
//
// Party i's signature share on x is
//
//     x_i = x^{2 delta s_i}   where delta = n!,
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
//     lambda_i = delta * prod_{j in S, j != i} (0-j)/(i-j)  is an integer,
//     w        = prod_{i in S} x_i^{2 lambda_i} = x^{4 delta^2 d},
//     so w^e   = x^{4 delta^2} = x^{e'} with e' = 4 delta^2.
//
// Since e is prime and larger than n, gcd(e', e) = 1, so the extended Euclidean
// algorithm gives a e' + b e = 1 and
//
//     y = w^a x^b   satisfies   y^e = x.
//
// y is an ordinary RSA signature: anybody holding only the public key (N, e)
// verifies it with one exponentiation, and it is the same 256 bytes however
// many parties contributed.
//
// # Why the message is squared
//
// The argument above needs x in Q_N, so the message hash is squared before it
// is signed: x = (hash(m) as an integer)^2 mod N. Verification checks
// y^e == x mod N, which is the same test the signer performed, and squaring
// costs one multiplication.
//
// # Security caveat for this simulation
//
// The dealer is *trusted*: it knows d and hands out the shares, exactly as
// Shoup's scheme assumes. Worse, for this project the dealer is deterministic
// and its safe primes are compiled into the binary (see primes.hpp), so that
// all seven replica processes and the driver derive identical keys without a
// key distribution round and without spending minutes each on safe-prime
// search. That is the same simulation shortcut the ed25519 PKI in src/keys
// takes, and it has the same consequence: **this key is public, the scheme as
// deployed here provides no secrecy at all, and nothing in this package should
// be reused outside the simulation.** A real deployment would run a distributed
// key generation protocol, or at least a dealer that is destroyed afterwards,
// and would never ship the modulus's factorisation in its source tree.
#pragma once

#include <cstdint>
#include <expected>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "tsig/bignum.hpp"

namespace tsig {

// kParties and kThreshold are the access structure this project deals: 2f+1 of
// 3f+1, five of seven. They mirror msg::kN and msg::kQuorum and are declared
// here rather than imported because msg carries a Share on the wire and so
// includes this header; msg.hpp pins the two together with a static_assert, so
// they cannot drift apart silently.
inline constexpr int kParties = 7;
inline constexpr int kThreshold = 5;

// kPublicExponent is the RSA public exponent. Shoup's scheme needs it prime and
// larger than the number of parties.
inline constexpr long kPublicExponent = 65537;

// kProofBits is the output length in bits of the hash used inside the
// correctness proof.
inline constexpr int kProofBits = 256;

// Rand is a byte source. The dealer's is deterministic (every process has to
// derive the identical key); the nonce inside a share's correctness proof comes
// from a system source, because a repeated value across two different messages
// would leak the share itself.
class Rand {
 public:
  virtual ~Rand() = default;
  virtual void fill(std::span<std::uint8_t> out) = 0;
};

// det_rand is a deterministic bit source: the project's 32-byte hash in counter
// mode over a fixed label. Every process that deals derives the same key from
// the same label, which is what lets the seven replica processes and the driver
// agree on a threshold key without a distribution round -- the same shortcut,
// and the same caveat, as the ed25519 derivation in src/keys.
std::unique_ptr<Rand> det_rand(std::string label);

// sys_rand is the non-deterministic source used for proof nonces.
Rand& sys_rand();

// Share is one party's signature share together with its correctness proof.
struct Share {
  int index = 0;
  Int xi;
  Int z;
  Int c;
};
using SharePtr = std::shared_ptr<const Share>;

// Group is a dealt threshold key: the public modulus, the verification keys and
// the parties' secret shares. One Group is a "t of n" access structure.
class Group {
 public:
  // deal builds a t-of-n threshold key from the dealer's safe primes. The
  // randomness is drawn from src, which the callers in this project make
  // deterministic so that every process deals the identical key.
  static std::expected<std::unique_ptr<Group>, std::string> deal(const Int& p, const Int& q, long e, int n, int t,
                                                                 Rand& src);

  int threshold() const { return t_; }
  int parties() const { return n_; }
  // sig_size is the length in bytes of a combined signature.
  std::size_t sig_size() const { return static_cast<std::size_t>((mod_.bit_len() + 7) / 8); }

  // sign produces party i's signature share on digest, with the
  // Chaum-Pedersen proof that it was computed with the exponent the
  // verification key commits to.
  std::optional<Share> sign(int i, std::span<const std::uint8_t> digest, Rand& src) const;

  // verify_share checks one share's proof of correctness. A share that fails is
  // the work of a faulty party and can be dropped on its own, which is the
  // whole reason the proof is carried.
  bool verify_share(std::span<const std::uint8_t> digest, const Share& sh) const;

  // combine interpolates t shares into one ordinary RSA signature. Any t of the
  // n shares produce the identical signature; more than t are accepted and the
  // first t distinct indices are used.
  std::optional<std::vector<std::uint8_t>> combine(std::span<const std::uint8_t> digest,
                                                   const std::vector<Share>& shares) const;

  // verify checks a combined signature with the group public key alone. This is
  // ordinary RSA verification -- one exponentiation with the small public
  // exponent -- and it is what makes a threshold certificate cheap to check
  // even though it was expensive to produce.
  bool verify(std::span<const std::uint8_t> digest, std::span<const std::uint8_t> sig) const;

 private:
  Int hash_to_group(std::span<const std::uint8_t> digest) const;
  Int challenge(const Int& vi, const Int& xi2, const Int& vr, const Int& xr, const Int& xt) const;
  Int lagrange(const std::vector<const Share*>& set, int i) const;

  Int mod_;      // N
  Int e_;        // the public exponent
  Int delta_;    // n!
  Int v_;        // the verification base
  Int eprime_;   // 4 delta^2
  Int a_, b_;    // a*eprime + b*e = 1
  std::vector<Int> vs_;      // vs[i] = v^(delta*s_i), indexed 1..n
  std::vector<Int> shares_;  // shares[i] = s_i, indexed 1..n
  int t_ = 0;
  int n_ = 0;
};

// The two keys this project deals.
//
//   - The **quorum** key is kThreshold of kParties. It is the key behind
//     PREPARE and COMMIT certificates: a certificate is exactly the assertion
//     that a quorum voted, and one combined signature says so in constant size.
//
//   - The **full** key is kParties of kParties. It exists for the optimistic
//     fast path, which is only safe if *every* replica prepared. Reusing the
//     quorum key there would be unsound: a combined quorum signature proves
//     five signers and nothing more, so a faulty collector could present one as
//     a "full" certificate and the replicas would skip the commit phase on the
//     strength of a plain quorum. An n-of-n signature cannot be produced at all
//     without every share, which is precisely the statement the fast path has
//     to make. Each replica therefore signs a PREPARE with two shares, one per
//     key, and a COMMIT with the quorum share alone.
//
// Both keys share the modulus and differ in their sharing polynomial, which is
// all the scheme needs: the polynomials are independent, so shares of one are
// useless against the other. Dealing both costs about a second and happens once
// per process, on first use.
std::expected<const Group*, std::string> quorum_key();
std::expected<const Group*, std::string> full_key();

// sign produces party i's share of the given key on digest.
std::optional<Share> sign(const Group& g, int party, std::span<const std::uint8_t> digest);

// corrupt damages a share so that its correctness proof no longer verifies. It
// models the invalid-signature attack in the threshold setting: the share keeps
// the right shape and the right party index, so the failure surfaces where it
// should, at the proof, and the collector can drop that one share rather than
// losing the whole certificate.
Share corrupt(const Share& sh);

// CombineResult is what combine_valid produced: the signature, and how many
// shares it had to throw away to produce it.
struct CombineResult {
  std::vector<std::uint8_t> sig;
  int dropped = 0;
};

// combine_valid combines shares into a signature, and says how many it had to
// throw away to do it.
//
// It combines optimistically first: verifying one share's correctness proof
// costs an exponentiation with a full-width exponent, while verifying the
// *combined* signature costs one exponentiation with the small public exponent
// -- two orders of magnitude less. So the collector tries the shares it has,
// checks the result against the public key, and only when that fails does it
// pay for the proofs, drop the shares that fail them, and try again. In the
// ordinary case, where every share is good, nobody ever verifies a proof; in
// the presence of a sign attacker the proofs are what identify the bad share
// instead of merely condemning the certificate.
std::expected<CombineResult, std::string> combine_valid(const Group& g, std::span<const std::uint8_t> digest,
                                                        const std::vector<Share>& shares);

}  // namespace tsig
