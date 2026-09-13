// Shoup's threshold RSA scheme on its own, before any of it reaches the
// protocol: shares combine into an ordinary RSA signature, any t of the n give
// the same one, fewer than t give none, a corrupted share is caught by its own
// correctness proof and dropped rather than condemning the certificate, and the
// n-of-n key really does need every party.
//
// The four timings at the end are what decide the design of the collector: a
// share costs two orders of magnitude more than verifying the combined
// signature, which is why the collector combines optimistically and only pays
// for the proofs when the result does not verify -- and why a constant-size
// certificate costs an order of magnitude of throughput.
#include "doctest.h"

#include <chrono>
#include <string>
#include <vector>

#include "common/hash.hpp"
#include "tsig/primes.hpp"
#include "tsig/tsig.hpp"

TEST_SUITE("tsig") {

namespace {

using Clock = std::chrono::steady_clock;

std::vector<std::uint8_t> digest_of(const std::string& s) {
  const auto h = common::hash32(s);
  return std::vector<std::uint8_t>(h.begin(), h.end());
}

// shares_from produces the named parties' shares of one digest.
std::vector<tsig::Share> shares_from(const tsig::Group* g, const std::vector<int>& parties,
                                     const std::vector<std::uint8_t>& digest) {
  std::vector<tsig::Share> out;
  for (int i : parties) {
    auto sh = tsig::sign(*g, i, digest);
    REQUIRE(sh.has_value());
    out.push_back(std::move(*sh));
  }
  return out;
}

double ms_since(Clock::time_point t0, int n) {
  const auto d = std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - t0);
  return static_cast<double>(d.count()) / 1000.0 / n;
}

}  // namespace

TEST_CASE("shares combine into an ordinary RSA signature") {
  auto g = tsig::quorum_key();
  REQUIRE_MESSAGE(g.has_value(), g.error());
  const auto d = digest_of("prepared for seq 1");

  const auto shares = shares_from(*g, {1, 2, 3, 4, 5}, d);
  for (const auto& sh : shares) {
    CAPTURE(sh.index);
    CHECK_MESSAGE((*g)->verify_share(d, sh), "a share made by the dealer's own key fails its correctness proof");
  }
  const auto sig = (*g)->combine(d, shares);
  REQUIRE_MESSAGE(sig.has_value(), "a quorum of good shares did not combine");
  CHECK(sig->size() == (*g)->sig_size());
  CHECK_MESSAGE((*g)->verify(d, *sig), "the combined signature does not verify against the group public key");
  // It is a signature over *this* digest and no other.
  CHECK_FALSE((*g)->verify(digest_of("prepared for seq 2"), *sig));
}

TEST_CASE("any subset of t gives the same signature") {
  auto g = tsig::quorum_key();
  REQUIRE(g.has_value());
  const auto d = digest_of("committed for seq 4");

  const auto first = (*g)->combine(d, shares_from(*g, {1, 2, 3, 4, 5}, d));
  REQUIRE(first.has_value());
  for (const std::vector<int>& set : {std::vector<int>{3, 4, 5, 6, 7}, std::vector<int>{1, 3, 5, 6, 7},
                                     std::vector<int>{2, 4, 5, 6, 7}}) {
    const auto other = (*g)->combine(d, shares_from(*g, set, d));
    REQUIRE(other.has_value());
    CHECK_MESSAGE(*other == *first, "two different quorums produced two different signatures");
    CHECK((*g)->verify(d, *other));
  }
}

TEST_CASE("too few shares cannot sign") {
  auto g = tsig::quorum_key();
  REQUIRE(g.has_value());
  const auto d = digest_of("prepared for seq 9");
  CHECK_FALSE_MESSAGE((*g)->combine(d, shares_from(*g, {1, 2, 3, 4}, d)).has_value(),
                      "four of seven shares produced a signature; the threshold is five");
  // The same party twice is still one share.
  auto repeated = shares_from(*g, {1, 2, 3, 4}, d);
  repeated.push_back(repeated.front());
  CHECK_FALSE((*g)->combine(d, repeated).has_value());
}

TEST_CASE("a corrupted share is rejected by its proof") {
  auto g = tsig::quorum_key();
  REQUIRE(g.has_value());
  const auto d = digest_of("prepared for seq 2");
  auto sh = tsig::sign(**g, 3, d);
  REQUIRE(sh.has_value());
  REQUIRE((*g)->verify_share(d, *sh));

  const auto bad = tsig::corrupt(*sh);
  CHECK(bad.index == sh->index);
  CHECK_FALSE_MESSAGE((*g)->verify_share(d, bad), "a corrupted share passed its correctness proof");
  // A good share is still bound to its own digest.
  CHECK_FALSE((*g)->verify_share(digest_of("prepared for seq 3"), *sh));
}

TEST_CASE("one bad share among the quorum is found and dropped") {
  auto g = tsig::quorum_key();
  REQUIRE(g.has_value());
  const auto d = digest_of("prepared for seq 5");
  // Six shares, one of them the sign attacker's.
  auto shares = shares_from(*g, {1, 2, 3, 4, 5, 6}, d);
  shares[2] = tsig::corrupt(shares[2]);

  auto res = tsig::combine_valid(**g, d, shares);
  REQUIRE_MESSAGE(res.has_value(), "one bad share among six condemned the whole certificate");
  CHECK_MESSAGE(res->dropped == 1, "dropped ", res->dropped, " share(s), want exactly the corrupted one");
  CHECK((*g)->verify(d, res->sig));

  // With every share good the collector never pays for a proof, which is what
  // the zero here records.
  auto clean = tsig::combine_valid(**g, d, shares_from(*g, {1, 2, 3, 4, 5}, d));
  REQUIRE(clean.has_value());
  CHECK(clean->dropped == 0);
}

TEST_CASE("the full key needs every party") {
  auto g = tsig::full_key();
  REQUIRE_MESSAGE(g.has_value(), g.error());
  const auto d = digest_of("prepared for seq 7");
  CHECK((*g)->threshold() == tsig::kParties);

  CHECK_FALSE_MESSAGE((*g)->combine(d, shares_from(*g, {1, 2, 3, 4, 5, 6}, d)).has_value(),
                      "six of seven produced an n-of-n signature; the fast path's whole claim is that every "
                      "replica prepared");
  const auto all = (*g)->combine(d, shares_from(*g, {1, 2, 3, 4, 5, 6, 7}, d));
  REQUIRE(all.has_value());
  CHECK((*g)->verify(d, *all));

  // The two keys share a modulus but not a sharing polynomial, so shares of one
  // are useless against the other: five *full-key* shares combined under the
  // quorum key produce nothing that verifies.
  auto q = tsig::quorum_key();
  REQUIRE(q.has_value());
  auto wrong = shares_from(*g, {1, 2, 3, 4, 5}, d);
  const auto wrong_sig = (*q)->combine(d, wrong);
  if (wrong_sig) {
    CHECK_MESSAGE(!(*q)->verify(d, *wrong_sig), "shares of the n-of-n key combined into a valid quorum signature");
  }

  // What verification alone cannot do is tell the two keys apart. An RSA
  // signature is the unique e'th root of the message in Q_N and both keys were
  // dealt over the same modulus, so a genuine 2f+1 signature over some message
  // *is* the n-of-n signature over that same message. That is why the protocol
  // does not rely on the key to separate them: node/threshold.cpp signs a
  // different statement under the full key, and the case "a quorum signature is
  // not a full certificate" in the threshold suite is where that is checked.
  const auto quorum_sig = (*q)->combine(d, shares_from(*q, {1, 2, 3, 4, 5}, d));
  REQUIRE(quorum_sig.has_value());
  CHECK((*g)->verify(d, *quorum_sig));
}

TEST_CASE("the dealer is deterministic") {
  // Every process derives the identical key from the compiled-in primes, which
  // is what lets the seven replica processes and the driver agree without a key
  // distribution round.
  const auto p = tsig::Int::from_hex(tsig::kDealerPHex);
  const auto q = tsig::Int::from_hex(tsig::kDealerQHex);
  auto src_a = tsig::det_rand("pbftbank:tsig:quorum");
  auto src_b = tsig::det_rand("pbftbank:tsig:quorum");
  auto a = tsig::Group::deal(p, q, tsig::kPublicExponent, tsig::kParties, tsig::kThreshold, *src_a);
  auto b = tsig::Group::deal(p, q, tsig::kPublicExponent, tsig::kParties, tsig::kThreshold, *src_b);
  REQUIRE(a.has_value());
  REQUIRE(b.has_value());
  const auto d = digest_of("prepared for seq 1");
  const auto sa = (*a)->combine(d, shares_from(a->get(), {1, 2, 3, 4, 5}, d));
  const auto sb = (*b)->combine(d, shares_from(b->get(), {3, 4, 5, 6, 7}, d));
  REQUIRE(sa.has_value());
  REQUIRE(sb.has_value());
  CHECK_MESSAGE(*sa == *sb, "two deals of the same label produced different keys");
}

TEST_CASE("the compiled-in primes are safe primes") {
  // p = 2p'+1 with p' prime is what makes the subgroup of squares cyclic of
  // order p'q', which is what the Lagrange interpolation in the exponent needs.
  for (const char* hex : {tsig::kDealerPHex, tsig::kDealerQHex}) {
    const auto p = tsig::Int::from_hex(hex);
    CHECK(p.bit_len() == 1024);
    CHECK_MESSAGE(tsig::probably_prime(p, 20), "a compiled-in prime is not prime");
    const auto half = tsig::quo(tsig::sub(p, tsig::Int(1)), tsig::Int(2));
    CHECK_MESSAGE(tsig::probably_prime(half, 20), "(p-1)/2 is not prime, so p is not a safe prime");
  }
}

// The four numbers the collector's design rests on.
TEST_CASE("what a share costs against what a signature costs") {
  auto g = tsig::quorum_key();
  REQUIRE(g.has_value());
  const auto d = digest_of("prepared for seq 1");

  auto t0 = Clock::now();
  for (int i = 0; i < 5; ++i) (void)tsig::sign(**g, 1 + i % tsig::kParties, d);
  const double sign_ms = ms_since(t0, 5);

  const auto shares = shares_from(*g, {1, 2, 3, 4, 5}, d);
  t0 = Clock::now();
  for (int i = 0; i < 5; ++i) (void)(*g)->verify_share(d, shares[static_cast<std::size_t>(i)]);
  const double verify_share_ms = ms_since(t0, 5);

  t0 = Clock::now();
  for (int i = 0; i < 5; ++i) (void)(*g)->combine(d, shares);
  const double combine_ms = ms_since(t0, 5);

  const auto sig = (*g)->combine(d, shares);
  REQUIRE(sig.has_value());
  t0 = Clock::now();
  for (int i = 0; i < 50; ++i) (void)(*g)->verify(d, *sig);
  const double verify_ms = ms_since(t0, 50);

  MESSAGE("produce a share with its proof: ", sign_ms, " ms");
  MESSAGE("verify one share's proof:       ", verify_share_ms, " ms");
  MESSAGE("combine 2f+1 shares:            ", combine_ms, " ms");
  MESSAGE("verify the combined signature:  ", verify_ms, " ms");
  CHECK_MESSAGE(verify_ms < verify_share_ms,
                "verifying the combined signature is supposed to be far cheaper than verifying one proof, which is "
                "the whole reason the collector combines optimistically");
}

}  // TEST_SUITE
