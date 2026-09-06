#include "tsig/tsig.hpp"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <format>
#include <mutex>
#include <random>
#include <set>

#include "common/hash.hpp"
#include "tsig/primes.hpp"

namespace tsig {
namespace {

const Int& one() {
  static const Int v(1);
  return v;
}
const Int& two() {
  static const Int v(2);
  return v;
}
const Int& four() {
  static const Int v(4);
  return v;
}

// rand_bits reads an integer of at most n bits from src.
Int rand_bits(Rand& src, int n) {
  std::vector<std::uint8_t> b(static_cast<std::size_t>((n + 7) / 8));
  src.fill(b);
  // Clear the bits above n so the value really is n bits wide.
  const int excess = static_cast<int>(b.size()) * 8 - n;
  if (excess > 0 && !b.empty()) b[0] &= static_cast<std::uint8_t>(0xffu >> static_cast<unsigned>(excess));
  return Int::from_bytes(b);
}

// rand_int returns a value in [0, max). The modulo bias is negligible because
// the sample is 64 bits wider than max.
Int rand_int(Rand& src, const Int& max) { return mod(rand_bits(src, max.bit_len() + 64), max); }

Int factorial(int n) {
  Int f(1);
  for (int i = 2; i <= n; ++i) f = mul(f, Int(i));
  return f;
}

Int poly_eval(const std::vector<Int>& coeffs, const Int& x, const Int& m) {
  Int acc;
  for (std::size_t i = coeffs.size(); i-- > 0;) {
    acc = mod(add(mul(acc, x), coeffs[i]), m);
  }
  return acc;
}

// DetRand is the deterministic bit source: the project's 32-byte hash in
// counter mode over a fixed label.
class DetRand final : public Rand {
 public:
  explicit DetRand(std::string label) : label_(std::move(label)) {}

  void fill(std::span<std::uint8_t> out) override {
    while (!out.empty()) {
      if (buf_.empty()) {
        std::vector<std::uint8_t> seed(label_.begin(), label_.end());
        for (int i = 7; i >= 0; --i) seed.push_back(static_cast<std::uint8_t>((counter_ >> (i * 8)) & 0xffu));
        ++counter_;
        const auto h = common::hash32(seed);
        buf_.assign(h.begin(), h.end());
      }
      const std::size_t k = std::min(out.size(), buf_.size());
      std::copy_n(buf_.begin(), k, out.begin());
      buf_.erase(buf_.begin(), buf_.begin() + static_cast<std::ptrdiff_t>(k));
      out = out.subspan(k);
    }
  }

 private:
  std::string label_;
  std::uint64_t counter_ = 0;
  std::vector<std::uint8_t> buf_;
};

// SysRand is the non-deterministic source used for proof nonces. MinGW's
// std::random_device has historically been a fixed-seed pseudo-random
// generator, so the state is mixed with the clock and a counter and run
// through the project's hash rather than trusted directly. It is good enough
// for a simulation whose keys are in the source tree anyway; the package
// comment says what that means.
class SysRand final : public Rand {
 public:
  void fill(std::span<std::uint8_t> out) override {
    std::lock_guard<std::mutex> lk(mu_);
    while (!out.empty()) {
      if (buf_.empty()) {
        std::vector<std::uint8_t> seed;
        auto push = [&seed](std::uint64_t v) {
          for (int i = 7; i >= 0; --i) seed.push_back(static_cast<std::uint8_t>((v >> (i * 8)) & 0xffu));
        };
        push(static_cast<std::uint64_t>(rd_()) << 32 | rd_());
        push(static_cast<std::uint64_t>(std::chrono::steady_clock::now().time_since_epoch().count()));
        push(static_cast<std::uint64_t>(std::chrono::system_clock::now().time_since_epoch().count()));
        push(counter_++);
        const auto h = common::hash32(seed);
        buf_.assign(h.begin(), h.end());
      }
      const std::size_t k = std::min(out.size(), buf_.size());
      std::copy_n(buf_.begin(), k, out.begin());
      buf_.erase(buf_.begin(), buf_.begin() + static_cast<std::ptrdiff_t>(k));
      out = out.subspan(k);
    }
  }

 private:
  std::mutex mu_;
  std::random_device rd_;
  std::uint64_t counter_ = 0;
  std::vector<std::uint8_t> buf_;
};

}  // namespace

std::unique_ptr<Rand> det_rand(std::string label) { return std::make_unique<DetRand>(std::move(label)); }

Rand& sys_rand() {
  static SysRand r;
  return r;
}

// ---------------------------------------------------------------------------
// Dealing
// ---------------------------------------------------------------------------

std::expected<std::unique_ptr<Group>, std::string> Group::deal(const Int& p, const Int& q, long e, int n, int t,
                                                               Rand& src) {
  if (t < 1 || t > n || n < 1) return std::unexpected(std::format("tsig: bad access structure {} of {}", t, n));
  try {
    auto g = std::unique_ptr<Group>(new Group());
    g->t_ = t;
    g->n_ = n;
    g->mod_ = mul(p, q);
    // p = 2p'+1, q = 2q'+1, so m = p'q' = ((p-1)/2)((q-1)/2).
    const Int pp = quo(sub(p, one()), two());
    const Int qq = quo(sub(q, one()), two());
    const Int m = mul(pp, qq);
    g->e_ = Int(e);
    if (!probably_prime(g->e_, 20)) return std::unexpected("tsig: the public exponent must be prime");
    if (cmp(g->e_, Int(n)) <= 0)
      return std::unexpected("tsig: the public exponent must exceed the number of parties");
    Int d;
    if (!inv_mod(g->e_, m, &d))
      return std::unexpected("tsig: the public exponent is not invertible modulo p'q'");

    g->delta_ = factorial(n);

    // The sharing polynomial: f(0) = d, the rest uniform over Z_m.
    std::vector<Int> coeffs;
    coeffs.reserve(static_cast<std::size_t>(t));
    coeffs.push_back(d);
    for (int i = 1; i < t; ++i) coeffs.push_back(rand_int(src, m));
    g->shares_.resize(static_cast<std::size_t>(n) + 1);
    for (int i = 1; i <= n; ++i) g->shares_[static_cast<std::size_t>(i)] = poly_eval(coeffs, Int(i), m);

    // The verification base is a square, so it lies in Q_N.
    const Int r = rand_int(src, g->mod_);
    g->v_ = mod(mul(r, r), g->mod_);
    g->vs_.resize(static_cast<std::size_t>(n) + 1);
    for (int i = 1; i <= n; ++i) {
      const Int exp = mul(g->delta_, g->shares_[static_cast<std::size_t>(i)]);
      g->vs_[static_cast<std::size_t>(i)] = exp_mod(g->v_, exp, g->mod_);
    }

    // e' = 4*delta^2, and the Bezout coefficients that turn w^e = x^{e'} into a
    // signature.
    g->eprime_ = mul(four(), mul(g->delta_, g->delta_));
    Int gcd;
    ext_gcd(g->eprime_, g->e_, &g->a_, &g->b_, &gcd);
    if (cmp(gcd, one()) != 0) return std::unexpected("tsig: gcd(4*delta^2, e) is not 1");
    return g;
  } catch (const Error& err) {
    return std::unexpected(err.what());
  }
}

// ---------------------------------------------------------------------------
// Signing, verifying, combining
// ---------------------------------------------------------------------------

// hash_to_group turns a message digest into the group element that gets signed:
// the hash read as an integer and squared, so that it lies in Q_N.
Int Group::hash_to_group(std::span<const std::uint8_t> digest) const {
  const Int h = mod(Int::from_bytes(digest), mod_);
  return mod(mul(h, h), mod_);
}

// challenge is the proof's Fiat-Shamir hash. Every element is length-prefixed
// so that no two different tuples hash the same way.
Int Group::challenge(const Int& vi, const Int& xi2, const Int& vr, const Int& xr, const Int& xt) const {
  std::vector<std::uint8_t> buf;
  for (const Int* x : {&v_, &xt, &vi, &xi2, &vr, &xr}) {
    const auto b = x->bytes();
    const auto len = static_cast<std::uint32_t>(b.size());
    for (int i = 3; i >= 0; --i) buf.push_back(static_cast<std::uint8_t>((len >> (i * 8)) & 0xffu));
    buf.insert(buf.end(), b.begin(), b.end());
  }
  const auto h = common::hash32(buf);
  return Int::from_bytes(h);
}

std::optional<Share> Group::sign(int i, std::span<const std::uint8_t> digest, Rand& src) const {
  if (i < 1 || i > n_) return std::nullopt;
  try {
    const Int x = hash_to_group(digest);
    // The exponent the proof is about is delta*s_i, which is what both the
    // verification key and the squared share are raised to:
    //
    //     v_i    = v^{delta s_i}
    //     x_i^2  = x^{4 delta s_i} = (x^4)^{delta s_i}
    //
    // so the two bases are v and x~ = x^4 and the common exponent is delta*s_i.
    const Int ds = mul(delta_, shares_[static_cast<std::size_t>(i)]);

    Share sh;
    sh.index = i;
    sh.xi = exp_mod(x, mul(two(), ds), mod_);
    const Int xt = exp_mod(x, four(), mod_);
    const Int xi2 = exp_mod(sh.xi, two(), mod_);

    // r is uniform over [0, 2^{L(N)+2*L1}), which is what hides delta*s_i in z.
    const Int r = rand_bits(src, mod_.bit_len() + 2 * kProofBits);
    const Int vr = exp_mod(v_, r, mod_);
    const Int xr = exp_mod(xt, r, mod_);

    sh.c = challenge(vs_[static_cast<std::size_t>(i)], xi2, vr, xr, xt);
    sh.z = add(mul(ds, sh.c), r);
    return sh;
  } catch (const Error&) {
    return std::nullopt;
  }
}

bool Group::verify_share(std::span<const std::uint8_t> digest, const Share& sh) const {
  if (sh.index < 1 || sh.index > n_) return false;
  if (sh.xi.is_negative() || cmp(sh.xi, mod_) >= 0 || sh.z.is_negative()) return false;
  try {
    const Int x = hash_to_group(digest);
    const Int xt = exp_mod(x, four(), mod_);
    const Int xi2 = exp_mod(sh.xi, two(), mod_);

    // v' = v^z * v_i^-c and x' = x~^z * (x_i^2)^-c must reproduce the challenge.
    Int vi_inv;
    if (!inv_mod(vs_[static_cast<std::size_t>(sh.index)], mod_, &vi_inv)) return false;
    Int xi2_inv;
    if (!inv_mod(xi2, mod_, &xi2_inv)) return false;
    const Int vr = mod(mul(exp_mod(v_, sh.z, mod_), exp_mod(vi_inv, sh.c, mod_)), mod_);
    const Int xr = mod(mul(exp_mod(xt, sh.z, mod_), exp_mod(xi2_inv, sh.c, mod_)), mod_);
    return cmp(challenge(vs_[static_cast<std::size_t>(sh.index)], xi2, vr, xr, xt), sh.c) == 0;
  } catch (const Error&) {
    return false;
  }
}

// lagrange is delta * prod_{j != i} (0-j)/(i-j) over the chosen set, which the
// delta factor makes an integer.
Int Group::lagrange(const std::vector<const Share*>& set, int i) const {
  Int num(1);
  Int den(1);
  for (const Share* sh : set) {
    const int j = sh->index;
    if (j == i) continue;
    num = mul(num, Int(-j));
    den = mul(den, Int(i - j));
  }
  return quo(mul(delta_, num), den);
}

std::optional<std::vector<std::uint8_t>> Group::combine(std::span<const std::uint8_t> digest,
                                                        const std::vector<Share>& shares) const {
  std::set<int> seen;
  std::vector<const Share*> use;
  for (const auto& sh : shares) {
    if (sh.index < 1 || sh.index > n_ || seen.count(sh.index) != 0) continue;
    seen.insert(sh.index);
    use.push_back(&sh);
    if (static_cast<int>(use.size()) == t_) break;
  }
  if (static_cast<int>(use.size()) < t_) return std::nullopt;
  try {
    const Int x = hash_to_group(digest);
    Int w(1);
    for (const Share* sh : use) {
      const Int lambda = lagrange(use, sh->index);
      Int term;
      if (!exp_mod_signed(sh->xi, mul(two(), lambda), mod_, &term)) return std::nullopt;
      w = mod(mul(w, term), mod_);
    }
    // y = w^a * x^b, with a*e' + b*e = 1.
    Int wa;
    Int xb;
    if (!exp_mod_signed(w, a_, mod_, &wa)) return std::nullopt;
    if (!exp_mod_signed(x, b_, mod_, &xb)) return std::nullopt;
    const Int y = mod(mul(wa, xb), mod_);
    return y.to_bytes(sig_size());
  } catch (const Error&) {
    return std::nullopt;
  }
}

bool Group::verify(std::span<const std::uint8_t> digest, std::span<const std::uint8_t> sig) const {
  if (sig.size() != sig_size()) return false;
  try {
    const Int y = Int::from_bytes(sig);
    if (y.is_negative() || cmp(y, mod_) >= 0) return false;
    return cmp(exp_mod(y, e_, mod_), hash_to_group(digest)) == 0;
  } catch (const Error&) {
    return false;
  }
}

// ---------------------------------------------------------------------------
// The two dealt keys
// ---------------------------------------------------------------------------

namespace {

struct Dealt {
  std::unique_ptr<Group> quorum;
  std::unique_ptr<Group> full;
  std::string err;
};

const Dealt& dealt() {
  static const Dealt d = [] {
    Dealt out;
    const Int p = Int::from_hex(kDealerPHex);
    const Int q = Int::from_hex(kDealerQHex);
    auto qsrc = det_rand("pbftbank:tsig:quorum");
    auto quorum = Group::deal(p, q, kPublicExponent, kParties, kThreshold, *qsrc);
    if (!quorum) {
      out.err = quorum.error();
      return out;
    }
    out.quorum = std::move(*quorum);
    auto fsrc = det_rand("pbftbank:tsig:full");
    auto full = Group::deal(p, q, kPublicExponent, kParties, kParties, *fsrc);
    if (!full) {
      out.err = full.error();
      return out;
    }
    out.full = std::move(*full);
    return out;
  }();
  return d;
}

}  // namespace

std::expected<const Group*, std::string> quorum_key() {
  const Dealt& d = dealt();
  if (!d.err.empty()) return std::unexpected(d.err);
  return d.quorum.get();
}

std::expected<const Group*, std::string> full_key() {
  const Dealt& d = dealt();
  if (!d.err.empty()) return std::unexpected(d.err);
  return d.full.get();
}

std::optional<Share> sign(const Group& g, int party, std::span<const std::uint8_t> digest) {
  return g.sign(party, digest, sys_rand());
}

Share corrupt(const Share& sh) {
  Share bad = sh;
  bad.xi = bit_xor(bad.xi, one());
  return bad;
}

std::expected<CombineResult, std::string> combine_valid(const Group& g, std::span<const std::uint8_t> digest,
                                                        const std::vector<Share>& shares) {
  if (auto sig = g.combine(digest, shares); sig && g.verify(digest, *sig)) {
    return CombineResult{std::move(*sig), 0};
  }
  std::vector<Share> good;
  good.reserve(shares.size());
  for (const auto& sh : shares)
    if (g.verify_share(digest, sh)) good.push_back(sh);
  const int dropped = static_cast<int>(shares.size() - good.size());
  auto sig = g.combine(digest, good);
  if (!sig) return std::unexpected(std::format("tsig: {} shares, need {}", good.size(), g.threshold()));
  if (!g.verify(digest, *sig)) return std::unexpected("tsig: the combined signature does not verify");
  return CombineResult{std::move(*sig), dropped};
}

}  // namespace tsig
