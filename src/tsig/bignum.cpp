#include "tsig/bignum.hpp"

#include <algorithm>

namespace tsig {

void mpx(mp_err e) {
  if (e == MP_OKAY) return;
  throw Error(std::string("libtommath: ") + mp_error_to_string(e));
}

Int Int::from_hex(const std::string& s) {
  Int out;
  mpx(mp_read_radix(out.raw(), s.c_str(), 16));
  return out;
}

Int Int::from_bytes(std::span<const std::uint8_t> b) {
  Int out;
  if (b.empty()) return out;
  mpx(mp_from_ubin(out.raw(), b.data(), b.size()));
  return out;
}

std::vector<std::uint8_t> Int::bytes() const {
  std::vector<std::uint8_t> out(mp_ubin_size(&v_));
  if (out.empty()) return out;
  std::size_t written = 0;
  mpx(mp_to_ubin(&v_, out.data(), out.size(), &written));
  out.resize(written);
  return out;
}

std::vector<std::uint8_t> Int::to_bytes(std::size_t width) const {
  const auto raw_bytes = bytes();
  std::vector<std::uint8_t> out(width, 0);
  if (raw_bytes.size() >= width) {
    std::copy(raw_bytes.end() - static_cast<std::ptrdiff_t>(width), raw_bytes.end(), out.begin());
    return out;
  }
  std::copy(raw_bytes.begin(), raw_bytes.end(), out.begin() + static_cast<std::ptrdiff_t>(width - raw_bytes.size()));
  return out;
}

Int add(const Int& a, const Int& b) {
  Int out;
  mpx(mp_add(a.raw(), b.raw(), out.raw()));
  return out;
}

Int sub(const Int& a, const Int& b) {
  Int out;
  mpx(mp_sub(a.raw(), b.raw(), out.raw()));
  return out;
}

Int mul(const Int& a, const Int& b) {
  Int out;
  mpx(mp_mul(a.raw(), b.raw(), out.raw()));
  return out;
}

Int quo(const Int& a, const Int& b) {
  Int out;
  mpx(mp_div(a.raw(), b.raw(), out.raw(), nullptr));
  return out;
}

Int mod(const Int& a, const Int& b) {
  Int out;
  mpx(mp_mod(a.raw(), b.raw(), out.raw()));
  return out;
}

Int neg(const Int& a) {
  Int out;
  mpx(mp_neg(a.raw(), out.raw()));
  return out;
}

Int bit_xor(const Int& a, const Int& b) {
  Int out;
  mpx(mp_xor(a.raw(), b.raw(), out.raw()));
  return out;
}

Int exp_mod(const Int& base, const Int& exp, const Int& m) {
  Int out;
  mpx(mp_exptmod(base.raw(), exp.raw(), m.raw(), out.raw()));
  return out;
}

bool inv_mod(const Int& a, const Int& m, Int* out) {
  const mp_err e = mp_invmod(a.raw(), m.raw(), out->raw());
  if (e == MP_VAL) return false;
  mpx(e);
  return true;
}

bool exp_mod_signed(const Int& base, const Int& exp, const Int& m, Int* out) {
  if (!exp.is_negative()) {
    *out = exp_mod(base, exp, m);
    return true;
  }
  Int inv;
  if (!inv_mod(base, m, &inv)) return false;
  *out = exp_mod(inv, neg(exp), m);
  return true;
}

void ext_gcd(const Int& a, const Int& b, Int* x, Int* y, Int* g) {
  mpx(mp_exteuclid(a.raw(), b.raw(), x->raw(), y->raw(), g->raw()));
}

int cmp(const Int& a, const Int& b) {
  switch (mp_cmp(a.raw(), b.raw())) {
    case MP_LT: return -1;
    case MP_GT: return 1;
    default: return 0;
  }
}

bool probably_prime(const Int& a, int rounds) {
  mp_bool result = MP_NO;
  mpx(mp_prime_is_prime(a.raw(), rounds, &result));
  return result == MP_YES;
}

}  // namespace tsig
