// A small RAII wrapper over libtommath's mp_int, so the threshold-signature
// code below reads like the arithmetic it is rather than like a sequence of
// out-parameter calls.
//
// libtommath reports failure through an mp_err return value, and every failure
// it can report here is an allocation failure: the operands are always
// well-formed, because they come from the dealer or from a bounds-checked
// decode. Errors are therefore turned into an exception at the point they
// happen and caught once at the package boundary (tsig.cpp's public entry
// points), which keeps the arithmetic free of error plumbing without ever
// ignoring a status.
#pragma once

#include <cstdint>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

extern "C" {
#include "tommath.h"
}

namespace tsig {

// Error is what a libtommath failure becomes. Nothing outside tsig.cpp sees it.
struct Error : std::runtime_error {
  using std::runtime_error::runtime_error;
};

// mpx turns a libtommath status into an exception.
void mpx(mp_err e);

// Int is a multi-precision integer.
class Int {
 public:
  Int() { mpx(mp_init(&v_)); }
  explicit Int(std::int64_t x) {
    mpx(mp_init(&v_));
    mp_set_i64(&v_, x);
  }
  Int(const Int& o) { mpx(mp_init_copy(&v_, &o.v_)); }
  Int(Int&& o) noexcept : v_(o.v_) { o.v_ = mp_int{}; }
  Int& operator=(const Int& o) {
    if (this != &o) mpx(mp_copy(&o.v_, &v_));
    return *this;
  }
  Int& operator=(Int&& o) noexcept {
    std::swap(v_, o.v_);
    return *this;
  }
  ~Int() { mp_clear(&v_); }

  mp_int* raw() { return &v_; }
  const mp_int* raw() const { return &v_; }

  bool is_negative() const { return mp_isneg(&v_); }
  bool is_zero() const { return mp_iszero(&v_); }
  int bit_len() const { return mp_count_bits(&v_); }

  // from_hex parses a hexadecimal literal.
  static Int from_hex(const std::string& s);
  // from_bytes reads an unsigned big-endian byte string.
  static Int from_bytes(std::span<const std::uint8_t> b);
  // to_bytes renders the value big-endian in exactly width bytes, left-padded
  // with zeroes. A value that does not fit is truncated to its low bytes, which
  // cannot happen for anything this package produces.
  std::vector<std::uint8_t> to_bytes(std::size_t width) const;
  // bytes renders the value big-endian with no padding.
  std::vector<std::uint8_t> bytes() const;

 private:
  mp_int v_{};
};

// The arithmetic. Every one of these allocates its result, which is what makes
// the expressions above readable; none of them is on a hot loop.
Int add(const Int& a, const Int& b);
Int sub(const Int& a, const Int& b);
Int mul(const Int& a, const Int& b);
// quo is truncated division, the C and Go sense: the quotient rounds towards
// zero.
Int quo(const Int& a, const Int& b);
Int mod(const Int& a, const Int& b);
Int neg(const Int& a);
Int bit_xor(const Int& a, const Int& b);
// exp_mod is base^exp mod m for a non-negative exponent.
Int exp_mod(const Int& base, const Int& exp, const Int& m);
// exp_mod_signed allows a negative exponent by inverting the base first. It
// returns false when the base has no inverse modulo m.
bool exp_mod_signed(const Int& base, const Int& exp, const Int& m, Int* out);
// inv_mod returns false when a has no inverse modulo m.
bool inv_mod(const Int& a, const Int& m, Int* out);
// ext_gcd returns g = gcd(a, b) and the Bezout coefficients x, y with
// x*a + y*b = g.
void ext_gcd(const Int& a, const Int& b, Int* x, Int* y, Int* g);
// cmp is negative, zero or positive as a is less than, equal to or greater
// than b.
int cmp(const Int& a, const Int& b);
bool probably_prime(const Int& a, int rounds);

}  // namespace tsig
