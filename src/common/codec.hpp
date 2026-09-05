// Hand-written binary codec for the wire format.
//
// Frames on the wire are a uint32 little-endian length followed by the payload
// written by Writer below. Integers are fixed width and little-endian, strings
// and byte vectors carry a uint32 length prefix, and every message type starts
// with a one byte tag.
//
// Reading is bounds checked. Reader never throws and never reads past the end
// of its buffer: an out-of-range read sets a sticky failure flag, returns a
// zero value, and every later read is a no-op, so a decode function can be
// written straight through and check ok() once at the end. Count prefixes are
// validated against the number of bytes that are actually left, which is what
// keeps a corrupt length from turning into a huge allocation or a long loop.
#pragma once

#include <cstddef>
#include <cstdint>
#include <expected>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace common {

// DecodeError names the field that could not be read.
struct DecodeError {
  std::string what;
};

template <class T>
using Result = std::expected<T, DecodeError>;

// Writer accumulates a little-endian, length-prefixed byte string.
class Writer {
 public:
  void u8(std::uint8_t v) { buf_.push_back(v); }
  void boolean(bool v) { u8(v ? std::uint8_t{1} : std::uint8_t{0}); }
  void u32(std::uint32_t v);
  void u64(std::uint64_t v);
  void i32(std::int32_t v) { u32(static_cast<std::uint32_t>(v)); }
  void i64(std::int64_t v) { u64(static_cast<std::uint64_t>(v)); }
  // count writes a container length; the reader validates it against the bytes
  // that are left.
  void count(std::size_t n) { u32(static_cast<std::uint32_t>(n)); }
  void str(std::string_view s);
  void bytes(std::span<const std::uint8_t> b);

  const std::vector<std::uint8_t>& data() const { return buf_; }
  std::vector<std::uint8_t> take() { return std::move(buf_); }
  std::size_t size() const { return buf_.size(); }

 private:
  std::vector<std::uint8_t> buf_;
};

// Reader decodes what Writer produced.
class Reader {
 public:
  explicit Reader(std::span<const std::uint8_t> b) : b_(b) {}

  std::uint8_t u8();
  bool boolean() { return u8() != 0; }
  std::uint32_t u32();
  std::uint64_t u64();
  std::int32_t i32() { return static_cast<std::int32_t>(u32()); }
  std::int64_t i64() { return static_cast<std::int64_t>(u64()); }
  // count reads a container length and rejects one that cannot possibly be
  // satisfied by the bytes that are left (every element costs at least one
  // byte). Loops written against it therefore terminate on corrupt input.
  std::size_t count();
  std::string str();
  std::vector<std::uint8_t> bytes();

  bool ok() const { return ok_; }
  void fail() { ok_ = false; }
  std::size_t remaining() const { return b_.size() - pos_; }
  bool empty() const { return pos_ >= b_.size(); }

 private:
  bool want(std::size_t n);

  std::span<const std::uint8_t> b_;
  std::size_t pos_ = 0;
  bool ok_ = true;
};

// finish turns a reader's sticky failure flag into a Result. what names the
// message that was being decoded.
template <class T>
Result<T> finish(const Reader& r, std::string_view what, T&& value) {
  if (!r.ok()) return std::unexpected(DecodeError{std::string(what) + ": truncated or malformed"});
  return std::forward<T>(value);
}

// ---------------------------------------------------------------------------
// Canonical encoding used for signing
// ---------------------------------------------------------------------------

// SignEnc builds the deterministic byte string a signature covers. Every field
// is length prefixed and integers are big-endian 64 bit, so no two distinct
// field sequences can produce the same bytes: {sender:"AB", receiver:"C"} and
// {sender:"A", receiver:"BC"} sign differently. It is deliberately separate
// from Writer: the wire codec may change, the bytes a signature covers may not.
class SignEnc {
 public:
  void s(std::string_view v);
  void i(std::int64_t v);
  void b(std::span<const std::uint8_t> v);
  const std::vector<std::uint8_t>& data() const { return buf_; }
  std::vector<std::uint8_t> take() { return std::move(buf_); }

 private:
  std::vector<std::uint8_t> buf_;
};

}  // namespace common
