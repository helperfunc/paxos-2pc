#include "common/codec.hpp"

namespace common {

void Writer::u32(std::uint32_t v) {
  buf_.push_back(static_cast<std::uint8_t>(v & 0xFFu));
  buf_.push_back(static_cast<std::uint8_t>((v >> 8) & 0xFFu));
  buf_.push_back(static_cast<std::uint8_t>((v >> 16) & 0xFFu));
  buf_.push_back(static_cast<std::uint8_t>((v >> 24) & 0xFFu));
}

void Writer::u64(std::uint64_t v) {
  for (int k = 0; k < 8; ++k) buf_.push_back(static_cast<std::uint8_t>((v >> (8 * k)) & 0xFFu));
}

void Writer::str(std::string_view s) {
  count(s.size());
  buf_.insert(buf_.end(), s.begin(), s.end());
}

void Writer::bytes(std::span<const std::uint8_t> b) {
  count(b.size());
  buf_.insert(buf_.end(), b.begin(), b.end());
}

bool Reader::want(std::size_t n) {
  if (!ok_) return false;
  if (remaining() < n) {
    ok_ = false;
    return false;
  }
  return true;
}

std::uint8_t Reader::u8() {
  if (!want(1)) return 0;
  return b_[pos_++];
}

std::uint32_t Reader::u32() {
  if (!want(4)) return 0;
  std::uint32_t v = 0;
  for (int k = 0; k < 4; ++k) v |= static_cast<std::uint32_t>(b_[pos_ + static_cast<std::size_t>(k)]) << (8 * k);
  pos_ += 4;
  return v;
}

std::uint64_t Reader::u64() {
  if (!want(8)) return 0;
  std::uint64_t v = 0;
  for (int k = 0; k < 8; ++k) v |= static_cast<std::uint64_t>(b_[pos_ + static_cast<std::size_t>(k)]) << (8 * k);
  pos_ += 8;
  return v;
}

std::size_t Reader::count() {
  const std::uint32_t n = u32();
  if (!ok_) return 0;
  if (static_cast<std::size_t>(n) > remaining()) {
    ok_ = false;
    return 0;
  }
  return static_cast<std::size_t>(n);
}

std::string Reader::str() {
  const std::size_t n = count();
  if (!ok_) return {};
  std::string out(reinterpret_cast<const char*>(b_.data() + pos_), n);
  pos_ += n;
  return out;
}

std::vector<std::uint8_t> Reader::bytes() {
  const std::size_t n = count();
  if (!ok_) return {};
  std::vector<std::uint8_t> out(b_.begin() + static_cast<std::ptrdiff_t>(pos_),
                                b_.begin() + static_cast<std::ptrdiff_t>(pos_ + n));
  pos_ += n;
  return out;
}

void SignEnc::i(std::int64_t v) {
  const auto u = static_cast<std::uint64_t>(v);
  for (int k = 7; k >= 0; --k) buf_.push_back(static_cast<std::uint8_t>((u >> (8 * k)) & 0xFFu));
}

void SignEnc::s(std::string_view v) {
  i(static_cast<std::int64_t>(v.size()));
  buf_.insert(buf_.end(), v.begin(), v.end());
}

void SignEnc::b(std::span<const std::uint8_t> v) {
  i(static_cast<std::int64_t>(v.size()));
  buf_.insert(buf_.end(), v.begin(), v.end());
}

}  // namespace common
