#include "common/hash.hpp"

#include <algorithm>

extern "C" {
#include "monocypher-ed25519.h"
}

namespace common {

std::array<std::uint8_t, 64> sha512(std::span<const std::uint8_t> msg) {
  std::array<std::uint8_t, 64> out{};
  crypto_sha512(out.data(), msg.data(), msg.size());
  return out;
}

std::array<std::uint8_t, 32> hash32(std::span<const std::uint8_t> msg) {
  const auto full = sha512(msg);
  std::array<std::uint8_t, 32> out{};
  std::copy_n(full.begin(), out.size(), out.begin());
  return out;
}

std::array<std::uint8_t, 32> hash32(std::string_view msg) {
  return hash32(std::span<const std::uint8_t>(reinterpret_cast<const std::uint8_t*>(msg.data()), msg.size()));
}

std::string hex(std::span<const std::uint8_t> b) {
  static constexpr char kDigits[] = "0123456789abcdef";
  std::string out;
  out.reserve(b.size() * 2);
  for (std::uint8_t v : b) {
    out.push_back(kDigits[v >> 4]);
    out.push_back(kDigits[v & 0x0Fu]);
  }
  return out;
}

std::string digest_hex(std::span<const std::uint8_t> msg) { return hex(hash32(msg)); }

std::string short_digest(std::string_view d) {
  if (d.size() > 8) return std::string(d.substr(0, 8));
  return std::string(d);
}

}  // namespace common
