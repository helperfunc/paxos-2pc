// SHA-256 (FIPS 180-4), written out here rather than pulled in as a dependency:
// the only thing the project hashes is a replica's state, and the digest has to
// be identical on every replica, which a hundred lines of well-specified
// arithmetic guarantee more cheaply than another vendored library would.
//
// This is not a security boundary. Checkpoint digests are compared between
// cooperating replicas to detect divergence, not to resist an adversary, so no
// constant-time or side-channel property is claimed.
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>

namespace pb {

// sha256 returns the 32-byte digest of data.
std::array<std::uint8_t, 32> sha256(std::span<const std::byte> data);

// sha256_hex returns the digest of a string as 64 lower-case hex characters.
std::string sha256_hex(std::string_view data);

}  // namespace pb
