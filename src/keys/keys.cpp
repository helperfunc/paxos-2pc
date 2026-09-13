#include "keys/keys.hpp"

#include <mutex>
#include <unordered_map>

#include "common/hash.hpp"
#include "msg/msg.hpp"

extern "C" {
#include "monocypher-ed25519.h"
}

namespace keys {
namespace {

constexpr const char* kDerivationPrefix = "pbftbank:";

struct KeyPair {
  std::array<std::uint8_t, 64> secret{};
  std::array<std::uint8_t, 32> pub{};
};

KeyPair derive(const std::string& id) {
  // crypto_ed25519_key_pair wipes the seed it is handed, so it gets a copy.
  auto seed = common::hash32(std::string(kDerivationPrefix) + id);
  KeyPair kp;
  crypto_ed25519_key_pair(kp.secret.data(), kp.pub.data(), seed.data());
  return kp;
}

// The table is built once with every identity the system has: the seven
// replicas and the ten clients. Tests can derive other signing identities to
// construct invalid messages, but verification accepts only this fixed registry.
class KeyStore {
 public:
  static KeyStore& instance() {
    static KeyStore s;
    return s;
  }

  bool registered(const std::string& id) const { return fixed_.count(id) != 0; }

  const KeyPair& get(const std::string& id) {
    {
      const auto it = fixed_.find(id);
      if (it != fixed_.end()) return it->second;
    }
    std::lock_guard<std::mutex> lk(mu_);
    const auto it = extra_.find(id);
    if (it != extra_.end()) return it->second;
    return extra_.emplace(id, derive(id)).first->second;
  }

 private:
  KeyStore() {
    for (const auto& id : msg::node_ids()) fixed_.emplace(id, derive(id));
    for (const auto& id : msg::client_ids()) fixed_.emplace(id, derive(id));
  }

  std::unordered_map<std::string, KeyPair> fixed_;  // immutable after construction
  std::mutex mu_;
  std::unordered_map<std::string, KeyPair> extra_;
};

}  // namespace

Sig sign_as(const std::string& id, std::span<const std::uint8_t> body) {
  const KeyPair& kp = KeyStore::instance().get(id);
  Sig out(kSigSize);
  crypto_ed25519_sign(out.data(), kp.secret.data(), body.data(), body.size());
  return out;
}

bool verify(const std::string& signer, std::span<const std::uint8_t> body, std::span<const std::uint8_t> sig) {
  if (!KeyStore::instance().registered(signer)) return false;
  if (sig.size() != kSigSize) return false;
  const KeyPair& kp = KeyStore::instance().get(signer);
  return crypto_ed25519_check(sig.data(), kp.pub.data(), body.data(), body.size()) == 0;
}

Sig corrupt(Sig sig) {
  if (!sig.empty()) sig[0] = static_cast<std::uint8_t>(sig[0] ^ 0x01u);
  return sig;
}

std::array<std::uint8_t, 32> public_key(const std::string& id) { return KeyStore::instance().get(id).pub; }

}  // namespace keys
