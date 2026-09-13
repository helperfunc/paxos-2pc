// The simulated PKI: deterministic derivation, signing, verification and the
// invalid-signature attack.
#include "doctest.h"

#include "keys/keys.hpp"
#include "msg/msg.hpp"

TEST_SUITE("unit") {

TEST_CASE("key derivation is deterministic and distinct per identity") {
  CHECK(keys::public_key("n3") == keys::public_key("n3"));
  CHECK(keys::public_key("n3") != keys::public_key("n4"));
  CHECK(keys::public_key("A") != keys::public_key("B"));
  CHECK(keys::public_key("n1") != keys::public_key("A"));
}

TEST_CASE("a signature verifies only against its own signer and its own bytes") {
  auto r = std::make_shared<msg::Request>();
  r->client = "A";
  r->type = msg::ReqType::kTransfer;
  r->sender = "A";
  r->receiver = "B";
  r->amount = 1;
  r->timestamp = 1;
  r->sig = keys::sign(*r);
  r->seal();
  CHECK(keys::check(*r));

  // The same bytes signed by somebody else do not verify as A.
  auto other = std::make_shared<msg::Request>(*r);
  other->sig = keys::sign_as("B", other->sign_bytes());
  CHECK_FALSE(keys::check(*other));

  // A changed field invalidates the signature.
  auto changed = std::make_shared<msg::Request>(*r);
  changed->amount = 2;
  CHECK_FALSE(keys::check(*changed));
}

TEST_CASE("corrupt keeps the length but breaks the signature") {
  auto r = std::make_shared<msg::Request>();
  r->client = "A";
  r->sender = "A";
  r->receiver = "B";
  r->amount = 1;
  r->timestamp = 1;
  r->sig = keys::sign(*r);
  const auto good = r->sig;
  r->sig = keys::corrupt(r->sig);
  CHECK(r->sig.size() == good.size());
  CHECK_FALSE(keys::check(*r));
}

TEST_CASE("an empty or wrongly sized signature never verifies") {
  auto r = std::make_shared<msg::Request>();
  r->client = "A";
  r->sender = "A";
  r->receiver = "B";
  r->sig = {};
  CHECK_FALSE(keys::check(*r));
  r->sig = std::vector<std::uint8_t>(63, 0);
  CHECK_FALSE(keys::check(*r));
  auto anon = std::make_shared<msg::Request>();
  anon->sig = std::vector<std::uint8_t>(64, 0);
  CHECK_FALSE(keys::check(*anon));  // no signer named
}

TEST_CASE("leader rotation follows the view") {
  CHECK(msg::leader_of(1) == "n1");
  CHECK(msg::leader_of(2) == "n2");
  CHECK(msg::leader_of(7) == "n7");
  CHECK(msg::leader_of(8) == "n1");
  CHECK(msg::leader_of(0) == "n1");
}

TEST_CASE("unregistered identities never verify even with their derived key") {
  const std::vector<std::uint8_t> body{1, 2, 3};
  for (const auto& id : {"n0", "n8", "unknown", ""})
    CHECK_FALSE(keys::verify(id, body, keys::sign_as(id, body)));
  for (const auto& id : msg::node_ids())
    CHECK(keys::verify(id, body, keys::sign_as(id, body)));
  for (const auto& id : msg::client_ids())
    CHECK(keys::verify(id, body, keys::sign_as(id, body)));
}

}  // TEST_SUITE
