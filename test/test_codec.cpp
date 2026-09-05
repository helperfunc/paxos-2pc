// Round trips through the wire codec, and the properties the canonical signing
// encoding has to have.
#include "doctest.h"

#include "common/codec.hpp"
#include "common/hash.hpp"
#include "keys/keys.hpp"
#include "msg/control.hpp"
#include "msg/msg.hpp"

TEST_SUITE("unit") {

namespace {

msg::RequestPtr transfer(const std::string& c, const std::string& from, const std::string& to, int amount,
                         std::int64_t ts) {
  auto r = std::make_shared<msg::Request>();
  r->client = c;
  r->type = msg::ReqType::kTransfer;
  r->sender = from;
  r->receiver = to;
  r->amount = amount;
  r->timestamp = ts;
  r->sig = keys::sign_as(c, r->sign_bytes());
  r->seal();
  return r;
}

msg::PreparePtr prepare_of(int view, int seq, const std::string& digest, const std::string& from) {
  auto p = std::make_shared<msg::Prepare>();
  p->view = view;
  p->seq = seq;
  p->digest = digest;
  p->from = from;
  p->sig = keys::sign_as(from, p->sign_bytes());
  return p;
}

msg::EnvelopePtr round_trip(const msg::Envelope& in) {
  common::Writer w;
  msg::encode(w, in);
  common::Reader r(w.data());
  auto out = msg::decode_envelope(r);
  REQUIRE(out.has_value());
  return std::make_shared<const msg::Envelope>(std::move(*out));
}

}  // namespace

TEST_CASE("a request survives the wire and keeps its digest") {
  auto req = transfer("A", "A", "B", 3, 7);
  msg::Envelope e;
  e.kind = msg::Kind::kRequest;
  e.from = "client";
  e.request = req;
  auto back = round_trip(e);
  REQUIRE(back->request != nullptr);
  CHECK(back->request->client == "A");
  CHECK(back->request->amount == 3);
  CHECK(back->request->timestamp == 7);
  CHECK(back->request->digest == req->digest);
  CHECK(keys::check(*back->request));
}

TEST_CASE("a prepare certificate survives the wire with every signature intact") {
  auto req = transfer("A", "A", "B", 1, 1);
  auto pp = std::make_shared<msg::PrePrepare>();
  pp->view = 1;
  pp->seq = 4;
  pp->digest = req->digest;
  pp->req = req;
  pp->from = "n1";
  pp->sig = keys::sign_as("n1", pp->sign_bytes());

  auto cert = std::make_shared<msg::PrepareCert>();
  cert->view = 1;
  cert->seq = 4;
  cert->digest = req->digest;
  cert->pre_prep = pp;
  for (const auto& id : {"n1", "n2", "n3", "n4", "n5"})
    cert->prepares.push_back(prepare_of(1, 4, req->digest, id));
  cert->from = "n1";
  cert->sig = keys::sign_as("n1", cert->sign_bytes());

  msg::Envelope e;
  e.kind = msg::Kind::kPrepareCert;
  e.from = "n1";
  e.prepare_cert = cert;
  auto back = round_trip(e);
  REQUIRE(back->prepare_cert != nullptr);
  CHECK(back->prepare_cert->prepares.size() == 5);
  CHECK(keys::check(*back->prepare_cert));
  REQUIRE(back->prepare_cert->pre_prep != nullptr);
  CHECK(keys::check(*back->prepare_cert->pre_prep));
  for (const auto& p : back->prepare_cert->prepares) CHECK(keys::check(*p));
}

TEST_CASE("a view change and a new view survive the wire") {
  auto req = transfer("C", "C", "D", 2, 1);
  auto pp = std::make_shared<msg::PrePrepare>();
  pp->view = 1;
  pp->seq = 1;
  pp->digest = req->digest;
  pp->req = req;
  pp->from = "n1";
  pp->sig = keys::sign_as("n1", pp->sign_bytes());

  msg::Prepared prepared;
  prepared.seq = 1;
  prepared.view = 1;
  prepared.digest = req->digest;
  prepared.pre_prep = pp;
  for (const auto& id : {"n1", "n2", "n3", "n4", "n5"})
    prepared.prepares.push_back(prepare_of(1, 1, req->digest, id));

  auto vc = std::make_shared<msg::ViewChange>();
  vc->new_view = 2;
  vc->min_s = 0;
  vc->p.push_back(prepared);
  vc->from = "n3";
  vc->sig = keys::sign_as("n3", vc->sign_bytes());

  auto nv = std::make_shared<msg::NewView>();
  nv->view = 2;
  nv->v.push_back(vc);
  nv->o.push_back(pp);
  nv->from = "n2";
  nv->sig = keys::sign_as("n2", nv->sign_bytes());

  msg::Envelope e;
  e.kind = msg::Kind::kNewView;
  e.from = "n2";
  e.new_view = nv;
  auto back = round_trip(e);
  REQUIRE(back->new_view != nullptr);
  CHECK(keys::check(*back->new_view));
  REQUIRE(back->new_view->v.size() == 1);
  CHECK(keys::check(*back->new_view->v[0]));
  REQUIRE(back->new_view->v[0]->p.size() == 1);
  CHECK(back->new_view->v[0]->p[0].prepares.size() == 5);
  CHECK(back->new_view->o.size() == 1);
}

TEST_CASE("control requests and responses survive the wire") {
  msg::ControlReq req;
  req.op = msg::kOpFlush;
  req.cfg.set_number = 6;
  req.cfg.alive = true;
  req.cfg.attacks.time = true;
  req.cfg.attacks.dark = {"n6"};
  req.cfg.attacks.equiv = {"n7"};
  req.cfg.replica_timeout_ms = 1200;
  req.cfg.delay_ms = 150;
  req.cfg.stall_ms = 900;
  req.cfg.stall_run_ms = 300;
  req.cfg.stall_after_sends = 6;
  req.cfg.stall_cycles = 4;
  common::Writer w;
  msg::encode(w, req);
  common::Reader r(w.data());
  auto back = msg::decode_control_req(r);
  REQUIRE(back.has_value());
  CHECK(back->cfg.set_number == 6);
  CHECK(back->cfg.attacks.time);
  CHECK(back->cfg.attacks.dark == std::vector<std::string>{"n6"});
  CHECK(back->cfg.attacks.equiv == std::vector<std::string>{"n7"});
  CHECK(back->cfg.stall_ms == 900);
  CHECK(back->cfg.stall_run_ms == 300);
  CHECK(back->cfg.stall_after_sends == 6);
  CHECK(back->cfg.stall_cycles == 4);

  msg::ControlResp resp;
  resp.node = "n4";
  resp.lines = {"a", "b"};
  resp.balances = {10, 9, 11};
  resp.clients = {"A", "B", "C"};
  resp.view = 3;
  resp.alive = true;
  resp.seqs = {1, 2, 3};
  resp.stats.executed = 4;
  msg::NewViewDump nvd;
  nvd.view = 2;
  nvd.leader = "n2";
  nvd.o.push_back(msg::ODump{1, "abcd", "<no-op>", true});
  msg::ViewChangeDump vcd;
  vcd.from = "n3";
  vcd.new_view = 2;
  vcd.prepared.push_back(msg::PreparedDump{1, 1, "abcd", "(A, B, 1)", 5});
  nvd.view_changes.push_back(vcd);
  resp.new_views.push_back(nvd);

  common::Writer w2;
  msg::encode(w2, resp);
  common::Reader r2(w2.data());
  auto back2 = msg::decode_control_resp(r2);
  REQUIRE(back2.has_value());
  CHECK(back2->node == "n4");
  CHECK(back2->balances == std::vector<int>{10, 9, 11});
  CHECK(back2->stats.executed == 4);
  REQUIRE(back2->new_views.size() == 1);
  CHECK(back2->new_views[0].o.size() == 1);
  CHECK(back2->new_views[0].view_changes[0].prepared[0].num_prepares == 5);
}

TEST_CASE("decoding a truncated frame fails instead of reading past the end") {
  auto req = transfer("A", "A", "B", 1, 1);
  msg::Envelope e;
  e.kind = msg::Kind::kRequest;
  e.from = "client";
  e.request = req;
  common::Writer w;
  msg::encode(w, e);
  auto bytes = w.take();
  for (std::size_t cut = 1; cut < bytes.size(); cut += 3) {
    common::Reader r(std::span<const std::uint8_t>(bytes.data(), bytes.size() - cut));
    auto out = msg::decode_envelope(r);
    CHECK_FALSE(out.has_value());
  }
}

TEST_CASE("a bogus length prefix is rejected rather than allocated") {
  std::vector<std::uint8_t> bytes{static_cast<std::uint8_t>(msg::Kind::kRequest), 0xFF, 0xFF, 0xFF, 0x7F};
  common::Reader r(bytes);
  auto out = msg::decode_envelope(r);
  CHECK_FALSE(out.has_value());
}

TEST_CASE("the canonical encoding separates fields that could otherwise run together") {
  auto a = std::make_shared<msg::Request>();
  a->client = "A";
  a->type = msg::ReqType::kTransfer;
  a->sender = "AB";
  a->receiver = "C";
  a->amount = 1;
  a->timestamp = 1;
  auto b = std::make_shared<msg::Request>();
  *b = *a;
  b->sender = "A";
  b->receiver = "BC";
  CHECK(a->sign_bytes() != b->sign_bytes());
}

TEST_CASE("the digest is the request's identity, whoever relays it") {
  auto a = transfer("A", "A", "B", 1, 1);
  auto b = transfer("A", "A", "B", 1, 1);
  auto c = transfer("A", "A", "B", 2, 1);
  CHECK(a->digest == b->digest);
  CHECK(a->digest != c->digest);
  CHECK(a->digest.size() == 64);
  CHECK(common::short_digest(a->digest).size() == 8);
}

}  // TEST_SUITE
