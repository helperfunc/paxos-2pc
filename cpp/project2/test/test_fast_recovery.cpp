#include "doctest.h"

#include <algorithm>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "common/codec.hpp"
#include "keys/keys.hpp"
#include "msg/msg.hpp"
#include "node/node.hpp"
#include "transport/mem.hpp"
#include "tsig/tsig.hpp"

namespace {

struct RecoveryFixture {
  transport::MemNetwork net;
  std::unique_ptr<node::Node> replica;

  explicit RecoveryFixture(const std::string& id, bool threshold = false, bool fast = true) {
    replica = std::make_unique<node::Node>(id, net.endpoint(id), false);
    replica->start();
    msg::ControlReq control;
    control.op = msg::kOpFlush;
    control.cfg.alive = true;
    control.cfg.replica_timeout_ms = 60000;
    control.cfg.fast_path_wait_ms = fast ? 100 : 0;
    control.cfg.threshold_signatures = threshold;
    replica->control(control);
  }
  ~RecoveryFixture() {
    net.close();
    replica->shutdown();
  }
  void deliver(msg::Kind kind, const auto& set) {
    auto env = std::make_shared<msg::Envelope>();
    env->kind = kind;
    set(*env);
    replica->deliver(env);
    replica->run_on([] {});
  }
  void proposal(const msg::PrePreparePtr& pp) {
    deliver(msg::Kind::kPrePrepare, [&](msg::Envelope& e) { e.pre_prepare = pp; });
  }
  void new_view(const msg::NewViewPtr& nv) {
    deliver(msg::Kind::kNewView, [&](msg::Envelope& e) { e.new_view = nv; });
  }
  int view() { return replica->run_on([&] { return replica->current_view(); }); }
  node::Status status(int seq) { return replica->run_on([&] { return replica->status_of(seq); }); }
  std::vector<msg::FastPrepared> fast_votes(int min_s = 0) {
    return replica->run_on([&] { return replica->fast_prepared_certificates(min_s); });
  }
};

msg::RequestPtr recovery_request(const std::string& client = "A", const std::string& to = "B") {
  auto req = std::make_shared<msg::Request>();
  req->client = client;
  req->sender = client;
  req->receiver = to;
  req->type = msg::ReqType::kTransfer;
  req->amount = 1;
  req->timestamp = 1;
  req->sig = keys::sign_as(client, req->sign_bytes());
  req->seal();
  return req;
}

msg::PrePreparePtr recovery_proposal(int view, int seq, const msg::RequestPtr& req) {
  auto pp = std::make_shared<msg::PrePrepare>();
  pp->epoch = req->epoch;
  pp->view = view;
  pp->seq = seq;
  pp->digest = req->digest;
  pp->req = req;
  pp->from = msg::leader_of(view);
  pp->sig = keys::sign_as(pp->from, pp->sign_bytes());
  return pp;
}

msg::FastPrepared recovery_entry(const std::string& from, int view, int seq, const msg::RequestPtr& req) {
  auto vote = std::make_shared<msg::Prepare>();
  vote->epoch = req->epoch;
  vote->view = view;
  vote->seq = seq;
  vote->digest = req->digest;
  vote->from = from;
  vote->sig = keys::sign_as(from, vote->sign_bytes());
  return msg::FastPrepared{recovery_proposal(view, seq, req), vote};
}

std::shared_ptr<msg::ViewChange> recovery_vc(const std::string& from, int target,
                                          std::vector<msg::FastPrepared> entries = {}) {
  auto vc = std::make_shared<msg::ViewChange>();
  vc->from = from;
  vc->new_view = target;
  vc->fast_p = std::move(entries);
  vc->sig = keys::sign_as(from, vc->sign_bytes());
  return vc;
}

std::shared_ptr<msg::NewView> recovery_new_view(int view, const std::vector<msg::ViewChangePtr>& v) {
  auto nv = std::make_shared<msg::NewView>();
  nv->view = view;
  nv->from = msg::leader_of(view);
  nv->v = v;
  nv->o = node::Node::build_o(0, view, v, nv->from, [&](const std::vector<std::uint8_t>& bytes) {
    return keys::sign_as(nv->from, bytes);
  });
  nv->sig = keys::sign_as(nv->from, nv->sign_bytes());
  return nv;
}

std::vector<msg::ViewChangePtr> recovery_v(const msg::ViewChangePtr& tested) {
  std::vector<msg::ViewChangePtr> v;
  for (const auto& id : {"n1", "n2", "n3", "n4", "n5"}) {
    v.push_back(tested->from == id ? tested : recovery_vc(id, tested->new_view));
  }
  return v;
}

std::shared_ptr<msg::FullPrepareCert> recovery_full(const msg::PrePreparePtr& pp) {
  auto cert = std::make_shared<msg::FullPrepareCert>();
  cert->epoch = pp->epoch;
  cert->view = pp->view;
  cert->seq = pp->seq;
  cert->digest = pp->digest;
  cert->from = pp->from;
  for (const auto& id : msg::node_ids()) cert->prepares.push_back(recovery_entry(id, pp->view, pp->seq, pp->req).vote);
  cert->sig = keys::sign_as(cert->from, cert->sign_bytes());
  return cert;
}

msg::Prepared recovery_prepared(int view, const msg::RequestPtr& req) {
  msg::Prepared p;
  p.seq = 1;
  p.view = view;
  p.digest = req->digest;
  p.pre_prep = recovery_proposal(view, 1, req);
  for (const auto& id : {"n1", "n2", "n3", "n4", "n5"}) {
    p.prepares.push_back(recovery_entry(id, view, 1, req).vote);
  }
  return p;
}

}  // namespace

TEST_SUITE("fast_recovery") {

TEST_CASE("fast recovery evidence survives the wire and is bound by its reporter") {
  const auto req = recovery_request();
  auto vc = recovery_vc("n3", 3, {recovery_entry("n3", 2, 1, req)});
  const auto nv = recovery_new_view(3, recovery_v(vc));
  msg::Envelope env;
  env.kind = msg::Kind::kNewView;
  env.from = nv->from;
  env.new_view = nv;
  common::Writer writer;
  msg::encode(writer, env);
  common::Reader reader(writer.data());
  const auto decoded = msg::decode_envelope(reader);
  REQUIRE(decoded.has_value());
  REQUIRE(decoded->new_view != nullptr);
  REQUIRE(decoded->new_view->v.size() == 5);
  const auto& back = decoded->new_view->v[2];
  REQUIRE(back != nullptr);
  REQUIRE(back->fast_p.size() == 1);
  CHECK(back->p.empty());
  CHECK(keys::check(*back));
  REQUIRE(back->fast_p.front().pre_prep != nullptr);
  REQUIRE(back->fast_p.front().vote != nullptr);
  CHECK(keys::check(*back->fast_p.front().pre_prep));
  CHECK(keys::check(*back->fast_p.front().vote));
  CHECK(back->fast_p.front().vote->view == 2);
  CHECK(back->fast_p.front().vote->from == "n3");
  auto changed = *back;
  changed.fast_p.clear();
  CHECK_FALSE(keys::check(changed));
  changed = *back;
  changed.fast_p.front() = recovery_entry("n3", 1, 1, req);
  CHECK_FALSE(keys::check(changed));
}

TEST_CASE("a selectively delivered full certificate survives exclusion of its executor") {
  const auto req = recovery_request();
  const auto pp = recovery_proposal(1, 1, req);
  std::vector<msg::ViewChangePtr> v{recovery_vc("n1", 2), recovery_vc("n2", 2)};
  std::vector<std::unique_ptr<RecoveryFixture>> voters;
  for (const auto& id : {"n3", "n4", "n5", "n7"}) {
    auto fixture = std::make_unique<RecoveryFixture>(id);
    fixture->proposal(pp);
    if (std::string(id) == "n7") {
      fixture->deliver(msg::Kind::kFullPrepareCert, [&](msg::Envelope& e) { e.full_prepare_cert = recovery_full(pp); });
      REQUIRE(fixture->status(1) == node::Status::kE);
    } else {
      CHECK(fixture->replica->run_on([&] { return fixture->replica->prepared_certificates(0).empty(); }));
      const auto fast = fixture->fast_votes();
      REQUIRE(fast.size() == 1);
      v.push_back(recovery_vc(id, 2, fast));
    }
    voters.push_back(std::move(fixture));
  }
  const auto nv = recovery_new_view(2, v);
  REQUIRE(nv->o.size() == 1);
  CHECK(nv->o.front()->digest == req->digest);
  auto& receiver = *voters.front();
  receiver.new_view(nv);
  REQUIRE(receiver.view() == 2);
  const auto newer = receiver.fast_votes();
  REQUIRE(newer.size() == 1);
  CHECK(newer.front().vote->view == 2);
  CHECK(newer.front().pre_prep->view == 2);
  CHECK(newer.front().vote->digest == req->digest);
  CHECK(receiver.fast_votes(1).empty());
}

TEST_CASE("retained fast evidence survives a new view with no replacement vote") {
  RecoveryFixture f("n6");
  const auto req = recovery_request();
  f.proposal(recovery_proposal(1, 1, req));
  const auto previous = f.fast_votes();
  REQUIRE(previous.size() == 1);
  f.new_view(recovery_new_view(2, recovery_v(recovery_vc("n3", 2))));
  REQUIRE(f.view() == 2);
  const auto retained = f.fast_votes();
  REQUIRE(retained.size() == 1);
  CHECK(retained.front().vote->view == 1);
  CHECK(retained.front().pre_prep->view == 1);
  CHECK(retained.front().vote->sig == previous.front().vote->sig);
}

TEST_CASE("an already executed replica supplies prepare and commit for recovery") {
  RecoveryFixture f("n7");
  const auto req = recovery_request();
  const auto pp = recovery_proposal(1, 1, req);
  f.proposal(pp);
  f.deliver(msg::Kind::kFullPrepareCert, [&](msg::Envelope& e) { e.full_prepare_cert = recovery_full(pp); });
  REQUIRE(f.status(1) == node::Status::kE);
  struct Captured {
    std::mutex mu;
    std::vector<msg::EnvelopePtr> messages;
  };
  const auto captured = std::make_shared<Captured>();
  f.net.endpoint("n3")->set_sink([captured](msg::EnvelopePtr e) {
    std::lock_guard lock(captured->mu);
    captured->messages.push_back(std::move(e));
  });
  std::vector<msg::ViewChangePtr> v{recovery_vc("n1", 3), recovery_vc("n2", 3)};
  for (const auto& id : {"n3", "n4", "n5"}) v.push_back(recovery_vc(id, 3, {recovery_entry(id, 1, 1, req)}));
  const auto nv = recovery_new_view(3, v);
  f.new_view(nv);
  REQUIRE(f.view() == 3);
  REQUIRE(nv->o.size() == 1);
  auto cert = std::make_shared<msg::PrepareCert>();
  cert->view = 3;
  cert->seq = 1;
  cert->digest = req->digest;
  cert->from = "n3";
  for (const auto& id : {"n3", "n4", "n5", "n6", "n7"}) cert->prepares.push_back(recovery_entry(id, 3, 1, req).vote);
  cert->sig = keys::sign_as(cert->from, cert->sign_bytes());
  f.deliver(msg::Kind::kPrepareCert, [&](msg::Envelope& e) { e.prepare_cert = cert; });
  int prepare_count = 0;
  int commit_count = 0;
  {
    std::lock_guard lock(captured->mu);
    for (const auto& e : captured->messages) {
      if (e->kind == msg::Kind::kPrepare) {
        ++prepare_count;
        CHECK(e->prepare->view == 3);
        CHECK(e->prepare->seq == 1);
        CHECK(e->prepare->digest == req->digest);
      }
      if (e->kind == msg::Kind::kCommit) {
        ++commit_count;
        CHECK(e->commit->view == 3);
        CHECK(e->commit->seq == 1);
        CHECK(e->commit->digest == req->digest);
      }
    }
  }
  CHECK(prepare_count == 1);
  CHECK(commit_count == 1);
  CHECK(f.status(1) == node::Status::kE);
  CHECK(f.replica->run_on([&] { return f.replica->balance_of("A"); }) == 9);
}

TEST_CASE("matching fast votes across views qualify without a singleton expanding O") {
  const auto req = recovery_request();
  std::vector<msg::ViewChangePtr> v{
      recovery_vc("n1", 5, {recovery_entry("n1", 4, 1000000, req)}), recovery_vc("n2", 5),
      recovery_vc("n3", 5, {recovery_entry("n3", 1, 1, req)}),
      recovery_vc("n4", 5, {recovery_entry("n4", 2, 1, req)}),
      recovery_vc("n5", 5, {recovery_entry("n5", 4, 1, req)})};
  const auto nv = recovery_new_view(5, v);
  REQUIRE(nv->o.size() == 1);
  CHECK(nv->o.front()->digest == req->digest);
  RecoveryFixture f("n6");
  f.new_view(nv);
  CHECK(f.view() == 5);
}

TEST_CASE("ordinary prepared evidence wins a tie with the third highest fast view") {
  const auto fast_req = recovery_request();
  const auto ordinary_req = recovery_request("C", "D");
  std::vector<msg::ViewChangePtr> v{
      recovery_vc("n1", 6, {recovery_entry("n1", 5, 1, fast_req)}),
      recovery_vc("n2", 6, {recovery_entry("n2", 4, 1, fast_req)}),
      recovery_vc("n3", 6, {recovery_entry("n3", 3, 1, fast_req)}), recovery_vc("n4", 6), recovery_vc("n5", 6)};
  for (const int ordinary_view : {2, 3, 4}) {
    CAPTURE(ordinary_view);
    auto vc = recovery_vc("n5", 6);
    vc->p = {recovery_prepared(ordinary_view, ordinary_req)};
    vc->sig = keys::sign_as(vc->from, vc->sign_bytes());
    v.back() = vc;
    const auto nv = recovery_new_view(6, v);
    REQUIRE(nv->o.size() == 1);
    CHECK(nv->o.front()->digest == (ordinary_view < 3 ? fast_req->digest : ordinary_req->digest));
  }
  const auto duplicate = recovery_new_view(6, {v[0], v[0], v[1]});
  CHECK(duplicate->o.empty());
}

TEST_CASE("equal fast scores choose the same digest for every V ordering") {
  const auto a = recovery_request();
  const auto b = recovery_request("C", "D");
  std::vector<msg::ViewChangePtr> v;
  const std::vector<std::string> senders{"n1", "n2", "n3", "n4", "n5", "n6"};
  for (std::size_t i = 0; i < senders.size(); ++i) {
    v.push_back(recovery_vc(senders[i], 3, {recovery_entry(senders[i], 2, 1, i < 3 ? a : b)}));
  }
  for (std::size_t i = 0; i < v.size(); ++i) {
    std::rotate(v.begin(), v.begin() + 1, v.end());
    const auto nv = recovery_new_view(3, v);
    REQUIRE(nv->o.size() == 1);
    CHECK(nv->o.front()->digest == std::min(a->digest, b->digest));
  }
}

TEST_CASE("fast evidence validates sender slot proposal signature and prior view") {
  RecoveryFixture f("n6");
  const auto req = recovery_request();
  auto entry = recovery_entry("n3", 1, 1, req);
  auto vc = recovery_vc("n3", 2, {entry});
  SUBCASE("valid individual evidence") {
    f.new_view(recovery_new_view(2, recovery_v(vc)));
    CHECK(f.view() == 2);
    return;
  }
  SUBCASE("a reporter cannot borrow another replica's vote") { vc = recovery_vc("n4", 2, {entry}); }
  SUBCASE("a sender cannot report a slot twice") { vc->fast_p.push_back(entry); }
  SUBCASE("a target-view vote is not recovery evidence") { vc->fast_p = {recovery_entry("n3", 2, 1, req)}; }
  SUBCASE("a future vote is not recovery evidence") { vc->fast_p = {recovery_entry("n3", 3, 1, req)}; }
  SUBCASE("the nested proposal must use the vote's slot") { vc->fast_p.front().pre_prep = recovery_proposal(1, 2, req); }
  SUBCASE("the nested proposal must use the vote's view") { vc->fast_p.front().pre_prep = recovery_proposal(2, 1, req); }
  SUBCASE("an unsigned vote is invalid") {
    auto vote = std::make_shared<msg::Prepare>(*entry.vote);
    vote->sig.clear();
    vc->fast_p.front().vote = vote;
  }
  SUBCASE("a missing proposal is invalid") { vc->fast_p.front().pre_prep.reset(); }
  SUBCASE("a missing vote is invalid") { vc->fast_p.front().vote.reset(); }
  vc->sig = keys::sign_as(vc->from, vc->sign_bytes());
  f.new_view(recovery_new_view(2, recovery_v(vc)));
  CHECK(f.view() == 1);
}

TEST_CASE("threshold fast evidence verifies the full share rather than its index") {
  RecoveryFixture f("n3", true);
  const auto req = recovery_request();
  f.proposal(recovery_proposal(1, 1, req));
  const auto fast = f.fast_votes();
  REQUIRE(fast.size() == 1);
  REQUIRE(fast.front().vote->f_share != nullptr);
  auto entry = fast.front();
  auto vote = std::make_shared<msg::Prepare>(*entry.vote);
  entry.vote = vote;
  bool valid = false;
  SUBCASE("a genuine full share is accepted") { valid = true; }
  SUBCASE("a quorum share is not a full share") { vote->f_share = vote->q_share; }
  SUBCASE("a corrupt full share with the correct index is rejected") {
    vote->f_share = std::make_shared<const tsig::Share>(tsig::corrupt(*vote->f_share));
  }
  SUBCASE("a missing full share is rejected") { vote->f_share.reset(); }
  SUBCASE("a share for a different statement is rejected") {
    const auto group = tsig::full_key();
    REQUIRE(group.has_value());
    const auto wrong = tsig::sign(**group, 3, msg::all_prepared_statement(0, 1, 2, req->digest));
    REQUIRE(wrong.has_value());
    vote->f_share = std::make_shared<const tsig::Share>(*wrong);
  }
  f.new_view(recovery_new_view(2, recovery_v(recovery_vc("n3", 2, {entry}))));
  CHECK(f.view() == (valid ? 2 : 1));
}

TEST_CASE("disabled fast mode rejects fast recovery evidence and full certificates") {
  RecoveryFixture f("n6", false, false);
  const auto req = recovery_request();
  const auto pp = recovery_proposal(1, 1, req);
  f.proposal(pp);
  CHECK(f.fast_votes().empty());
  f.deliver(msg::Kind::kFullPrepareCert, [&](msg::Envelope& e) { e.full_prepare_cert = recovery_full(pp); });
  CHECK(f.status(1) == node::Status::kPP);
  f.new_view(recovery_new_view(2, recovery_v(recovery_vc("n3", 2, {recovery_entry("n3", 1, 1, req)}))));
  CHECK(f.view() == 1);
}

TEST_CASE("full certificates require a matching locally accepted proposal") {
  RecoveryFixture f("n6");
  const auto req = recovery_request();
  const auto pp = recovery_proposal(1, 1, req);
  auto cert = recovery_full(pp);
  SUBCASE("no local proposal") {}
  SUBCASE("different local sequence") { f.proposal(recovery_proposal(1, 2, req)); }
  SUBCASE("conflicting local request") { f.proposal(recovery_proposal(1, 1, recovery_request("C", "D"))); }
  SUBCASE("invalid local proposal signature") {
    auto bad = std::make_shared<msg::PrePrepare>(*pp);
    bad->sig.clear();
    f.proposal(bad);
  }
  f.deliver(msg::Kind::kFullPrepareCert, [&](msg::Envelope& e) { e.full_prepare_cert = cert; });
  CHECK(f.status(1) < node::Status::kP);
  CHECK(f.replica->run_on([&] { return f.replica->prepared_certificates(0).empty(); }));
  CHECK(f.replica->run_on([&] { return f.replica->balance_of("A"); }) == 10);
}

}  // TEST_SUITE
