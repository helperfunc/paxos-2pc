// Validation, quorum timing, and admission-window regressions.
#include "doctest.h"

#include <atomic>
#include <chrono>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "common/loop.hpp"
#include "keys/keys.hpp"
#include "msg/msg.hpp"
#include "node/node.hpp"
#include "transport/mem.hpp"
#include "tsig/tsig.hpp"

namespace {

using Millis = std::chrono::milliseconds;

struct ValidationFixture {
  transport::MemNetwork net;
  std::unique_ptr<node::Node> n;

  explicit ValidationFixture(const std::string& id = "n7", int timeout_ms = 60000) {
    n = std::make_unique<node::Node>(id, net.endpoint(id), false);
    n->start();
    msg::ControlReq control;
    control.op = msg::kOpFlush;
    control.cfg.alive = true;
    control.cfg.replica_timeout_ms = timeout_ms;
    n->control(control);
  }
  ~ValidationFixture() { net.close(); n->shutdown(); }
  void deliver(msg::Kind kind, const auto& set) {
    auto env = std::make_shared<msg::Envelope>();
    env->kind = kind;
    set(*env);
    n->deliver(env);
    n->run_on([] {});
  }
  int view() { return n->run_on([&] { return n->current_view(); }); }
  int target() { return n->run_on([&] { return n->view_change_target(); }); }
  node::Status status(int seq) { return n->run_on([&] { return n->status_of(seq); }); }
  bool timer() { return n->run_on([&] { return n->view_change_timer_armed(); }); }
};

const std::vector<std::string> kValidationQuorum{"n1", "n2", "n3", "n4", "n5"};

msg::RequestPtr validation_request(int timestamp = 1) {
  auto req = std::make_shared<msg::Request>();
  req->client = "A";
  req->sender = "A";
  req->receiver = "B";
  req->type = msg::ReqType::kTransfer;
  req->timestamp = timestamp;
  req->amount = 0;
  req->sig = keys::sign_as(req->client, req->sign_bytes());
  req->seal();
  return req;
}

msg::PrePreparePtr validation_pp(int view, int seq, const msg::RequestPtr& req) {
  auto pp = std::make_shared<msg::PrePrepare>();
  pp->view = view;
  pp->seq = seq;
  pp->from = msg::leader_of(view);
  pp->req = req;
  pp->digest = req->digest;
  pp->sig = keys::sign_as(pp->from, pp->sign_bytes());
  return pp;
}

std::shared_ptr<msg::PrepareCert> validation_pc(const msg::PrePreparePtr& pp,
                                              const std::vector<std::string>& ids = kValidationQuorum) {
  auto cert = std::make_shared<msg::PrepareCert>();
  cert->view = pp->view;
  cert->seq = pp->seq;
  cert->digest = pp->digest;
  cert->from = pp->from;
  for (const auto& id : ids) {
    auto vote = std::make_shared<msg::Prepare>();
    vote->view = pp->view;
    vote->seq = pp->seq;
    vote->digest = pp->digest;
    vote->from = id;
    vote->sig = keys::sign_as(id, vote->sign_bytes());
    cert->prepares.push_back(vote);
  }
  cert->sig = keys::sign_as(cert->from, cert->sign_bytes());
  return cert;
}

msg::CommitCertPtr validation_cc(const msg::PrePreparePtr& pp,
                                const std::vector<std::string>& ids = kValidationQuorum) {
  auto cert = std::make_shared<msg::CommitCert>();
  cert->view = pp->view;
  cert->seq = pp->seq;
  cert->digest = pp->digest;
  cert->from = pp->from;
  for (const auto& id : ids) {
    auto vote = std::make_shared<msg::Commit>();
    vote->view = pp->view;
    vote->seq = pp->seq;
    vote->digest = pp->digest;
    vote->from = id;
    vote->sig = keys::sign_as(id, vote->sign_bytes());
    cert->commits.push_back(vote);
  }
  cert->sig = keys::sign_as(cert->from, cert->sign_bytes());
  return cert;
}

msg::Prepared validation_prepared(const msg::PrePreparePtr& pp) {
  msg::Prepared p;
  p.seq = pp->seq;
  p.view = pp->view;
  p.digest = pp->digest;
  p.pre_prep = pp;
  p.prepares = validation_pc(pp)->prepares;
  return p;
}

msg::Sig validation_threshold_sig(const std::vector<std::uint8_t>& statement) {
  auto group = tsig::quorum_key();
  REQUIRE(group.has_value());
  std::vector<tsig::Share> shares;
  for (int id = 1; id <= msg::kQuorum; ++id) {
    auto share = tsig::sign(**group, id, statement);
    REQUIRE(share.has_value());
    shares.push_back(*share);
  }
  auto signature = (*group)->combine(statement, shares);
  REQUIRE(signature.has_value());
  return *signature;
}

msg::CommitCertPtr validation_commit_proof(const msg::PrePreparePtr& pp, bool threshold) {
  auto cert = std::make_shared<msg::CommitCert>(*validation_cc(pp));
  if (threshold) {
    cert->commits.clear();
    cert->thresh_sig = validation_threshold_sig(msg::committed_statement(pp->epoch, pp->view, pp->seq, pp->digest));
    cert->sig = keys::sign_as(cert->from, cert->sign_bytes());
  }
  return cert;
}

msg::PrepareCertPtr validation_prepare_proof(const msg::PrePreparePtr& pp, bool threshold) {
  auto cert = validation_pc(pp);
  if (threshold) {
    cert->prepares.clear();
    cert->thresh_sig = validation_threshold_sig(msg::prepared_statement(pp->epoch, pp->view, pp->seq, pp->digest));
    cert->sig = keys::sign_as(cert->from, cert->sign_bytes());
  }
  return cert;
}

std::shared_ptr<msg::ViewChange> validation_vc(const std::string& from, int target,
                                            std::vector<msg::Prepared> prepared = {}) {
  auto vc = std::make_shared<msg::ViewChange>();
  vc->from = from;
  vc->new_view = target;
  vc->p = std::move(prepared);
  vc->sig = keys::sign_as(from, vc->sign_bytes());
  return vc;
}

void deliver_vc(ValidationFixture& f, const std::string& from, int target) {
  f.deliver(msg::Kind::kViewChange, [&](msg::Envelope& e) { e.view_change = validation_vc(from, target); });
}

std::shared_ptr<msg::NewView> validation_nv(int view, const std::vector<msg::Prepared>& p = {}) {
  auto nv = std::make_shared<msg::NewView>();
  nv->view = view;
  nv->from = msg::leader_of(view);
  for (const auto& id : kValidationQuorum) nv->v.push_back(validation_vc(id, view, id == "n5" ? p : std::vector<msg::Prepared>{}));
  nv->o = node::Node::build_o(0, view, nv->v, nv->from, [&](const std::vector<std::uint8_t>& bytes) {
    return keys::sign_as(nv->from, bytes);
  });
  nv->sig = keys::sign_as(nv->from, nv->sign_bytes());
  return nv;
}

void commit_slot(ValidationFixture& f, const msg::PrePreparePtr& pp) {
  f.deliver(msg::Kind::kPrePrepare, [&](msg::Envelope& e) { e.pre_prepare = pp; });
  f.deliver(msg::Kind::kPrepareCert, [&](msg::Envelope& e) { e.prepare_cert = validation_pc(pp); });
  f.deliver(msg::Kind::kCommitCert, [&](msg::Envelope& e) { e.commit_cert = validation_cc(pp); });
}

}  // namespace

TEST_SUITE("protocol") {

// Outer messages remain correctly signed even in negative cases. The proof
// must be checked as an independent quorum/full signature over the P entry's
// exact epoch, view, sequence and digest, not trusted because its carrier signed.
TEST_CASE("nested threshold prepare proofs are verified in view-change and new-view") {
  constexpr int epoch = 7;
  auto req = std::make_shared<msg::Request>(*validation_request());
  req->epoch = epoch;
  req->amount = 1;
  req->sig = keys::sign_as(req->client, req->sign_bytes());
  req->seal();
  auto pp = std::make_shared<msg::PrePrepare>(*validation_pp(1, 1, req));
  pp->epoch = epoch;
  pp->sig = keys::sign_as(pp->from, pp->sign_bytes());

  for (bool fast : {false, true}) {
    CAPTURE(fast);
    auto group = fast ? tsig::full_key() : tsig::quorum_key();
    REQUIRE(group.has_value());
    for (const std::string variant : {"valid", "mutated", "missing", "wrong-seq", "wrong-view", "wrong-digest", "wrong-epoch"}) {
      CAPTURE(variant);
      int e = epoch;
      int v = pp->view;
      int s = pp->seq;
      std::string d = pp->digest;
      if (variant == "wrong-seq") ++s;
      if (variant == "wrong-view") ++v;
      if (variant == "wrong-epoch") ++e;
      if (variant == "wrong-digest") d = validation_request(2)->digest;
      const auto stmt = fast ? msg::all_prepared_statement(e, v, s, d) : msg::prepared_statement(e, v, s, d);
      std::vector<tsig::Share> shares;
      for (int id = 1; id <= (fast ? msg::kN : msg::kQuorum); ++id) {
        const auto share = tsig::sign(**group, id, stmt);
        REQUIRE(share.has_value());
        shares.push_back(*share);
      }
      const auto combined = (*group)->combine(stmt, shares);
      REQUIRE(combined.has_value());
      REQUIRE((*group)->verify(stmt, *combined));
      msg::Prepared p;
      p.seq = pp->seq;
      p.view = pp->view;
      p.digest = pp->digest;
      p.pre_prep = pp;
      p.thresh_sig = *combined;
      if (variant == "mutated") p.thresh_sig = keys::corrupt(p.thresh_sig);
      if (variant == "missing") p.thresh_sig.clear();

      auto nv = std::make_shared<msg::NewView>();
      nv->epoch = epoch;
      nv->view = 3;
      nv->from = "n3";
      msg::ViewChangePtr carrying;
      for (const auto& id : kValidationQuorum) {
        auto vc = validation_vc(id, 3, id == "n5" ? std::vector<msg::Prepared>{p} : std::vector<msg::Prepared>{});
        vc->epoch = epoch;
        vc->sig = keys::sign_as(id, vc->sign_bytes());
        if (id == "n5") carrying = vc;
        nv->v.push_back(vc);
      }
      nv->o = node::Node::build_o(epoch, 3, nv->v, "n3", [](const auto& bytes) { return keys::sign_as("n3", bytes); });
      nv->sig = keys::sign_as("n3", nv->sign_bytes());
      REQUIRE(keys::check(*req));
      REQUIRE(keys::check(*pp));
      REQUIRE(keys::check(*carrying));
      REQUIRE(keys::check(*nv));

      for (bool nested_in_new_view : {false, true}) {
        CAPTURE(nested_in_new_view);
        ValidationFixture f;
        msg::ControlReq reset;
        reset.op = msg::kOpFlush;
        reset.cfg.alive = true;
        reset.cfg.epoch = epoch;
        reset.cfg.replica_timeout_ms = 60000;
        reset.cfg.threshold_signatures = true;
        reset.cfg.fast_path_wait_ms = 100;
        f.n->control(reset);
        if (nested_in_new_view) {
          f.deliver(msg::Kind::kNewView, [&](msg::Envelope& env) { env.new_view = nv; });
        } else {
          // Two valid empty VCs cannot cause joining; the carrying VC is the
          // third distinct vote iff its nested certificate passes validation.
          for (const auto& from : {"n1", "n2"}) {
            auto empty = validation_vc(from, 3);
            empty->epoch = epoch;
            empty->sig = keys::sign_as(from, empty->sign_bytes());
            f.deliver(msg::Kind::kViewChange, [&](msg::Envelope& env) { env.view_change = empty; });
          }
          REQUIRE(f.target() == 0);
          f.deliver(msg::Kind::kViewChange, [&](msg::Envelope& env) { env.view_change = carrying; });
        }
        const bool accepted = nested_in_new_view ? f.view() == 3 : f.target() == 3;
        CHECK(accepted == (variant == "valid"));
        if (variant != "valid") {
          CHECK(f.view() == 1);
          CHECK(f.status(1) == node::Status::kNone);
          msg::ControlReq inspect;
          inspect.op = msg::kOpPrintLog;
          const auto report = f.n->control(inspect);
          if (variant != "missing") CHECK(report.stats.invalid_sigs > 0);
        } else if (nested_in_new_view) {
          CHECK(f.status(1) == node::Status::kPP);
          CHECK(f.n->run_on([&] { return f.n->last_executed(); }) == 0);
        }
      }

      if (variant == "valid") {
        ValidationFixture f;
        msg::ControlReq reset;
        reset.op = msg::kOpFlush;
        reset.cfg.alive = true;
        reset.cfg.epoch = epoch;
        reset.cfg.replica_timeout_ms = 60000;
        reset.cfg.threshold_signatures = true;
        reset.cfg.fast_path_wait_ms = 100;
        f.n->control(reset);
        auto other = std::make_shared<msg::Request>(*req);
        other->amount = 2;
        other->sig = keys::sign_as(other->client, other->sign_bytes());
        other->seal();
        auto wrong_o = std::make_shared<msg::PrePrepare>(*validation_pp(3, 1, other));
        wrong_o->epoch = epoch;
        wrong_o->sig = keys::sign_as("n3", wrong_o->sign_bytes());
        nv->o[0] = wrong_o;
        nv->sig = keys::sign_as("n3", nv->sign_bytes());
        REQUIRE(keys::check(*wrong_o));
        REQUIRE(keys::check(*nv));
        f.deliver(msg::Kind::kNewView, [&](msg::Envelope& env) { env.new_view = nv; });
        CHECK(f.view() == 1);
        CHECK(f.status(1) == node::Status::kNone);
        msg::ControlReq inspect;
        inspect.op = msg::kOpPrintLog;
        const auto report = f.n->control(inspect);
        CHECK(report.stats.rejected > 0);
        CHECK(report.stats.invalid_sigs == 0);
      }
    }
  }
}

TEST_CASE("only configured replicas count toward prepare commit and view-change quorums") {
  for (const auto& outsider : {"A", "client", "n8"}) {
    CAPTURE(outsider);
    ValidationFixture f;
    const auto pp = validation_pp(1, 1, validation_request());
    const std::vector<std::string> ids{"n1", "n2", "n3", "n4", outsider};
    f.deliver(msg::Kind::kPrePrepare, [&](msg::Envelope& e) { e.pre_prepare = pp; });
    f.deliver(msg::Kind::kPrepareCert, [&](msg::Envelope& e) { e.prepare_cert = validation_pc(pp, ids); });
    CHECK(f.status(1) == node::Status::kPP);
    f.deliver(msg::Kind::kPrepareCert, [&](msg::Envelope& e) { e.prepare_cert = validation_pc(pp); });
    REQUIRE(f.status(1) == node::Status::kP);
    f.deliver(msg::Kind::kCommitCert, [&](msg::Envelope& e) { e.commit_cert = validation_cc(pp, ids); });
    CHECK(f.status(1) == node::Status::kP);
    deliver_vc(f, "n1", 2);
    deliver_vc(f, "n2", 2);
    deliver_vc(f, outsider, 2);
    CHECK(f.target() == 0);
    deliver_vc(f, "n3", 2);
    CHECK(f.target() == 2);
  }
}

TEST_CASE("prepare certificates require a matching locally accepted proposal") {
  ValidationFixture f;
  const auto req = validation_request();
  const auto pp = validation_pp(1, 1, req);
  auto cert = validation_pc(pp);
  SUBCASE("no local proposal") {}
  SUBCASE("different local sequence") {
    f.deliver(msg::Kind::kPrePrepare, [&](msg::Envelope& e) { e.pre_prepare = validation_pp(1, 2, req); });
  }
  SUBCASE("conflicting local request") {
    f.deliver(msg::Kind::kPrePrepare, [&](msg::Envelope& e) { e.pre_prepare = validation_pp(1, 1, validation_request(2)); });
  }
  SUBCASE("invalid local proposal signature") {
    auto bad = std::make_shared<msg::PrePrepare>(*pp);
    bad->sig.clear();
    f.deliver(msg::Kind::kPrePrepare, [&](msg::Envelope& e) { e.pre_prepare = bad; });
  }
  f.deliver(msg::Kind::kPrepareCert, [&](msg::Envelope& e) { e.prepare_cert = cert; });
  CHECK(f.status(1) < node::Status::kP);
  CHECK(f.n->run_on([&] { return f.n->prepared_certificates(0).empty(); }));
}

TEST_CASE("commit certificates require a current-view local prepare proof") {
  for (bool threshold : {false, true}) {
    CAPTURE(threshold);
    ValidationFixture f;
    const auto pp = validation_pp(1, 1, validation_request());
    f.deliver(msg::Kind::kPrePrepare, [&](msg::Envelope& e) { e.pre_prepare = pp; });
    const auto commit = validation_commit_proof(pp, threshold);
    f.deliver(msg::Kind::kCommitCert, [&](msg::Envelope& e) { e.commit_cert = commit; });
    CHECK(f.status(1) == node::Status::kPP);
    CHECK(f.n->run_on([&] { return f.n->last_executed(); }) == 0);
    CHECK(f.n->run_on([&] { return f.n->pending_count(); }) == 1);
    f.deliver(msg::Kind::kPrepareCert, [&](msg::Envelope& e) { e.prepare_cert = validation_prepare_proof(pp, threshold); });
    REQUIRE(f.status(1) == node::Status::kP);
    f.deliver(msg::Kind::kCommitCert, [&](msg::Envelope& e) { e.commit_cert = commit; });
    CHECK(f.status(1) == node::Status::kE);
    CHECK(f.n->run_on([&] { return f.n->last_executed(); }) == 1);
    CHECK(f.n->run_on([&] { return f.n->pending_count(); }) == 0);
  }
}

TEST_CASE("an executed status cannot substitute for cleared new-view prepare evidence") {
  for (bool threshold : {false, true}) {
    CAPTURE(threshold);
    ValidationFixture f;
    const auto old = validation_pp(1, 1, validation_request());
    commit_slot(f, old);
    REQUIRE(f.status(1) == node::Status::kE);
    const auto nv = validation_nv(2, {validation_prepared(old)});
    f.deliver(msg::Kind::kNewView, [&](msg::Envelope& e) { e.new_view = nv; });
    REQUIRE(f.view() == 2);
    REQUIRE(f.status(1) == node::Status::kE);
    REQUIRE(f.n->run_on([&] { return f.n->log_entries().at(1).proof.empty() && f.n->log_entries().at(1).proof_sig.empty(); }));
    CHECK(f.n->run_on([&] { return f.n->log_entries().at(1).prepared_view; }) == 1);
    const auto rejected = f.n->run_on([&] { return f.n->counters().rejected; });
    f.deliver(msg::Kind::kCommitCert, [&](msg::Envelope& e) { e.commit_cert = validation_commit_proof(nv->o.front(), threshold); });
    CHECK(f.n->run_on([&] { return f.n->counters().rejected; }) == rejected + 1);
    CHECK(f.n->run_on([&] { return f.n->log_entries().at(1).prepared_view; }) == 1);
    f.deliver(msg::Kind::kPrepareCert, [&](msg::Envelope& e) { e.prepare_cert = validation_prepare_proof(nv->o.front(), threshold); });
    CHECK(f.n->run_on([&] { return f.n->log_entries().at(1).prepared_view; }) == 2);
  }
}

TEST_CASE("view-change P contains unique slots strictly before the target view") {
  ValidationFixture f;
  auto p = validation_prepared(validation_pp(1, 1, validation_request()));
  std::vector<msg::Prepared> entries{p};
  SUBCASE("duplicate prepared slot") { entries.push_back(p); }
  SUBCASE("prepared evidence from the target view") { entries = {validation_prepared(validation_pp(2, 1, validation_request()))}; }
  SUBCASE("prepared evidence from a future view") { entries = {validation_prepared(validation_pp(3, 1, validation_request()))}; }
  const auto nv = validation_nv(2, entries);
  f.deliver(msg::Kind::kNewView, [&](msg::Envelope& e) { e.new_view = nv; });
  CHECK(f.view() == 1);
  CHECK(f.status(1) == node::Status::kNone);
}

TEST_CASE("NEW-VIEW rejects a correctly signed O proposal from another view and missing entries") {
  ValidationFixture f;
  const auto pp = validation_pp(1, 1, validation_request());
  auto nv = validation_nv(2, {validation_prepared(pp)});
  SUBCASE("wrong proposal view") { nv->o.front() = pp; }
  SUBCASE("missing O entry") { nv->o.front().reset(); }
  SUBCASE("missing V entry") { nv->v.front().reset(); }
  nv->sig = keys::sign_as(nv->from, nv->sign_bytes());
  f.deliver(msg::Kind::kNewView, [&](msg::Envelope& e) { e.new_view = nv; });
  CHECK(f.view() == 1);
  CHECK(f.status(1) == node::Status::kNone);
}

TEST_CASE("mixed higher targets count distinct other replicas and join their minimum") {
  ValidationFixture f;
  SUBCASE("the local identity cannot supply the third remote report") {
    deliver_vc(f, "n1", 2);
    deliver_vc(f, "n2", 3);
    deliver_vc(f, "n7", 4);
    CHECK(f.target() == 0);
    deliver_vc(f, "n3", 4);
    CHECK(f.target() == 2);
  }
  SUBCASE("repeated reports from one sender count once at its highest target") {
    deliver_vc(f, "n1", 2);
    deliver_vc(f, "n1", 3);
    deliver_vc(f, "n1", 4);
    deliver_vc(f, "n2", 5);
    CHECK(f.target() == 0);
    deliver_vc(f, "n3", 6);
    CHECK(f.target() == 4);
  }
  CHECK_FALSE(f.timer());
  CHECK(f.n->run_on([&] { return f.n->consecutive_rounds(); }) == 0);
}

TEST_CASE("a view-change round timer starts only after five matching targets") {
  ValidationFixture f("n7", 150);
  for (const auto& id : {"n1", "n2", "n3"}) deliver_vc(f, id, 2);
  REQUIRE(f.target() == 2);
  REQUIRE_FALSE(f.timer());
  std::this_thread::sleep_for(Millis{220});
  CHECK(f.target() == 2);
  CHECK(f.n->run_on([&] { return f.n->consecutive_rounds(); }) == 0);
  deliver_vc(f, "n4", 2);
  REQUIRE(f.timer());
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
  while (f.target() == 2 && std::chrono::steady_clock::now() < deadline) std::this_thread::sleep_for(Millis{5});
  CHECK(f.target() == 3);
  CHECK(f.n->run_on([&] { return f.n->consecutive_rounds(); }) == 1);
  CHECK_FALSE(f.timer());
}

TEST_CASE("stable primary does not start a view change on an ordinary pending request timeout") {
  ValidationFixture primary("n1", 120);
  ValidationFixture backup("n2", 120);
  const auto req = validation_request();
  for (auto* f : {&primary, &backup})
    f->deliver(msg::Kind::kRequest, [&](msg::Envelope& e) { e.request = req; });
  CHECK_FALSE(primary.timer());
  REQUIRE(backup.timer());
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
  while (backup.target() == 0 && std::chrono::steady_clock::now() < deadline)
    std::this_thread::sleep_for(Millis{5});
  CHECK(backup.target() == 2);
  CHECK(primary.target() == 0);
  CHECK(primary.n->run_on([&] { return primary.n->counters().view_changes_sent; }) == 0);
  CHECK(primary.n->run_on([&] { return primary.n->pending_count(); }) == 1);
}

TEST_CASE("stable primary still joins remote view changes and runs a quorum-paced round timer") {
  ValidationFixture f("n1", 120);
  for (const auto& id : {"n3", "n4"}) deliver_vc(f, id, 2);
  CHECK(f.target() == 0);
  deliver_vc(f, "n5", 2);
  REQUIRE(f.target() == 2);
  CHECK_FALSE(f.timer());
  CHECK_FALSE(f.n->run_on([&] { return f.n->awaiting_view_progress(); }));
  deliver_vc(f, "n6", 2);
  REQUIRE(f.timer());
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
  while (f.target() == 2 && std::chrono::steady_clock::now() < deadline)
    std::this_thread::sleep_for(Millis{5});
  CHECK(f.target() == 3);
  CHECK(f.n->run_on([&] { return f.n->consecutive_rounds(); }) == 1);
  CHECK_FALSE(f.timer());
}

TEST_CASE("new primary watchdog survives empty NEW-VIEW until fresh execution") {
  ValidationFixture f("n2", 120);
  f.deliver(msg::Kind::kNewView, [&](msg::Envelope& e) { e.new_view = validation_nv(2); });
  REQUIRE(f.view() == 2);
  REQUIRE(f.n->run_on([&] { return f.n->pending_count(); }) == 0);
  REQUIRE(f.n->run_on([&] { return f.n->awaiting_view_progress(); }));
  REQUIRE(f.timer());
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
  while (f.target() == 0 && std::chrono::steady_clock::now() < deadline)
    std::this_thread::sleep_for(Millis{5});
  CHECK(f.target() == 3);
  CHECK_FALSE(f.n->run_on([&] { return f.n->awaiting_view_progress(); }));
}

TEST_CASE("new primary watchdog ignores no-op execution and stops after fresh client execution") {
  ValidationFixture f("n2");
  const auto first = validation_request(1);
  const auto second = validation_request(2);
  f.deliver(msg::Kind::kNewView, [&](msg::Envelope& e) {
    e.new_view = validation_nv(2, {validation_prepared(validation_pp(1, 2, first))});
  });
  f.deliver(msg::Kind::kRequest, [&](msg::Envelope& e) { e.request = second; });
  REQUIRE(f.n->run_on([&] { return f.n->pending_count(); }) == 2);
  REQUIRE(f.timer());
  const int generation = f.n->run_on([&] { return f.n->view_change_timer_generation(); });
  const auto no_op = f.n->run_on([&] { return f.n->log_entries().at(1).pre_prep; });
  REQUIRE(no_op->req->type == msg::ReqType::kNoOp);
  commit_slot(f, no_op);
  CHECK(f.status(1) == node::Status::kE);
  CHECK(f.n->run_on([&] { return f.n->awaiting_view_progress(); }));
  CHECK(f.n->run_on([&] { return f.n->view_change_timer_generation(); }) == generation);
  commit_slot(f, validation_pp(2, 2, first));
  CHECK(f.status(2) == node::Status::kE);
  CHECK_FALSE(f.n->run_on([&] { return f.n->awaiting_view_progress(); }));
  CHECK(f.n->run_on([&] { return f.n->pending_count(); }) == 1);
  CHECK_FALSE(f.timer());
  CHECK(f.target() == 0);
}

TEST_CASE("new primary watchdog preserves its deadline across duplicate and stale entries and resets on flush") {
  ValidationFixture f("n2");
  const auto executed = validation_request(2);
  const auto old_pp = validation_pp(1, 1, executed);
  commit_slot(f, old_pp);
  REQUIRE(f.status(1) == node::Status::kE);
  f.deliver(msg::Kind::kNewView, [&](msg::Envelope& e) {
    e.new_view = validation_nv(2, {validation_prepared(old_pp)});
  });
  REQUIRE(f.timer());
  const int generation = f.n->run_on([&] { return f.n->view_change_timer_generation(); });
  commit_slot(f, validation_pp(2, 2, executed));
  commit_slot(f, validation_pp(2, 3, validation_request(1)));
  CHECK(f.n->run_on([&] { return f.n->last_executed(); }) == 3);
  CHECK(f.n->run_on([&] { return f.n->counters().executed; }) == 1);
  CHECK(f.n->run_on([&] { return f.n->awaiting_view_progress(); }));
  CHECK(f.n->run_on([&] { return f.n->view_change_timer_generation(); }) == generation);
  CHECK(f.timer());
  msg::ControlReq reset;
  reset.op = msg::kOpFlush;
  reset.cfg.alive = true;
  f.n->control(reset);
  CHECK_FALSE(f.n->run_on([&] { return f.n->awaiting_view_progress(); }));
  CHECK_FALSE(f.timer());
}

TEST_CASE("backoff exceeds eight seconds and saturates without timer overflow") {
  CHECK(node::backed_off_timeout(Millis{1000}, 6) == Millis{64000});
  CHECK(node::backed_off_timeout(Millis{1000}, 1000) == Millis::max());
  CHECK(node::backed_off_timeout(Millis::max(), 1) == Millis::max());
  common::Loop loop;
  std::atomic<bool> huge_fired{false};
  std::atomic<bool> short_fired{false};
  loop.start();
  const auto huge = loop.after(Millis::max(), [&] { huge_fired.store(true); });
  loop.after(Millis{10}, [&] { short_fired.store(true); });
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (!short_fired.load() && std::chrono::steady_clock::now() < deadline) std::this_thread::sleep_for(Millis{5});
  loop.cancel(huge);
  loop.stop();
  CHECK(short_fired.load());
  CHECK_FALSE(huge_fired.load());
}

TEST_CASE("the live sequence window advances during checkpoint-free execution") {
  ValidationFixture f;
  const auto far = validation_pp(1, node::kSequenceWindow + 1, validation_request());
  f.deliver(msg::Kind::kPrePrepare, [&](msg::Envelope& e) { e.pre_prepare = far; });
  f.deliver(msg::Kind::kPrepareCert, [&](msg::Envelope& e) { e.prepare_cert = validation_pc(far); });
  CHECK(f.status(far->seq) == node::Status::kNone);
  for (int seq = 1; seq <= node::kSequenceWindow + 2; ++seq) {
    const auto pp = validation_pp(1, seq, validation_request(seq));
    commit_slot(f, pp);
    REQUIRE(f.status(seq) == node::Status::kE);
  }
  CHECK(f.n->run_on([&] { return f.n->log_entries().size(); }) == static_cast<std::size_t>(node::kSequenceWindow + 2));
  CHECK(f.n->run_on([&] { return f.n->stable_checkpoint(); }) == 0);
}

TEST_CASE("execution drains a leader's pending request when the live window advances") {
  ValidationFixture f("n1");
  std::vector<msg::RequestPtr> requests;
  for (int seq = 1; seq <= node::kSequenceWindow + 1; ++seq) {
    requests.push_back(validation_request(seq));
    f.deliver(msg::Kind::kRequest, [&](msg::Envelope& e) { e.request = requests.back(); });
  }
  REQUIRE(f.n->run_on([&] { return f.n->current_seq_counter(); }) == node::kSequenceWindow);
  REQUIRE(f.status(node::kSequenceWindow + 1) == node::Status::kNone);
  commit_slot(f, validation_pp(1, 1, requests.front()));
  CHECK(f.status(1) == node::Status::kE);
  CHECK(f.n->run_on([&] { return f.n->current_seq_counter(); }) == node::kSequenceWindow + 1);
  CHECK(f.status(node::kSequenceWindow + 1) == node::Status::kPP);
  CHECK(f.n->run_on([&] { return f.n->log_entries().at(node::kSequenceWindow + 1).digest; }) == requests.back()->digest);
}

TEST_CASE("certified recovery extends beyond a lagging replica's live window") {
  ValidationFixture f;
  const int seq = node::kSequenceWindow + 1;
  const auto pp = validation_pp(1, seq, validation_request());
  const auto nv = validation_nv(2, {validation_prepared(pp)});
  REQUIRE(nv->o.size() == static_cast<std::size_t>(seq));
  f.deliver(msg::Kind::kNewView, [&](msg::Envelope& e) { e.new_view = nv; });
  REQUIRE(f.view() == 2);
  f.deliver(msg::Kind::kPrepareCert, [&](msg::Envelope& e) { e.prepare_cert = validation_pc(nv->o.back()); });
  CHECK(f.status(seq) == node::Status::kP);
}

TEST_CASE("the new leader does not assign a recovered request to a second slot") {
  ValidationFixture f("n2");
  const auto pp = validation_pp(1, 1, validation_request());
  const auto nv = validation_nv(2, {validation_prepared(pp)});
  f.deliver(msg::Kind::kNewView, [&](msg::Envelope& e) { e.new_view = nv; });
  REQUIRE(f.view() == 2);
  CHECK(f.n->run_on([&] { return f.n->current_seq_counter(); }) == 1);
  CHECK(f.n->run_on([&] { return f.n->log_entries().size(); }) == 1);
  f.deliver(msg::Kind::kRequest, [&](msg::Envelope& e) { e.request = pp->req; });
  CHECK(f.n->run_on([&] { return f.n->current_seq_counter(); }) == 1);
}

}  // TEST_SUITE
