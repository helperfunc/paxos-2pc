// The replica state machine, driven message by message. These are the ports of
// the Go project's node tests.
#include "doctest.h"

#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "keys/keys.hpp"
#include "msg/msg.hpp"
#include "node/node.hpp"
#include "transport/mem.hpp"

TEST_SUITE("protocol") {

namespace {

// Fixture owns a network and one live, flushed replica.
struct Fixture {
  transport::MemNetwork net;
  std::unique_ptr<node::Node> n;

  explicit Fixture(const std::string& id, msg::AttackSpec attacks = {}, int timeout_ms = 60000) {
    n = std::make_unique<node::Node>(id, net.endpoint(id), false);
    n->start();
    msg::ControlReq req;
    req.op = msg::kOpFlush;
    req.cfg.alive = true;
    req.cfg.replica_timeout_ms = timeout_ms;
    req.cfg.attacks = std::move(attacks);
    n->control(req);
  }
  ~Fixture() {
    net.close();
    n->shutdown();
  }
  Fixture(const Fixture&) = delete;
  Fixture& operator=(const Fixture&) = delete;

  // settle waits until everything already posted has been processed.
  void settle() { n->run_on([] { return 0; }); }

  node::Status status_of(int seq) {
    return n->run_on([&] { return n->status_of(seq); });
  }
  int balance_of(const std::string& c) {
    return n->run_on([&] { return n->balance_of(c); });
  }
  int view() {
    return n->run_on([&] { return n->current_view(); });
  }
  msg::NodeStats stats() {
    return n->run_on([&] { return n->counters(); });
  }
  void deliver(msg::Kind kind, const auto& setter) {
    auto env = std::make_shared<msg::Envelope>();
    env->kind = kind;
    setter(*env);
    n->deliver(env);
    settle();
  }
};

msg::RequestPtr transfer_request(const std::string& c, const std::string& from, const std::string& to, int amount,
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

msg::PrePreparePtr pre_prepare(const std::string& leader, int view, int seq, const msg::RequestPtr& req) {
  auto pp = std::make_shared<msg::PrePrepare>();
  pp->view = view;
  pp->seq = seq;
  pp->digest = req->digest;
  pp->req = req;
  pp->from = leader;
  pp->sig = keys::sign_as(leader, pp->sign_bytes());
  return pp;
}

std::vector<msg::PreparePtr> prepares_of(int view, int seq, const std::string& digest,
                                         const std::vector<std::string>& from) {
  std::vector<msg::PreparePtr> out;
  for (const auto& f : from) {
    auto p = std::make_shared<msg::Prepare>();
    p->view = view;
    p->seq = seq;
    p->digest = digest;
    p->from = f;
    p->sig = keys::sign_as(f, p->sign_bytes());
    out.push_back(p);
  }
  return out;
}

std::shared_ptr<msg::PrepareCert> prepare_cert(const std::string& leader, const msg::PrePreparePtr& pp,
                                               const std::vector<std::string>& from) {
  auto c = std::make_shared<msg::PrepareCert>();
  c->view = pp->view;
  c->seq = pp->seq;
  c->digest = pp->digest;
  c->prepares = prepares_of(pp->view, pp->seq, pp->digest, from);
  c->from = leader;
  c->sig = keys::sign_as(leader, c->sign_bytes());
  return c;
}

msg::CommitCertPtr commit_cert(const std::string& leader, int view, int seq, const std::string& digest,
                               const std::vector<std::string>& from) {
  auto cc = std::make_shared<msg::CommitCert>();
  cc->view = view;
  cc->seq = seq;
  cc->digest = digest;
  for (const auto& f : from) {
    auto c = std::make_shared<msg::Commit>();
    c->view = view;
    c->seq = seq;
    c->digest = digest;
    c->from = f;
    c->sig = keys::sign_as(f, c->sign_bytes());
    cc->commits.push_back(c);
  }
  cc->from = leader;
  cc->sig = keys::sign_as(leader, cc->sign_bytes());
  return cc;
}

const std::vector<std::string>& quorum_ids() {
  static const std::vector<std::string> ids{"n1", "n2", "n3", "n4", "n5"};
  return ids;
}

void deliver_pp(Fixture& f, const msg::PrePreparePtr& pp) {
  f.deliver(msg::Kind::kPrePrepare, [&](msg::Envelope& e) { e.pre_prepare = pp; });
}

// prepared_entry is one P-set entry: the pre-prepare plus the quorum of
// prepares that proves the slot was prepared in that view.
msg::Prepared prepared_entry(int seq, int view, const msg::RequestPtr& req, const std::string& leader) {
  msg::Prepared p;
  p.seq = seq;
  p.view = view;
  p.digest = req->digest;
  p.pre_prep = pre_prepare(leader, view, seq, req);
  p.prepares = prepares_of(view, seq, req->digest, quorum_ids());
  return p;
}

// new_view builds a NEW-VIEW that a replica will accept: a quorum of
// view-change messages, one of them carrying p, and the O set recomputed from
// them.
msg::NewViewPtr new_view(int view, const std::string& leader, const std::vector<msg::Prepared>& p) {
  std::vector<msg::ViewChangePtr> v;
  for (const auto& id : quorum_ids()) {
    auto vc = std::make_shared<msg::ViewChange>();
    vc->new_view = view;
    vc->from = id;
    if (id == "n5") vc->p = p;
    vc->sig = keys::sign_as(id, vc->sign_bytes());
    v.push_back(vc);
  }
  auto nv = std::make_shared<msg::NewView>();
  nv->view = view;
  nv->v = v;
  nv->from = leader;
  nv->o = node::Node::build_o(0, view, v, leader,
                              [&](const std::vector<std::uint8_t>& body) { return keys::sign_as(leader, body); });
  nv->sig = keys::sign_as(leader, nv->sign_bytes());
  return nv;
}

// join_view_change delivers the f+1 view-change messages for target that make a
// replica join a round its own timer has not called for. It is the message-level
// way into begin_view_change, which is private.
void join_view_change(Fixture& f, int target) {
  for (const auto& id : {"n4", "n5", "n6"}) {
    auto vc = std::make_shared<msg::ViewChange>();
    vc->new_view = target;
    vc->from = id;
    vc->sig = keys::sign_as(id, vc->sign_bytes());
    f.deliver(msg::Kind::kViewChange, [&](msg::Envelope& e) { e.view_change = vc; });
  }
}

// Capture records everything a replica sends to one peer, so a test can read the
// messages it broadcast rather than reaching into its state. The buffer is held
// by shared_ptr because the sink outlives the Capture: the replica keeps sending
// until its fixture closes the network.
struct Capture {
  struct State {
    std::mutex mu;
    std::vector<msg::EnvelopePtr> seen;
  };
  std::shared_ptr<State> st = std::make_shared<State>();

  Capture(transport::MemNetwork& net, const std::string& peer) {
    net.endpoint(peer)->set_sink([s = st](msg::EnvelopePtr env) {
      std::lock_guard<std::mutex> lk(s->mu);
      s->seen.push_back(std::move(env));
    });
  }
  std::vector<msg::ViewChangePtr> view_changes(int target) const {
    std::lock_guard<std::mutex> lk(st->mu);
    std::vector<msg::ViewChangePtr> out;
    for (const auto& env : st->seen)
      if (env->kind == msg::Kind::kViewChange && env->view_change && env->view_change->new_view == target)
        out.push_back(env->view_change);
    return out;
  }
  std::vector<msg::PrePreparePtr> pre_prepares(int target_view) const {
    std::lock_guard<std::mutex> lk(st->mu);
    std::vector<msg::PrePreparePtr> out;
    for (const auto& env : st->seen)
      if (env->kind == msg::Kind::kPrePrepare && env->pre_prepare && env->pre_prepare->view == target_view)
        out.push_back(env->pre_prepare);
    return out;
  }
};

}  // namespace

TEST_CASE("equivocation routes overlapping consecutive pairs and preserves the primary high branch") {
  msg::AttackSpec attack;
  attack.equiv = {"n6", "n7"};
  Fixture f("n1", attack);
  std::vector<std::unique_ptr<Capture>> captures;
  for (const auto& id : {"n2", "n3", "n4", "n5", "n6", "n7"})
    captures.push_back(std::make_unique<Capture>(f.net, id));
  const std::vector<msg::RequestPtr> requests{
      transfer_request("A", "A", "J", 1, 1), transfer_request("B", "B", "I", 1, 2),
      transfer_request("C", "C", "H", 1, 3), transfer_request("D", "D", "G", 1, 4)};
  for (const auto& req : requests)
    f.deliver(msg::Kind::kRequest, [&](msg::Envelope& e) { e.request = req; });
  // Retransmitting a pending request must not consume another pair.
  f.deliver(msg::Kind::kRequest, [&](msg::Envelope& e) { e.request = requests[0]; });
  for (std::size_t peer = 0; peer < captures.size(); ++peer) {
    const auto sent = captures[peer]->pre_prepares(1);
    REQUIRE(sent.size() == requests.size());
    for (std::size_t i = 0; i < sent.size(); ++i) {
      CHECK(sent[i]->seq == static_cast<int>(i) + (peer < 4 ? 2 : 1));
      CHECK(sent[i]->digest == requests[i]->digest);
      CHECK(keys::check(*sent[i]));
    }
  }
  const auto log = f.n->run_on([&] { return f.n->log_entries(); });
  REQUIRE(log.size() == 4);
  for (std::size_t i = 0; i < requests.size(); ++i) {
    const auto& inst = log.at(static_cast<int>(i) + 2);
    CHECK(inst.digest == requests[i]->digest);
    CHECK(inst.prepares.size() == 1);
    CHECK(inst.prepares.at("n1")->digest == requests[i]->digest);
  }
  CHECK(f.n->run_on([&] { return f.n->current_seq_counter(); }) == 5);

  SUBCASE("flush resets the overlapping cursor") {
    msg::ControlReq reset;
    reset.op = msg::kOpFlush;
    reset.cfg.alive = true;
    reset.cfg.replica_timeout_ms = 60000;
    reset.cfg.attacks = attack;
    f.n->control(reset);
    f.deliver(msg::Kind::kRequest, [&](msg::Envelope& e) { e.request = requests[0]; });
    CHECK(captures[4]->pre_prepares(1).back()->seq == 1);
    CHECK(captures[0]->pre_prepares(1).back()->seq == 2);
    CHECK(f.n->run_on([&] { return f.n->current_seq_counter(); }) == 2);
  }
  SUBCASE("a new view initializes the cursor above its recovered high slot") {
    // n1 leads again in view 8. A is recovered at 10; pending B, C and D
    // must begin above O, instead of reusing the prior view's low cursor 5.
    const auto nv = new_view(8, "n1", {prepared_entry(10, 1, requests[0], "n1")});
    f.deliver(msg::Kind::kNewView, [&](msg::Envelope& e) { e.new_view = nv; });
    REQUIRE(f.view() == 8);
    const auto low = captures[4]->pre_prepares(8);
    const auto high = captures[0]->pre_prepares(8);
    REQUIRE(low.size() == 3);
    REQUIRE(high.size() == 3);
    for (std::size_t i = 0; i < low.size(); ++i) {
      CHECK(low[i]->seq == 11 + static_cast<int>(i));
      CHECK(high[i]->seq == 12 + static_cast<int>(i));
      CHECK(low[i]->digest == requests[i + 1]->digest);
      CHECK(high[i]->digest == requests[i + 1]->digest);
    }
    CHECK(f.n->run_on([&] { return f.n->current_seq_counter(); }) == 14);
  }
}

TEST_CASE("equivocation recipients reject a same-view overlapping prepare and commit certificate") {
  for (const auto& id : {"n6", "n7"}) {
    Fixture f(id);
    const auto a = transfer_request("A", "A", "J", 1, 1);
    const auto b = transfer_request("B", "B", "I", 1, 2);
    deliver_pp(f, pre_prepare("n1", 1, 1, a));
    deliver_pp(f, pre_prepare("n1", 1, 2, b));
    const auto conflict = pre_prepare("n1", 1, 2, a);
    f.deliver(msg::Kind::kPrepareCert,
              [&](msg::Envelope& e) { e.prepare_cert = prepare_cert("n1", conflict, quorum_ids()); });
    f.deliver(msg::Kind::kCommitCert,
              [&](msg::Envelope& e) { e.commit_cert = commit_cert("n1", 1, 2, a->digest, quorum_ids()); });
    CHECK(f.status_of(1) == node::Status::kPP);
    CHECK(f.status_of(2) == node::Status::kPP);
    CHECK(f.n->run_on([&] { return f.n->log_entries().at(2).digest; }) == b->digest);
    CHECK(f.n->run_on([&] { return f.n->log_entries().at(2).prepared_view; }) == 0);
    CHECK(f.n->run_on([&] { return f.n->last_executed(); }) == 0);
    CHECK(f.balance_of("A") == 10);
  }
}

TEST_CASE("equivocation certificates cannot preempt a later overlapping low proposal") {
  for (const auto& id : {"n6", "n7"}) {
    Fixture f(id);
    const auto a = transfer_request("A", "A", "J", 1, 1);
    const auto b = transfer_request("B", "B", "I", 1, 2);
    deliver_pp(f, pre_prepare("n1", 1, 1, a));
    const auto first = pre_prepare("n1", 1, 2, a);
    f.deliver(msg::Kind::kPrepareCert,
              [&](msg::Envelope& e) { e.prepare_cert = prepare_cert("n1", first, quorum_ids()); });
    REQUIRE(f.status_of(2) == node::Status::kNone);
    CHECK(f.n->run_on([&] { return f.n->pending_count(); }) == 1);
    deliver_pp(f, pre_prepare("n1", 1, 2, b));
    CHECK(f.status_of(2) == node::Status::kPP);
    CHECK(f.n->run_on([&] { return f.n->log_entries().at(2).digest; }) == b->digest);
    CHECK(f.n->run_on([&] { return f.n->prepared_certificates(0).empty(); }));
    CHECK(f.status_of(1) == node::Status::kPP);
    CHECK(f.n->run_on([&] { return f.n->last_executed(); }) == 0);
  }
}

TEST_CASE("case 5 targets carry no prepared certificates before NEW-VIEW") {
  const std::vector<msg::RequestPtr> requests{
      transfer_request("A", "A", "J", 1, 1), transfer_request("B", "B", "I", 1, 2),
      transfer_request("C", "C", "H", 1, 3), transfer_request("D", "D", "G", 1, 4)};
  for (const auto& id : {"n6", "n7"}) {
    CAPTURE(id);
    Fixture f(id, {}, 500);
    Capture next_leader(f.net, "n2");
    // The collector's high-branch evidence arrives before the next low PP.
    // It must neither insert the high request nor prevent the low PP arriving.
    for (int index = 0; index < 4; ++index) {
      const auto& request = requests[static_cast<std::size_t>(index)];
      deliver_pp(f, pre_prepare("n1", 1, index + 1, request));
      const auto high = pre_prepare("n1", 1, index + 2, request);
      f.deliver(msg::Kind::kPrepareCert,
                [&](msg::Envelope& e) { e.prepare_cert = prepare_cert("n1", high, quorum_ids()); });
      f.deliver(msg::Kind::kCommitCert,
                [&](msg::Envelope& e) { e.commit_cert = commit_cert("n1", 1, index + 2, request->digest, quorum_ids()); });
    }
    CHECK(f.n->run_on([&] { return f.n->pending_count(); }) == 4);
    CHECK(f.n->run_on([&] { return f.n->prepared_certificates(0).empty(); }));
    for (int seq = 1; seq <= 4; ++seq) {
      CHECK(f.status_of(seq) == node::Status::kPP);
      CHECK(f.n->run_on([&] { return f.n->log_entries().at(seq).digest; }) ==
            requests[static_cast<std::size_t>(seq - 1)]->digest);
    }
    CHECK(f.status_of(5) == node::Status::kNone);
    CHECK(f.n->run_on([&] { return f.n->last_executed(); }) == 0);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (next_leader.view_changes(2).empty() && std::chrono::steady_clock::now() < deadline)
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    const auto sent = next_leader.view_changes(2);
    REQUIRE(sent.size() == 1);
    CHECK(sent.front()->from == id);
    CHECK(sent.front()->p.empty());
  }
}

TEST_CASE("equivocation reserves both slots within the admission window") {
  msg::AttackSpec attack;
  attack.equiv = {"n6", "n7"};
  Fixture f("n1", attack);
  Capture low_capture(f.net, "n6");
  Capture high_capture(f.net, "n2");
  for (int timestamp = 1; timestamp <= node::kSequenceWindow; ++timestamp) {
    const auto req = transfer_request("A", "A", "J", 1, timestamp);
    f.deliver(msg::Kind::kRequest, [&](msg::Envelope& e) { e.request = req; });
  }
  const auto low = low_capture.pre_prepares(1);
  const auto high = high_capture.pre_prepares(1);
  REQUIRE(low.size() == node::kSequenceWindow - 1);
  REQUIRE(high.size() == low.size());
  CHECK(low.back()->seq == node::kSequenceWindow - 1);
  CHECK(high.back()->seq == node::kSequenceWindow);
  CHECK(f.n->run_on([&] { return f.n->current_seq_counter(); }) == node::kSequenceWindow);
}

TEST_CASE("messages with invalid signatures are dropped and counted") {
  Fixture f("n2");
  auto req = transfer_request("A", "A", "B", 3, 1);
  auto pp = std::make_shared<msg::PrePrepare>(*pre_prepare("n1", 1, 1, req));
  pp->sig = keys::corrupt(pp->sig);
  deliver_pp(f, pp);
  CHECK(f.status_of(1) == node::Status::kNone);
  CHECK(f.stats().invalid_sigs == 1);

  // A well signed pre-prepare carrying a badly signed client request is
  // rejected too.
  auto req2 = std::make_shared<msg::Request>(*transfer_request("A", "A", "B", 3, 2));
  req2->sig = keys::corrupt(req2->sig);
  deliver_pp(f, pre_prepare("n1", 1, 2, req2));
  CHECK(f.status_of(2) == node::Status::kNone);
}

TEST_CASE("a pre-prepare from a replica that does not lead the view is rejected") {
  Fixture f("n2");
  auto req = transfer_request("A", "A", "B", 1, 1);
  deliver_pp(f, pre_prepare("n5", 1, 1, req));  // n5 does not lead view 1
  CHECK(f.status_of(1) == node::Status::kNone);
}

TEST_CASE("a second pre-prepare for the same slot does not overwrite the first") {
  Fixture f("n2");
  auto a = transfer_request("A", "A", "B", 1, 1);
  auto b = transfer_request("C", "C", "D", 1, 1);
  deliver_pp(f, pre_prepare("n1", 1, 1, a));
  deliver_pp(f, pre_prepare("n1", 1, 1, b));
  const std::string digest = f.n->run_on([&] { return f.n->log_entries().at(1).digest; });
  CHECK(digest == a->digest);
}

TEST_CASE("prepare certificate validation") {
  auto req = transfer_request("A", "A", "B", 1, 1);
  auto pp = pre_prepare("n1", 1, 1, req);

  SUBCASE("too few prepares") {
    Fixture f("n2");
    deliver_pp(f, pp);
    auto cert = prepare_cert("n1", pp, {"n1", "n2", "n3", "n4"});
    f.deliver(msg::Kind::kPrepareCert, [&](msg::Envelope& e) { e.prepare_cert = cert; });
    CHECK(f.status_of(1) == node::Status::kPP);
  }
  SUBCASE("a repeated sender does not count twice") {
    Fixture f("n2");
    deliver_pp(f, pp);
    auto cert = prepare_cert("n1", pp, {"n1", "n2", "n3", "n4", "n4"});
    f.deliver(msg::Kind::kPrepareCert, [&](msg::Envelope& e) { e.prepare_cert = cert; });
    CHECK(f.status_of(1) == node::Status::kPP);
  }
  SUBCASE("a forged prepare inside the certificate") {
    Fixture f("n2");
    deliver_pp(f, pp);
    auto cert = prepare_cert("n1", pp, quorum_ids());
    auto bad = std::make_shared<msg::Prepare>(*cert->prepares[2]);
    bad->sig = keys::corrupt(bad->sig);
    cert->prepares[2] = bad;
    f.deliver(msg::Kind::kPrepareCert, [&](msg::Envelope& e) { e.prepare_cert = cert; });
    CHECK(f.status_of(1) == node::Status::kPP);
  }
  SUBCASE("a valid certificate makes the replica prepared") {
    Fixture f("n2");
    deliver_pp(f, pp);
    auto cert = prepare_cert("n1", pp, quorum_ids());
    f.deliver(msg::Kind::kPrepareCert, [&](msg::Envelope& e) { e.prepare_cert = cert; });
    CHECK(f.status_of(1) == node::Status::kP);
  }
  SUBCASE("a certificate alone cannot create a log entry or pending request") {
    Fixture f("n2");
    auto cert = prepare_cert("n1", pp, quorum_ids());
    f.deliver(msg::Kind::kPrepareCert, [&](msg::Envelope& e) { e.prepare_cert = cert; });
    CHECK(f.status_of(1) == node::Status::kNone);
    CHECK(f.n->run_on([&] { return f.n->pending_count(); }) == 0);
    CHECK(f.n->run_on([&] { return f.n->prepared_certificates(0).empty(); }));
    deliver_pp(f, pp);
    CHECK(f.status_of(1) == node::Status::kPP);
    f.deliver(msg::Kind::kPrepareCert, [&](msg::Envelope& e) { e.prepare_cert = cert; });
    CHECK(f.status_of(1) == node::Status::kP);
  }
}

TEST_CASE("the same request at two sequence numbers moves money once") {
  Fixture f("n2");
  auto req = transfer_request("A", "A", "B", 3, 1);
  auto run = [&](int seq) {
    auto pp = pre_prepare("n1", 1, seq, req);
    deliver_pp(f, pp);
    auto cert = prepare_cert("n1", pp, quorum_ids());
    f.deliver(msg::Kind::kPrepareCert, [&](msg::Envelope& e) { e.prepare_cert = cert; });
    auto cc = commit_cert("n1", 1, seq, pp->digest, quorum_ids());
    f.deliver(msg::Kind::kCommitCert, [&](msg::Envelope& e) { e.commit_cert = cc; });
  };
  run(1);
  CHECK(f.balance_of("A") == 7);
  CHECK(f.balance_of("B") == 13);
  run(2);
  CHECK(f.balance_of("A") == 7);
  CHECK(f.balance_of("B") == 13);
  CHECK(f.status_of(2) == node::Status::kE);
}

TEST_CASE("execution waits for every lower sequence number") {
  Fixture f("n2");
  auto req = transfer_request("A", "A", "B", 3, 1);
  auto pp = pre_prepare("n1", 1, 2, req);
  deliver_pp(f, pp);
  auto cert = prepare_cert("n1", pp, quorum_ids());
  f.deliver(msg::Kind::kPrepareCert, [&](msg::Envelope& e) { e.prepare_cert = cert; });
  auto cc = commit_cert("n1", 1, 2, pp->digest, quorum_ids());
  f.deliver(msg::Kind::kCommitCert, [&](msg::Envelope& e) { e.commit_cert = cc; });
  CHECK(f.status_of(2) == node::Status::kC);
  CHECK(f.balance_of("A") == 10);
}

TEST_CASE("a transfer larger than the balance executes as a failure") {
  Fixture f("n2");
  auto req = transfer_request("F", "F", "G", 12, 1);
  auto pp = pre_prepare("n1", 1, 1, req);
  deliver_pp(f, pp);
  auto cert = prepare_cert("n1", pp, quorum_ids());
  f.deliver(msg::Kind::kPrepareCert, [&](msg::Envelope& e) { e.prepare_cert = cert; });
  auto cc = commit_cert("n1", 1, 1, pp->digest, quorum_ids());
  f.deliver(msg::Kind::kCommitCert, [&](msg::Envelope& e) { e.commit_cert = cc; });
  CHECK(f.status_of(1) == node::Status::kE);
  CHECK(f.balance_of("F") == 10);
  CHECK(f.balance_of("G") == 10);
}

TEST_CASE("build_o fills the gaps and prefers the highest view") {
  auto req_a = transfer_request("A", "A", "B", 1, 1);
  auto req_b = transfer_request("C", "C", "D", 2, 1);
  auto req_c = transfer_request("E", "E", "F", 3, 1);

  auto make_vc = [](const std::string& from, int new_view, std::vector<msg::Prepared> p) {
    auto vc = std::make_shared<msg::ViewChange>();
    vc->new_view = new_view;
    vc->from = from;
    vc->p = std::move(p);
    vc->sig = keys::sign_as(from, vc->sign_bytes());
    return std::static_pointer_cast<const msg::ViewChange>(vc);
  };
  auto prepared = [](int seq, int view, const msg::RequestPtr& req, const std::string& leader) {
    msg::Prepared p;
    p.seq = seq;
    p.view = view;
    p.digest = req->digest;
    p.pre_prep = pre_prepare(leader, view, seq, req);
    p.prepares = prepares_of(view, seq, req->digest, quorum_ids());
    return p;
  };

  // n4 prepared seq 1 in view 1 with request A; n5 prepared the same slot in
  // view 2 with request B, which must win. Nothing was prepared at seq 2, and
  // seq 3 holds request C.
  std::vector<msg::ViewChangePtr> v{make_vc("n4", 3, {prepared(1, 1, req_a, "n1")}),
                                    make_vc("n5", 3, {prepared(1, 2, req_b, "n2"), prepared(3, 2, req_c, "n2")})};
  auto o = node::Node::build_o(0, 3, v, "n3",
                               [](const std::vector<std::uint8_t>& body) { return keys::sign_as("n3", body); });
  REQUIRE(o.size() == 3);
  CHECK(o[0]->digest == req_b->digest);
  CHECK(o[1]->req->type == msg::ReqType::kNoOp);
  CHECK(o[2]->digest == req_c->digest);
  for (std::size_t i = 0; i < o.size(); ++i) {
    CHECK(o[i]->view == 3);
    CHECK(o[i]->seq == static_cast<int>(i) + 1);
    CHECK(o[i]->from == "n3");
    CHECK(keys::check(*o[i]));
  }
}

TEST_CASE("a new view backed by fewer than 2f+1 view changes is rejected") {
  Fixture f("n3");
  auto nv = std::make_shared<msg::NewView>();
  nv->view = 2;
  for (const auto& id : {"n1", "n3", "n4", "n5"}) {  // only four
    auto vc = std::make_shared<msg::ViewChange>();
    vc->new_view = 2;
    vc->from = id;
    vc->sig = keys::sign_as(id, vc->sign_bytes());
    nv->v.push_back(vc);
  }
  nv->from = "n2";
  nv->sig = keys::sign_as("n2", nv->sign_bytes());
  f.deliver(msg::Kind::kNewView, [&](msg::Envelope& e) { e.new_view = nv; });
  CHECK(f.view() == 1);
}

TEST_CASE("flush clears every part of the replica state") {
  Fixture f("n2");
  auto req = transfer_request("A", "A", "B", 3, 1);
  auto pp = pre_prepare("n1", 1, 1, req);
  deliver_pp(f, pp);
  auto cert = prepare_cert("n1", pp, quorum_ids());
  f.deliver(msg::Kind::kPrepareCert, [&](msg::Envelope& e) { e.prepare_cert = cert; });
  auto cc = commit_cert("n1", 1, 1, pp->digest, quorum_ids());
  f.deliver(msg::Kind::kCommitCert, [&](msg::Envelope& e) { e.commit_cert = cc; });
  REQUIRE(f.balance_of("A") == 7);

  msg::ControlReq flush;
  flush.op = msg::kOpFlush;
  flush.cfg.alive = true;
  flush.cfg.replica_timeout_ms = 60000;
  f.n->control(flush);

  CHECK(f.balance_of("A") == 10);
  CHECK(f.status_of(1) == node::Status::kNone);
  const bool empty = f.n->run_on([&] {
    return f.n->log_entries().empty() && f.n->applied_count() == 0 && f.n->current_view() == 1 &&
           f.n->current_seq_counter() == 0 && f.n->counters().executed == 0;
  });
  CHECK(empty);
}

TEST_CASE("a crashed backup logs the pre-prepare but never votes") {
  transport::MemNetwork net;
  msg::AttackSpec crash;
  crash.crash = true;
  auto n = std::make_unique<node::Node>("n2", net.endpoint("n2"), false);
  n->start();
  {
    msg::ControlReq req;
    req.op = msg::kOpFlush;
    req.cfg.alive = true;
    req.cfg.replica_timeout_ms = 60000;
    req.cfg.attacks = crash;
    n->control(req);
  }
  // The leader endpoint records what the crashed replica sends it.
  std::atomic<int> seen{0};
  auto leader = net.endpoint("n1");
  leader->set_sink([&seen](msg::EnvelopePtr) { ++seen; });

  auto req = transfer_request("A", "A", "B", 1, 1);
  auto pp = pre_prepare("n1", 1, 1, req);
  auto post = [&](msg::EnvelopePtr e) {
    n->deliver(e);
    n->run_on([] { return 0; });
  };
  {
    auto e = std::make_shared<msg::Envelope>();
    e->kind = msg::Kind::kPrePrepare;
    e->pre_prepare = pp;
    post(e);
  }
  {
    auto e = std::make_shared<msg::Envelope>();
    e->kind = msg::Kind::kPrepareCert;
    e->prepare_cert = prepare_cert("n1", pp, quorum_ids());
    post(e);
  }
  {
    auto e = std::make_shared<msg::Envelope>();
    e->kind = msg::Kind::kCommitCert;
    e->commit_cert = commit_cert("n1", 1, 1, pp->digest, quorum_ids());
    post(e);
  }

  CHECK(n->run_on([&] { return n->status_of(1); }) == node::Status::kPP);
  CHECK(n->run_on([&] { return n->balance_of("A"); }) == 10);
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  CHECK(seen.load() == 0);

  net.close();
  n->shutdown();
}

// ---------------------------------------------------------------------------
// The four rules that keep a spurious view change from costing a request.
// README §5.1 says why each of them is worded the way it is; these pin them one
// at a time, and test/test_viewchange.cpp is the end-to-end regression.
// ---------------------------------------------------------------------------

// A replica prepares seq 1 in view 1, then enters view 2, which re-proposes the
// same slot and puts the status back to PP. If it now has to call a third view
// change before it has prepared the slot again, the certificate from view 1 must
// still be in the P set it sends. Losing it is how a second round comes up with
// an empty O set and discards everything the first round had already agreed on
// — and it is a safety hole as well, because the new leader is then free to put
// a no-op where a quorum had prepared a request.
TEST_CASE("the certificate prepared in an earlier view survives a view change") {
  Fixture f("n3");
  Capture cap(f.net, "n1");
  auto req = transfer_request("A", "A", "B", 1, 1);
  auto pp = pre_prepare("n1", 1, 1, req);
  deliver_pp(f, pp);
  f.deliver(msg::Kind::kPrepareCert, [&](msg::Envelope& e) { e.prepare_cert = prepare_cert("n1", pp, quorum_ids()); });
  REQUIRE(f.status_of(1) == node::Status::kP);

  // View 2 re-proposes seq 1. The replica votes again but nothing makes it
  // prepared in view 2, so its status drops back to PP.
  f.deliver(msg::Kind::kNewView,
            [&](msg::Envelope& e) { e.new_view = new_view(2, "n2", {prepared_entry(1, 1, req, "n1")}); });
  REQUIRE(f.view() == 2);
  REQUIRE(f.status_of(1) == node::Status::kPP);

  // The next round has to carry the view-1 certificate all the same.
  join_view_change(f, 3);
  const auto sent = cap.view_changes(3);
  REQUIRE(sent.size() == 1);
  const auto& p = sent[0]->p;
  REQUIRE(p.size() == 1);
  CHECK(p[0].seq == 1);
  CHECK(p[0].view == 1);
  CHECK(p[0].digest == req->digest);
  CHECK(p[0].pre_prep != nullptr);
  CHECK(static_cast<int>(p[0].prepares.size()) >= msg::kQuorum);
}

// PBFT's timer rule: the timer is for the earliest request the replica is
// waiting to execute, so executing one while others are still pending restarts
// it. Before this the timer was armed once, when the pending set became
// non-empty, and ran to expiry however much progress the leader made — which is
// what deposed a healthy leader in the middle of set 10's burst.
TEST_CASE("executing a request restarts the view-change timer") {
  Fixture f("n3", {}, 600);
  auto first = transfer_request("A", "A", "B", 1, 1);
  auto second = transfer_request("C", "C", "D", 1, 1);
  auto pp1 = pre_prepare("n1", 1, 1, first);
  deliver_pp(f, pp1);
  deliver_pp(f, pre_prepare("n1", 1, 2, second));

  // Execute seq 1 just before the timer would expire. The replica is still
  // waiting for seq 2 the whole time, so under the old rule the timer would fire
  // regardless; under PBFT's it is restarted by the execution.
  std::this_thread::sleep_for(std::chrono::milliseconds(400));
  f.deliver(msg::Kind::kPrepareCert, [&](msg::Envelope& e) { e.prepare_cert = prepare_cert("n1", pp1, quorum_ids()); });
  f.deliver(msg::Kind::kCommitCert,
            [&](msg::Envelope& e) { e.commit_cert = commit_cert("n1", 1, 1, pp1->digest, quorum_ids()); });
  REQUIRE(f.status_of(1) == node::Status::kE);
  std::this_thread::sleep_for(std::chrono::milliseconds(400));  // 800ms after the first request arrived
  CHECK(f.stats().view_changes_sent == 0);

  // And the timer still works: stop executing and it fires.
  std::this_thread::sleep_for(std::chrono::milliseconds(700));
  CHECK(f.stats().view_changes_sent > 0);
}

// The other half of the storm. Every round of it did install its view, so
// clearing the back-off on installation kept the timeout at its shortest value
// round after round. Only catching up may clear it.
TEST_CASE("the view-change back-off survives an installed view") {
  Fixture f("n3", {}, 200);
  auto req = transfer_request("A", "A", "B", 1, 1);
  deliver_pp(f, pre_prepare("n1", 1, 1, req));

  join_view_change(f, 2);
  REQUIRE(f.n->run_on([&] { return f.n->consecutive_rounds(); }) == 0);
  REQUIRE_FALSE(f.n->run_on([&] { return f.n->view_change_timer_armed(); }));
  // Joining contributes our fourth VC. The fifth starts the round timer;
  // only expiration of that quorum-backed round increases the back-off.
  auto vc = std::make_shared<msg::ViewChange>();
  vc->new_view = 2;
  vc->from = "n1";
  vc->sig = keys::sign_as(vc->from, vc->sign_bytes());
  f.deliver(msg::Kind::kViewChange, [&](msg::Envelope& e) { e.view_change = vc; });
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
  while (f.n->run_on([&] { return f.n->view_change_target(); }) != 3 &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  REQUIRE(f.n->run_on([&] { return f.n->view_change_target(); }) == 3);
  REQUIRE(f.n->run_on([&] { return f.n->consecutive_rounds(); }) == 1);

  f.deliver(msg::Kind::kNewView, [&](msg::Envelope& e) { e.new_view = new_view(3, "n3", {}); });
  REQUIRE(f.view() == 3);
  CHECK_MESSAGE(f.n->run_on([&] { return f.n->consecutive_rounds(); }) == 1,
                "installing a view that has executed nothing cleared the back-off, so the next round "
                "gets the same short timeout again");

  // Executing something in the new view is the evidence that clears it.
  auto pp = pre_prepare("n3", 3, 1, req);
  deliver_pp(f, pp);
  f.deliver(msg::Kind::kPrepareCert, [&](msg::Envelope& e) { e.prepare_cert = prepare_cert("n3", pp, quorum_ids()); });
  f.deliver(msg::Kind::kCommitCert,
            [&](msg::Envelope& e) { e.commit_cert = commit_cert("n3", 3, 1, pp->digest, quorum_ids()); });
  REQUIRE(f.status_of(1) == node::Status::kE);
  CHECK(f.n->run_on([&] { return f.n->consecutive_rounds(); }) == 0);
}

// The pending-set leak: an instance whose request the replica refuses to execute
// because the client has already moved past it still has to leave the pending
// set. Leaving it there keeps the view-change timer running for a request that
// can never complete, which is an endless supply of view changes.
TEST_CASE("a request refused for a stale timestamp is not stranded in the pending set") {
  Fixture f("n3");
  auto newer = transfer_request("A", "A", "B", 1, 2);
  auto older = transfer_request("A", "A", "B", 1, 1);
  int seq = 0;
  for (const auto& req : {newer, older}) {
    auto pp = pre_prepare("n1", 1, ++seq, req);
    deliver_pp(f, pp);
    f.deliver(msg::Kind::kPrepareCert, [&](msg::Envelope& e) { e.prepare_cert = prepare_cert("n1", pp, quorum_ids()); });
    f.deliver(msg::Kind::kCommitCert,
              [&](msg::Envelope& e) { e.commit_cert = commit_cert("n1", 1, pp->seq, pp->digest, quorum_ids()); });
  }
  REQUIRE(f.status_of(2) == node::Status::kE);
  CHECK_MESSAGE(f.n->run_on([&] { return f.n->pending_count(); }) == 0,
                "the request the replica refused to re-execute is stranded and will keep firing the "
                "view-change timer");
}

}  // TEST_SUITE
