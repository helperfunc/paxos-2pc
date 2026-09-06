// The optimistic fast path, from both ends: the replica state machine driven
// message by message, and the supplied test file run with --fast-path to say
// which sets can take it and which fall back on their own.
//
// It is off unless --fast-path asks for it, so none of this touches a plain
// run; the baseline suite is what holds that.
#include "doctest.h"

#include <chrono>
#include <cstdlib>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "client/client.hpp"
#include "driver/cluster.hpp"
#include "driver/driver.hpp"
#include "keys/keys.hpp"
#include "msg/msg.hpp"
#include "node/node.hpp"
#include "testcase/testcase.hpp"
#include "transport/mem.hpp"
#include "tsig/tsig.hpp"

TEST_SUITE("fastpath") {

namespace {

using Millis = std::chrono::milliseconds;

// ---------------------------------------------------------------------------
// The replica state machine
// ---------------------------------------------------------------------------

// Fixture owns a network and one live, flushed replica with the fast path
// armed. A wait of zero switches it off, and threshold puts the replica on
// Shoup shares instead of ed25519 votes.
struct Fixture {
  transport::MemNetwork net;
  std::unique_ptr<node::Node> n;

  Fixture(const std::string& id, Millis wait, bool threshold = false) {
    n = std::make_unique<node::Node>(id, net.endpoint(id), false);
    n->start();
    msg::ControlReq req;
    req.op = msg::kOpFlush;
    req.cfg.alive = true;
    req.cfg.replica_timeout_ms = 60000;
    req.cfg.fast_path_wait_ms = static_cast<int>(wait.count());
    req.cfg.threshold_signatures = threshold;
    n->control(req);
  }
  ~Fixture() {
    net.close();
    n->shutdown();
  }
  Fixture(const Fixture&) = delete;
  Fixture& operator=(const Fixture&) = delete;

  void settle() { n->run_on([] { return 0; }); }
  node::Status status_of(int seq) {
    return n->run_on([&] { return n->status_of(seq); });
  }
  int balance_of(const std::string& c) {
    return n->run_on([&] { return n->balance_of(c); });
  }
  void deliver(msg::Kind kind, const auto& setter) {
    auto env = std::make_shared<msg::Envelope>();
    env->kind = kind;
    setter(*env);
    n->deliver(env);
    settle();
  }
};

// Capture records everything a replica sends to one peer. The buffer is held by
// shared_ptr because the sink outlives the Capture.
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
  std::vector<msg::Kind> kinds() const {
    std::lock_guard<std::mutex> lk(st->mu);
    std::vector<msg::Kind> out;
    for (const auto& e : st->seen) out.push_back(e->kind);
    return out;
  }
  // first_certificate returns the first PREPARE-CERT or FULL-PREPARE-CERT seen,
  // waiting up to d for one to arrive.
  msg::EnvelopePtr first_certificate(Millis d) const {
    const auto deadline = std::chrono::steady_clock::now() + d;
    for (;;) {
      {
        std::lock_guard<std::mutex> lk(st->mu);
        for (const auto& e : st->seen)
          if (e->kind == msg::Kind::kPrepareCert || e->kind == msg::Kind::kFullPrepareCert) return e;
      }
      if (std::chrono::steady_clock::now() >= deadline) return nullptr;
      std::this_thread::sleep_for(Millis(5));
    }
  }
  int count(msg::Kind k) const {
    std::lock_guard<std::mutex> lk(st->mu);
    int n = 0;
    for (const auto& e : st->seen)
      if (e->kind == k) ++n;
    return n;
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

// full_prepare_cert builds the leader's FULL-PREPARE-CERTIFICATE from the named
// replicas' prepares.
std::shared_ptr<msg::FullPrepareCert> full_prepare_cert(const std::string& leader, const msg::PrePreparePtr& pp,
                                                        const std::vector<std::string>& from) {
  auto c = std::make_shared<msg::FullPrepareCert>();
  c->view = pp->view;
  c->seq = pp->seq;
  c->digest = pp->digest;
  c->pre_prep = pp;
  c->prepares = prepares_of(pp->view, pp->seq, pp->digest, from);
  c->from = leader;
  c->sig = keys::sign_as(leader, c->sign_bytes());
  return c;
}

// full_threshold_cert is the same certificate as a collector running on
// threshold signatures builds it: not 3f+1 votes but one genuine n-of-n
// signature over the all-prepared statement, combined from a share of every
// replica. Nothing here is a stub -- the shares are real and the combined
// signature verifies under the full key -- because what the test is about is
// what a replica does with a proof of exactly this shape.
std::shared_ptr<msg::FullPrepareCert> full_threshold_cert(const std::string& leader, const msg::PrePreparePtr& pp) {
  auto f = tsig::full_key();
  REQUIRE(f.has_value());
  const auto stmt = msg::all_prepared_statement(0, pp->view, pp->seq, pp->digest);
  std::vector<tsig::Share> shares;
  for (int i = 1; i <= msg::kN; ++i) {
    auto sh = tsig::sign(**f, i, stmt);
    REQUIRE(sh.has_value());
    shares.push_back(std::move(*sh));
  }
  const auto sig = (*f)->combine(stmt, shares);
  REQUIRE(sig.has_value());

  auto c = std::make_shared<msg::FullPrepareCert>();
  c->view = pp->view;
  c->seq = pp->seq;
  c->digest = pp->digest;
  c->pre_prep = pp;
  c->thresh_sig = *sig;
  c->from = leader;
  c->sig = keys::sign_as(leader, c->sign_bytes());
  return c;
}

// new_view builds a NEW-VIEW that a replica will accept: a quorum of
// view-change messages, one of them carrying p, and the O set recomputed from
// them.
msg::NewViewPtr new_view(int view, const std::string& leader, const std::vector<msg::Prepared>& p) {
  static const std::vector<std::string> quorum{"n1", "n2", "n3", "n4", "n5"};
  std::vector<msg::ViewChangePtr> v;
  for (const auto& id : quorum) {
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

// ---------------------------------------------------------------------------
// Whole sets
// ---------------------------------------------------------------------------

double time_scale() {
  static const double s = [] {
    const char* v = std::getenv("PBFT_TIME_SCALE");
    if (v == nullptr) return 1.0;
    try {
      const double d = std::stod(v);
      return d > 0 ? d : 1.0;
    } catch (const std::exception&) {
      return 1.0;
    }
  }();
  return s;
}

driver::Millis scaled(long long ms) {
  return driver::Millis(static_cast<long long>(static_cast<double>(ms) * time_scale()));
}

driver::Config test_config() {
  driver::Config c = driver::default_config();
  c.replica_timeout = scaled(700);
  c.client_timeout = scaled(1200);
  c.delay = scaled(80);
  c.min_attempts = 3;
  c.stagger = scaled(15);
  c.set_deadline = scaled(60000);
  c.fast_path_wait = scaled(100);
  return c;
}

std::string tests_dir() { return std::string(PBFT_PROJECT_DIR) + "/tests/"; }

testcase::Set load_set(const std::string& path, int number) {
  auto sets = testcase::load(path);
  REQUIRE(sets.has_value());
  for (const auto& s : *sets)
    if (s.number == number) return s;
  FAIL("no such set in ", path);
  return testcase::Set{};
}

// PathCounts is, per replica, how many instances it committed on a full
// certificate and how many through the commit phase.
using PathCounts = std::map<std::string, std::pair<int, int>>;

std::pair<PathCounts, driver::SetResult> path_counts(const testcase::Set& set, const driver::Config& cfg) {
  driver::MemCluster cluster(false);
  client::Hub hub(cluster.client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();
  std::string out;
  driver::Driver d(cfg, &cluster, &hub, driver::string_sink(&out));
  auto res = d.run_set(set);
  REQUIRE(res.has_value());
  PathCounts counts;
  for (const auto& id : msg::node_ids()) {
    msg::ControlReq q;
    q.op = msg::kOpPrintLog;
    auto r = cluster.control(id, q);
    if (!r) continue;
    counts[id] = {r->stats.fast_path_commits, r->stats.slow_path_commits};
  }
  hub.stop();
  cluster.close();
  return {counts, *res};
}

// fast_path_reachable says, for each set of the supplied file, whether *any*
// instance in it can take the fast path. The condition is exact and it is
// narrower than "no Byzantine replicas": the collector needs a prepare from
// every one of the 3f+1 replicas, so the fast path is reachable only when all
// seven are live and each of them votes in the view that orders the request.
//
//   1  yes  seven live, none faulty
//   2  no   five live: two votes can never arrive
//   3  no   six live, and the crashed n2 sends no prepare
//   4  no   six live, and the leader keeps n6 in the dark, so n6 never sees a
//           pre-prepare to vote on
//   5  yes  seven live; view 1 is chaos under the equivocating n1, but n1 is
//           only faulty *as leader*, so once n2 takes over all seven vote
//   6  yes  same, with the timing and in-dark attacks likewise confined to n1's
//           own sends while it led
//   7  no   five live, and one of them signs everything wrongly
//   8  no   six live
//   9  no   seven live, but n1 and n2 are crashed and never vote
//   10 no   seven live and only n7 faulty -- but n7's in-dark attack targets n1,
//           which is the collector, so its prepare never arrives. This is the
//           one set where the fast path looks like it should apply and does not.
const std::map<int, bool>& fast_path_reachable() {
  static const std::map<int, bool> m = {{1, true},  {2, false}, {3, false}, {4, false}, {5, true},
                                        {6, true},  {7, false}, {8, false}, {9, false}, {10, false}};
  return m;
}

}  // namespace

// ---------------------------------------------------------------------------
// The mechanism
// ---------------------------------------------------------------------------

// The fast path seen from a backup: one message carrying all 3f+1 prepares
// takes the instance straight from PP to E, and the replica sends no COMMIT at
// all.
TEST_CASE("a full certificate commits without the commit phase") {
  Fixture f("n2", Millis(100));
  Capture leader(f.net, "n1");

  auto req = transfer_request("A", "A", "B", 3, 1);
  auto pp = pre_prepare("n1", 1, 1, req);
  f.deliver(msg::Kind::kPrePrepare, [&](msg::Envelope& e) { e.pre_prepare = pp; });
  REQUIRE(leader.count(msg::Kind::kPrepare) == 1);

  auto cert = full_prepare_cert("n1", pp, msg::node_ids());
  f.deliver(msg::Kind::kFullPrepareCert, [&](msg::Envelope& e) { e.full_prepare_cert = cert; });

  CHECK(f.status_of(1) == node::Status::kE);
  CHECK_MESSAGE(f.balance_of("A") == 7, "the request was not executed");
  CHECK_MESSAGE(leader.count(msg::Kind::kCommit) == 0,
                "the replica sent a COMMIT after a full certificate; the commit phase is supposed to be skipped");
  CHECK_MESSAGE(f.n->run_on([&] { return f.n->fast_path_of(1); }),
                "the instance is not recorded as having taken the fast path");
}

// The safety condition. A certificate with 2f+1 prepares proves only that a
// quorum agreed, which is exactly what the commit phase exists to turn into a
// cross-view guarantee; letting it commit directly would lose requests at the
// next view change.
TEST_CASE("a full certificate needs every prepare") {
  Fixture f("n2", Millis(100));
  auto req = transfer_request("A", "A", "B", 3, 1);
  auto pp = pre_prepare("n1", 1, 1, req);
  f.deliver(msg::Kind::kPrePrepare, [&](msg::Envelope& e) { e.pre_prepare = pp; });

  // Six of seven.
  auto short_cert = full_prepare_cert("n1", pp, {"n1", "n2", "n3", "n4", "n5", "n6"});
  f.deliver(msg::Kind::kFullPrepareCert, [&](msg::Envelope& e) { e.full_prepare_cert = short_cert; });
  CHECK_MESSAGE(f.status_of(1) == node::Status::kPP, "a full certificate short of one prepare was accepted");

  // And a forged member is caught even though the leader signed the envelope.
  auto forged = full_prepare_cert("n1", pp, msg::node_ids());
  {
    auto bad = std::make_shared<msg::Prepare>(*forged->prepares[3]);
    bad->sig = keys::corrupt(bad->sig);
    forged->prepares[3] = bad;
    forged->sig = keys::sign_as("n1", forged->sign_bytes());
  }
  f.deliver(msg::Kind::kFullPrepareCert, [&](msg::Envelope& e) { e.full_prepare_cert = forged; });
  CHECK_MESSAGE(f.status_of(1) == node::Status::kPP, "a full certificate with a forged prepare was accepted");
}

// The cross-view half. A replica that committed without a commit phase must
// still report the instance as prepared, or the next leader will put a no-op
// where a request was already executed.
TEST_CASE("a fast-path commit still travels in a view change") {
  Fixture f("n3", Millis(100));
  auto req = transfer_request("A", "A", "B", 1, 1);
  auto pp = pre_prepare("n1", 1, 1, req);
  f.deliver(msg::Kind::kPrePrepare, [&](msg::Envelope& e) { e.pre_prepare = pp; });
  auto cert = full_prepare_cert("n1", pp, msg::node_ids());
  f.deliver(msg::Kind::kFullPrepareCert, [&](msg::Envelope& e) { e.full_prepare_cert = cert; });
  REQUIRE(f.status_of(1) == node::Status::kE);

  const auto p = f.n->run_on([&] { return f.n->prepared_certificates(0); });
  REQUIRE_MESSAGE(p.size() == 1, "the fast-path instance is missing from the view-change P set");
  CHECK(p[0].seq == 1);
  CHECK(p[0].digest == req->digest);
  CHECK_MESSAGE(static_cast<int>(p[0].prepares.size()) >= msg::kQuorum,
                "the P entry carries too few prepares to be a proof");

  // A view that re-proposes the slot must not lose the execution.
  auto nv = new_view(2, "n2", p);
  f.deliver(msg::Kind::kNewView, [&](msg::Envelope& e) { e.new_view = nv; });
  CHECK(f.n->run_on([&] { return f.n->current_view(); }) == 2);
  CHECK_MESSAGE(f.status_of(1) == node::Status::kE, "view 2 re-proposed an executed slot and lost the execution");
  CHECK_MESSAGE(f.balance_of("A") == 9, "the executed transfer was undone");
}

// The same guarantee with threshold signatures on, which is where the proof
// changes shape. A replica that commits on the fast path then holds no prepares
// at all: its whole proof is the n-of-n signature over the *all-prepared*
// statement, and that is what the P set of its VIEW-CHANGE carries. The next
// leader has to accept it as evidence that a quorum prepared, because it says
// all 3f+1 did, which is strictly the stronger claim. Without that the
// VIEW-CHANGE is rejected entry and all, and a view change after a threshold
// fast-path commit cannot complete.
TEST_CASE("a threshold fast-path commit still travels in a view change") {
  Fixture f("n3", Millis(100), /*threshold=*/true);
  auto req = transfer_request("A", "A", "B", 1, 1);
  auto pp = pre_prepare("n1", 1, 1, req);
  f.deliver(msg::Kind::kPrePrepare, [&](msg::Envelope& e) { e.pre_prepare = pp; });

  auto cert = full_threshold_cert("n1", pp);
  f.deliver(msg::Kind::kFullPrepareCert, [&](msg::Envelope& e) { e.full_prepare_cert = cert; });
  REQUIRE_MESSAGE(f.status_of(1) == node::Status::kE, "the n-of-n certificate was not accepted at all");

  const auto p = f.n->run_on([&] { return f.n->prepared_certificates(0); });
  REQUIRE_MESSAGE(p.size() == 1, "the fast-path instance is missing from the view-change P set");
  CHECK(p[0].seq == 1);
  CHECK(p[0].digest == req->digest);
  CHECK_MESSAGE(!p[0].thresh_sig.empty(), "the P entry carries no threshold signature");
  CHECK_MESSAGE(p[0].prepares.empty(), "the P entry carries votes, so it is not the threshold proof at issue");

  // A view that re-proposes the slot must not lose the execution, which means
  // the next leader must have accepted the all-prepared signature as proof.
  auto nv = new_view(2, "n2", p);
  f.deliver(msg::Kind::kNewView, [&](msg::Envelope& e) { e.new_view = nv; });
  CHECK_MESSAGE(f.n->run_on([&] { return f.n->current_view(); }) == 2,
                "the NEW-VIEW was rejected: the all-prepared signature was not accepted as a prepare proof");
  CHECK_MESSAGE(f.status_of(1) == node::Status::kE, "view 2 re-proposed an executed slot and lost the execution");
  CHECK_MESSAGE(f.balance_of("A") == 9, "the executed transfer was undone");
}

// The leader side: six of seven prepares arrive, the fast-path wait expires,
// and the ordinary 2f+1 certificate goes out so that the commit phase can run.
TEST_CASE("the collector falls back when a prepare is missing") {
  Fixture f("n1", Millis(80));
  Capture backup(f.net, "n4");

  auto req = transfer_request("A", "A", "B", 1, 1);
  f.deliver(msg::Kind::kRequest, [&](msg::Envelope& e) { e.request = req; });
  // Five backups vote, leaving one short of the full set.
  for (const auto& id : {"n2", "n3", "n4", "n5", "n6"}) {
    auto p = prepares_of(1, 1, req->digest, {id})[0];
    f.deliver(msg::Kind::kPrepare, [&](msg::Envelope& e) { e.prepare = p; });
  }

  const auto env = backup.first_certificate(Millis(2000));
  REQUIRE_MESSAGE(env != nullptr, "the collector sent no certificate at all after the fast-path wait");
  CHECK_MESSAGE(env->kind == msg::Kind::kPrepareCert, "the collector sent a ", msg::kind_name(env->kind),
                " with six of seven prepares");
}

// The same setup with the seventh vote, which must produce a full certificate
// and no wait.
TEST_CASE("the collector takes the fast path with every prepare") {
  Fixture f("n1", Millis(2000));
  Capture backup(f.net, "n4");

  auto req = transfer_request("A", "A", "B", 1, 1);
  f.deliver(msg::Kind::kRequest, [&](msg::Envelope& e) { e.request = req; });
  for (const auto& id : {"n2", "n3", "n4", "n5", "n6", "n7"}) {
    auto p = prepares_of(1, 1, req->digest, {id})[0];
    f.deliver(msg::Kind::kPrepare, [&](msg::Envelope& e) { e.prepare = p; });
  }

  // The wait is two seconds, so anything arriving quickly is the fast path
  // firing on the seventh vote rather than the fallback timer.
  const auto env = backup.first_certificate(Millis(1000));
  REQUIRE_MESSAGE(env != nullptr, "the collector sent no certificate within a second, so it waited instead of "
                                  "taking the fast path");
  REQUIRE_MESSAGE(env->kind == msg::Kind::kFullPrepareCert, "the collector sent a ", msg::kind_name(env->kind),
                  " although all seven replicas prepared");
  CHECK(static_cast<int>(env->full_prepare_cert->prepares.size()) == msg::kN);
  CHECK(f.status_of(1) == node::Status::kE);
}

// The switch: with the fast path off the collector stops at the quorum.
TEST_CASE("the fast path off restores the commit phase") {
  Fixture f("n1", Millis(0));
  Capture backup(f.net, "n4");

  auto req = transfer_request("A", "A", "B", 1, 1);
  f.deliver(msg::Kind::kRequest, [&](msg::Envelope& e) { e.request = req; });
  for (const auto& id : {"n2", "n3", "n4", "n5", "n6", "n7"}) {
    auto p = prepares_of(1, 1, req->digest, {id})[0];
    f.deliver(msg::Kind::kPrepare, [&](msg::Envelope& e) { e.prepare = p; });
  }

  const auto env = backup.first_certificate(Millis(2000));
  REQUIRE_MESSAGE(env != nullptr, "the collector sent no certificate");
  CHECK_MESSAGE(env->kind == msg::Kind::kPrepareCert, "with the fast path off the collector sent a ",
                msg::kind_name(env->kind));
}

// ---------------------------------------------------------------------------
// Whole sets
// ---------------------------------------------------------------------------

// The case the optimisation exists for: nobody is faulty, so every replica
// prepares, the collector gets all 3f+1 votes and announces a full certificate,
// and no COMMIT is ever sent.
TEST_CASE("seven honest replicas take the fast path") {
  const auto set = load_set(tests_dir() + "testcases.csv", 1);
  const auto [counts, res] = path_counts(set, test_config());

  REQUIRE(res.no_reply == 0);
  REQUIRE(res.executed == static_cast<int>(set.txns.size()));
  for (const auto& id : msg::node_ids()) {
    CAPTURE(id);
    const auto [fast, slow] = counts.at(id);
    CHECK_MESSAGE(slow == 0, id, " committed ", slow,
                  " instance(s) through the commit phase in a set with seven honest replicas");
    CHECK_MESSAGE(fast > 0, id, " committed nothing on the fast path");
  }
  CHECK(res.conserved);
  CHECK(res.consistent);
}

// The switch, end to end: the same set with the fast path off must commit
// everything through the commit phase and reach the same balances.
TEST_CASE("the fast path off restores the original behaviour") {
  const auto set = load_set(tests_dir() + "testcases.csv", 1);
  auto cfg = test_config();
  cfg.fast_path_wait = driver::Millis(0);
  const auto [counts, res] = path_counts(set, cfg);

  for (const auto& id : msg::node_ids()) {
    CAPTURE(id);
    const auto [fast, slow] = counts.at(id);
    CHECK_MESSAGE(fast == 0, id, " took the fast path ", fast, " time(s) with the fast path off");
    CHECK_MESSAGE(slow > 0, id, " committed nothing at all");
  }
  const std::vector<int> want{9, 9, 9, 9, 14, 10, 10, 10, 10, 10};
  for (const auto& id : msg::node_ids()) {
    CAPTURE(id);
    CHECK(res.balances.at(id) == want);
  }
}

// The whole supplied file, checking the reachability rule from both sides: no
// honest replica commits without a commit phase in a set where some vote is
// missing, and the sets where every vote does arrive really do take it.
TEST_CASE("only the sets that can take the fast path do so") {
  auto sets = testcase::load(tests_dir() + "testcases.csv");
  REQUIRE(sets.has_value());
  for (const auto& s : *sets) {
    CAPTURE(s.number);
    const auto [counts, res] = path_counts(s, test_config());
    int total = 0;
    for (const auto& id : msg::node_ids()) {
      if (s.is_byzantine(id)) continue;
      const auto it = counts.find(id);
      if (it == counts.end()) continue;
      const int fast = it->second.first;
      total += fast;
      if (fast != 0 && !fast_path_reachable().at(s.number)) {
        FAIL_CHECK("set ", s.number, ": the honest ", id, " committed ", fast,
                   " instance(s) on the fast path, but not all seven replicas can vote in this set");
      }
    }
    if (total == 0 && fast_path_reachable().at(s.number)) {
      FAIL_CHECK("set ", s.number,
                 ": every replica votes here, so some instance should have committed without a commit phase");
    }
    CHECK(res.conserved);
    CHECK(res.consistent);
  }
}

// The log says which path each instance took, which is the only place the
// difference is visible after the fact.
TEST_CASE("PrintLog names the path") {
  const auto set = load_set(tests_dir() + "testcases.csv", 1);
  const auto cfg = test_config();
  driver::MemCluster cluster(false);
  client::Hub hub(cluster.client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();
  std::string out;
  driver::Driver d(cfg, &cluster, &hub, driver::string_sink(&out));
  REQUIRE(d.run_set(set).has_value());
  out.clear();
  d.print_log("n3");
  hub.stop();
  cluster.close();

  CHECK_MESSAGE(out.find("path=fast") != std::string::npos, "PrintLog(n3) does not name the fast path");
  CHECK_MESSAGE(out.find("fast-path-wait=") != std::string::npos,
                "PrintLog(n3) does not report the fast-path counters");
}

}  // TEST_SUITE
