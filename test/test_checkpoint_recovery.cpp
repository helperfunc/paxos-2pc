#include "doctest.h"

#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "keys/keys.hpp"
#include "node/node.hpp"

TEST_SUITE("checkpoint_recovery") {

namespace {

// Record sends synchronously on the replica's loop. A reactor can selectively
// answer state requests, which makes lost requests and replies reproducible.
class RecoveryTransport : public transport::Transport {
 public:
  struct Sent {
    std::string to;
    msg::EnvelopePtr env;
  };
  using Reactor = std::function<void(const std::string&, const msg::EnvelopePtr&)>;

  explicit RecoveryTransport(std::string identity) : identity_(std::move(identity)) {}
  const std::string& id() const override { return identity_; }
  void set_sink(transport::Sink sink) override {
    std::lock_guard<std::mutex> lock(mu_);
    sink_ = std::move(sink);
  }
  void send(const std::string& to, msg::EnvelopePtr env) override {
    Reactor reactor;
    {
      std::lock_guard<std::mutex> lock(mu_);
      sent_.push_back({to, env});
      reactor = reactor_;
    }
    if (reactor) reactor(to, env);
  }
  void react(Reactor reactor) {
    std::lock_guard<std::mutex> lock(mu_);
    reactor_ = std::move(reactor);
  }
  void close() override {
    std::lock_guard<std::mutex> lock(mu_);
    sink_ = {};
    reactor_ = {};
  }
  std::vector<Sent> sent() const {
    std::lock_guard<std::mutex> lock(mu_);
    return sent_;
  }
  std::size_t count(msg::Kind kind, const std::string& to = "") const {
    std::lock_guard<std::mutex> lock(mu_);
    std::size_t count = 0;
    for (const auto& entry : sent_)
      if (entry.env->kind == kind && (to.empty() || entry.to == to)) ++count;
    return count;
  }

 private:
  std::string identity_;
  mutable std::mutex mu_;
  transport::Sink sink_;
  Reactor reactor_;
  std::vector<Sent> sent_;
};

struct RecoveryFixture {
  std::shared_ptr<RecoveryTransport> tr;
  std::unique_ptr<node::Node> n;

  explicit RecoveryFixture(int timeout_ms = 1000, bool crash = false)
      : tr(std::make_shared<RecoveryTransport>("n6")), n(std::make_unique<node::Node>("n6", tr, false)) {
    n->start();
    msg::ControlReq req;
    req.op = msg::kOpFlush;
    req.cfg.alive = true;
    req.cfg.checkpoint_period = 1;
    req.cfg.replica_timeout_ms = timeout_ms;
    req.cfg.attacks.crash = crash;
    n->control(req);
  }
  ~RecoveryFixture() {
    tr->close();
    n->shutdown();
  }
  void settle() { n->run_on([] {}); }
  void deliver(msg::Kind kind, const auto& setter) {
    auto env = std::make_shared<msg::Envelope>();
    env->kind = kind;
    setter(*env);
    n->deliver(env);
    settle();
  }
  int last_exec() { return n->run_on([&] { return n->last_executed(); }); }
  int balance(const std::string& client) { return n->run_on([&] { return n->balance_of(client); }); }
  msg::NodeStats stats() { return n->run_on([&] { return n->counters(); }); }
};

msg::RequestPtr transfer(const std::string& client, const std::string& to, int amount, std::int64_t timestamp) {
  auto req = std::make_shared<msg::Request>();
  req->client = client;
  req->sender = client;
  req->receiver = to;
  req->amount = amount;
  req->timestamp = timestamp;
  req->type = msg::ReqType::kTransfer;
  req->sig = keys::sign(*req);
  req->seal();
  return req;
}

void drive(RecoveryFixture& fixture, int seq, const msg::RequestPtr& req) {
  auto pp = std::make_shared<msg::PrePrepare>();
  pp->view = 1;
  pp->seq = seq;
  pp->digest = req->digest;
  pp->req = req;
  pp->from = "n1";
  pp->sig = keys::sign(*pp);
  auto prepared = std::make_shared<msg::PrepareCert>();
  prepared->view = 1;
  prepared->seq = seq;
  prepared->digest = req->digest;
  prepared->from = "n1";
  auto committed = std::make_shared<msg::CommitCert>();
  committed->view = 1;
  committed->seq = seq;
  committed->digest = req->digest;
  committed->from = "n1";
  for (const auto& id : {"n1", "n2", "n3", "n4", "n5"}) {
    auto prepare = std::make_shared<msg::Prepare>();
    prepare->view = 1;
    prepare->seq = seq;
    prepare->digest = req->digest;
    prepare->from = id;
    prepare->sig = keys::sign(*prepare);
    prepared->prepares.push_back(prepare);
    auto commit = std::make_shared<msg::Commit>();
    commit->view = 1;
    commit->seq = seq;
    commit->digest = req->digest;
    commit->from = id;
    commit->sig = keys::sign(*commit);
    committed->commits.push_back(commit);
  }
  prepared->sig = keys::sign(*prepared);
  committed->sig = keys::sign(*committed);
  fixture.deliver(msg::Kind::kPrePrepare, [&](msg::Envelope& env) { env.pre_prepare = pp; });
  fixture.deliver(msg::Kind::kPrepareCert, [&](msg::Envelope& env) { env.prepare_cert = prepared; });
  fixture.deliver(msg::Kind::kCommitCert, [&](msg::Envelope& env) { env.commit_cert = committed; });
  REQUIRE(fixture.last_exec() == seq);
}

void vote(RecoveryFixture& fixture, int seq, const std::string& digest, const std::string& from) {
  auto cp = std::make_shared<msg::Checkpoint>();
  cp->seq = seq;
  cp->digest = digest;
  cp->from = from;
  cp->sig = keys::sign(*cp);
  fixture.deliver(msg::Kind::kCheckpoint, [&](msg::Envelope& env) { env.checkpoint = cp; });
}

void votes(RecoveryFixture& fixture, int seq, const msg::State& state) {
  for (const auto& id : {"n2", "n3", "n4", "n5", "n7"}) vote(fixture, seq, state.digest(), id);
}

std::shared_ptr<msg::StateResponse> response(int seq, const msg::State& state, const std::string& from = "n2") {
  auto resp = std::make_shared<msg::StateResponse>();
  resp->seq = seq;
  resp->digest = state.digest();
  resp->state = state;
  resp->from = from;
  resp->sig = keys::sign(*resp);
  return resp;
}

void install(RecoveryFixture& fixture, int seq, const msg::State& state) {
  votes(fixture, seq, state);
  fixture.deliver(msg::Kind::kStateResponse, [&](msg::Envelope& env) { env.state_response = response(seq, state); });
  REQUIRE(fixture.last_exec() == seq);
}

msg::State fresh_state() {
  msg::State state;
  state.clients = msg::client_ids();
  state.balances.assign(state.clients.size(), msg::kStartingBalance);
  return state;
}

msg::State transferred_state() {
  auto state = fresh_state();
  state.balances[0] = 9;
  state.balances[1] = 11;
  state.replies.push_back({"A", 1, "SUCCESS", 9});
  return state;
}

msg::State snapshot(RecoveryFixture& fixture, int seq, const std::string& digest = "") {
  std::string known = digest;
  for (const auto& sent : fixture.tr->sent())
    if (sent.env->checkpoint && sent.env->checkpoint->seq == seq) known = sent.env->checkpoint->digest;
  REQUIRE_FALSE(known.empty());
  auto req = std::make_shared<msg::StateRequest>();
  req->seq = seq;
  req->digest = known;
  req->from = "n7";
  req->sig = keys::sign(*req);
  fixture.deliver(msg::Kind::kStateRequest, [&](msg::Envelope& env) { env.state_request = req; });
  const auto sends = fixture.tr->sent();
  for (auto it = sends.rbegin(); it != sends.rend(); ++it)
    if (it->env->state_response && it->env->state_response->seq == seq) return it->env->state_response->state;
  FAIL("no snapshot response for sequence ", seq);
  return {};
}

template <class Predicate>
bool wait_until(Predicate&& predicate) {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{3};
  while (std::chrono::steady_clock::now() < deadline) {
    if (predicate()) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds{5});
  }
  return predicate();
}

}  // namespace

TEST_CASE("state recovery waits for five distinct matching authenticated checkpoints") {
  RecoveryFixture fixture(60000);
  const auto state = transferred_state();
  for (const auto& id : {"n2", "n3", "n4"}) vote(fixture, 1, state.digest(), id);
  CHECK(fixture.tr->count(msg::Kind::kStateRequest) == 0);
  fixture.deliver(msg::Kind::kStateResponse, [&](msg::Envelope& env) { env.state_response = response(1, state); });
  CHECK(fixture.last_exec() == 0);
  CHECK(fixture.balance("A") == 10);
  vote(fixture, 1, state.digest(), "n5");
  CHECK(fixture.tr->count(msg::Kind::kStateRequest) == 0);
  fixture.deliver(msg::Kind::kStateResponse, [&](msg::Envelope& env) { env.state_response = response(1, state); });
  CHECK(fixture.last_exec() == 0);
  CHECK(fixture.stats().state_transfers == 0);

  // Duplicate, non-replica, wrong-signature, wrong-sequence, foreign-epoch and
  // conflicting-digest messages must not manufacture a fifth matching signer.
  vote(fixture, 1, state.digest(), "n2");
  vote(fixture, 1, state.digest(), "A");
  auto invalid = std::make_shared<msg::Checkpoint>();
  invalid->seq = 1;
  invalid->digest = state.digest();
  invalid->from = "n7";
  invalid->sig = keys::sign_as("n2", invalid->sign_bytes());
  fixture.deliver(msg::Kind::kCheckpoint, [&](msg::Envelope& env) { env.checkpoint = invalid; });
  vote(fixture, 2, state.digest(), "n7");
  vote(fixture, 1, fresh_state().digest(), "n7");
  auto foreign = std::make_shared<msg::Checkpoint>();
  foreign->epoch = 1;
  foreign->seq = 1;
  foreign->digest = state.digest();
  foreign->from = "n7";
  foreign->sig = keys::sign(*foreign);
  fixture.deliver(msg::Kind::kCheckpoint, [&](msg::Envelope& env) { env.checkpoint = foreign; });
  CHECK(fixture.tr->count(msg::Kind::kStateRequest) == 0);
  CHECK(fixture.n->run_on([&] { return fixture.n->stable_checkpoint(); }) == 0);
  fixture.deliver(msg::Kind::kStateResponse, [&](msg::Envelope& env) { env.state_response = response(1, state); });
  CHECK(fixture.last_exec() == 0);

  vote(fixture, 1, state.digest(), "n7");
  REQUIRE(fixture.tr->count(msg::Kind::kStateRequest) == msg::kQuorum);
  CHECK(fixture.n->run_on([&] { return fixture.n->stable_checkpoint(); }) == 1);
  // Even a complete checkpoint proof does not authenticate the response body.
  auto bad_signature = response(1, state);
  bad_signature->sig = keys::sign_as("n3", bad_signature->sign_bytes());
  fixture.deliver(msg::Kind::kStateResponse, [&](msg::Envelope& env) { env.state_response = bad_signature; });
  CHECK(fixture.last_exec() == 0);
  auto bad_digest = response(1, state);
  ++bad_digest->state.balances[0];
  bad_digest->sig = keys::sign(*bad_digest);
  fixture.deliver(msg::Kind::kStateResponse, [&](msg::Envelope& env) { env.state_response = bad_digest; });
  CHECK(fixture.last_exec() == 0);
  fixture.deliver(msg::Kind::kStateResponse, [&](msg::Envelope& env) { env.state_response = response(1, fresh_state()); });
  CHECK(fixture.last_exec() == 0);
  fixture.deliver(msg::Kind::kStateResponse, [&](msg::Envelope& env) { env.state_response = response(1, state); });
  CHECK(fixture.last_exec() == 1);
  CHECK(fixture.balance("A") == 9);
  CHECK(fixture.balance("B") == 11);
  CHECK(fixture.stats().state_transfers == 1);
}

TEST_CASE("new-view recovery requires the full stable checkpoint certificate") {
  for (const int certificate_size : {3, 4, 5}) {
    CAPTURE(certificate_size);
    RecoveryFixture fixture(60000);
    const auto state = transferred_state();
    std::vector<msg::CheckpointPtr> certificate;
    const std::vector<std::string> ids{"n2", "n3", "n4", "n5", "n7"};
    for (int i = 0; i < certificate_size; ++i) {
      auto cp = std::make_shared<msg::Checkpoint>();
      cp->seq = 1;
      cp->digest = state.digest();
      cp->from = ids[static_cast<std::size_t>(i)];
      cp->sig = keys::sign(*cp);
      certificate.push_back(cp);
    }
    auto nv = std::make_shared<msg::NewView>();
    nv->view = 2;
    nv->from = "n2";
    for (const auto& id : ids) {
      auto vc = std::make_shared<msg::ViewChange>();
      vc->new_view = 2;
      vc->from = id;
      vc->min_s = 1;
      vc->min_s_digest = state.digest();
      vc->c = certificate;
      vc->sig = keys::sign(*vc);
      nv->v.push_back(vc);
    }
    nv->o = node::Node::build_o(0, 2, nv->v, nv->from, [&](const std::vector<std::uint8_t>& bytes) {
      return keys::sign_as(nv->from, bytes);
    });
    nv->sig = keys::sign(*nv);
    fixture.deliver(msg::Kind::kNewView, [&](msg::Envelope& env) { env.new_view = nv; });
    CHECK(fixture.n->run_on([&] { return fixture.n->current_view(); }) == (certificate_size == 5 ? 2 : 1));
    CHECK(fixture.tr->count(msg::Kind::kStateRequest) == (certificate_size == 5 ? msg::kQuorum : 0));
    fixture.deliver(msg::Kind::kStateResponse, [&](msg::Envelope& env) { env.state_response = response(1, state); });
    CHECK(fixture.last_exec() == (certificate_size == 5 ? 1 : 0));
    CHECK(fixture.balance("A") == (certificate_size == 5 ? 9 : 10));
  }
}

TEST_CASE("latest request retries after recovery use the saved reply") {
  RecoveryFixture fixture;
  const auto req = transfer("A", "B", 1, 1);
  install(fixture, 1, transferred_state());
  const auto replies = fixture.tr->count(msg::Kind::kReply);
  fixture.deliver(msg::Kind::kRequest, [&](msg::Envelope& env) { env.request = req; });
  CHECK(fixture.tr->count(msg::Kind::kReply) == replies + 1);
  CHECK(fixture.n->run_on([&] { return fixture.n->pending_count(); }) == 0);
  drive(fixture, 2, req);
  CHECK(fixture.balance("A") == 9);
  CHECK(fixture.balance("B") == 11);
  CHECK(fixture.stats().executed == 0);
}

TEST_CASE("malformed certified snapshots cannot change live state") {
  auto good = transferred_state();
  good.balances.back() = 0;
  const std::vector<std::pair<std::string, std::function<void(msg::State&)>>> edits{
      {"missing zero balance", [](msg::State& state) { state.balances.pop_back(); }},
      {"extra balance", [](msg::State& state) { state.balances.push_back(99); }},
      {"duplicate account", [](msg::State& state) { state.clients[1] = state.clients[0]; }},
      {"unsorted accounts", [](msg::State& state) { std::swap(state.clients[0], state.clients[1]); }},
      {"empty account", [](msg::State& state) { state.clients[0].clear(); }},
      {"duplicate reply", [](msg::State& state) { state.replies.push_back(state.replies[0]); }},
      {"unsorted replies", [](msg::State& state) { state.replies.insert(state.replies.begin(), {"J", 1, "", 0}); }},
      {"empty reply", [](msg::State& state) { state.replies[0].client.clear(); }},
  };
  for (const auto& [name, edit] : edits) {
    CAPTURE(name);
    RecoveryFixture fixture;
    auto bad = good;
    edit(bad);
    votes(fixture, 1, bad);
    fixture.deliver(msg::Kind::kStateResponse, [&](msg::Envelope& env) { env.state_response = response(1, bad); });
    CHECK(fixture.last_exec() == 0);
    CHECK(fixture.balance("J") == 10);
    CHECK(fixture.stats().state_transfers == 0);
  }
  RecoveryFixture fixture;
  votes(fixture, 1, good);
  auto truncated = response(1, good);
  truncated->state.balances.pop_back();
  REQUIRE(keys::check(*truncated));  // historical encoding supplies the omitted zero
  fixture.deliver(msg::Kind::kStateResponse, [&](msg::Envelope& env) { env.state_response = truncated; });
  CHECK(fixture.last_exec() == 0);
}

TEST_CASE("installation replaces all tables and preserves independent historical snapshots") {
  RecoveryFixture fixture;
  drive(fixture, 1, transfer("J", "A", 1, 99));
  const auto old = snapshot(fixture, 1);
  msg::State replacement;
  replacement.clients = {"A", "B", "custom-account"};
  replacement.balances = {9, 11, 7};
  replacement.replies = {{"A", 1, "SUCCESS", 9}, {"custom-client", 8, "SUCCESS", 7}};
  votes(fixture, 2, replacement);
  auto incoming = response(2, replacement);
  fixture.deliver(msg::Kind::kStateResponse, [&](msg::Envelope& env) { env.state_response = incoming; });
  REQUIRE(fixture.last_exec() == 2);
  CHECK(fixture.balance("J") == 0);
  CHECK(fixture.balance("custom-account") == 7);
  CHECK(fixture.n->run_on([&] { return fixture.n->applied_count(); }) == 0);
  CHECK(fixture.n->run_on([&] { return fixture.n->current_seq_counter(); }) >= 2);
  CHECK(fixture.n->run_on([&] { return fixture.n->status_of(1); }) == node::Status::kE);
  incoming->state.balances[0] = 777;
  CHECK(snapshot(fixture, 1).digest() == old.digest());
  CHECK(snapshot(fixture, 2, replacement.digest()).digest() == replacement.digest());
  // Printing must not add the absent default accounts back to the datastore.
  msg::ControlReq control;
  control.op = msg::kOpPrintLog;
  fixture.n->control(control);
  drive(fixture, 3, msg::no_op_request());
  CHECK(snapshot(fixture, 3).digest() == replacement.digest());
  // A discarded last-timestamp entry may not suppress a new request by J.
  const auto new_request = transfer("J", "A", 1, 1);
  fixture.deliver(msg::Kind::kRequest, [&](msg::Envelope& env) { env.request = new_request; });
  CHECK(fixture.n->run_on([&] { return fixture.n->pending_count(); }) == 1);
}

TEST_CASE("checkpoint votes and state peers require replica identities") {
  RecoveryFixture fixture;
  const auto state = transferred_state();
  for (const auto& client : {"A", "B", "C", "D", "E"}) vote(fixture, 1, state.digest(), client);
  CHECK(fixture.n->run_on([&] { return fixture.n->stable_checkpoint(); }) == 0);
  CHECK(fixture.tr->count(msg::Kind::kStateRequest) == 0);
  votes(fixture, 1, state);
  fixture.deliver(msg::Kind::kStateResponse, [&](msg::Envelope& env) { env.state_response = response(1, state, "A"); });
  CHECK(fixture.last_exec() == 0);
  fixture.deliver(msg::Kind::kStateResponse, [&](msg::Envelope& env) { env.state_response = response(1, state); });
  REQUIRE(fixture.last_exec() == 1);
  const auto served = fixture.stats().states_served;
  auto req = std::make_shared<msg::StateRequest>();
  req->seq = 1;
  req->digest = state.digest();
  req->from = "A";
  req->sig = keys::sign(*req);
  fixture.deliver(msg::Kind::kStateRequest, [&](msg::Envelope& env) { env.state_request = req; });
  CHECK(fixture.stats().states_served == served);
}

TEST_CASE("state transfer retries after dropped or invalid traffic") {
  for (const auto& loss : {"requests", "response", "invalid response"}) {
    CAPTURE(loss);
    RecoveryFixture fixture(100);
    const auto state = transferred_state();
    int requests = 0;
    int responses = 0;
    fixture.tr->react([&, loss](const std::string& to, const msg::EnvelopePtr& env) {
      if (env->kind != msg::Kind::kStateRequest) return;
      ++requests;
      if (std::string(loss) == "requests" && requests <= msg::kQuorum) return;
      if (to != "n2") return;
      ++responses;
      if (std::string(loss) == "response" && responses == 1) return;
      auto resp = response(1, state);
      if (std::string(loss) == "invalid response" && responses == 1) {
        ++resp->state.balances[0];
        resp->sig = keys::sign(*resp);
      }
      auto reply = std::make_shared<msg::Envelope>();
      reply->kind = msg::Kind::kStateResponse;
      reply->state_response = resp;
      fixture.n->deliver(reply);
    });
    votes(fixture, 1, state);
    REQUIRE(wait_until([&] { return fixture.last_exec() == 1; }));
    CHECK(fixture.balance("A") == 9);
    CHECK(fixture.tr->count(msg::Kind::kStateRequest) >= 2 * msg::kQuorum);
    const auto completed = fixture.tr->count(msg::Kind::kStateRequest);
    std::this_thread::sleep_for(std::chrono::milliseconds{140});
    fixture.settle();
    CHECK(fixture.tr->count(msg::Kind::kStateRequest) == completed);
    // Destroy the reactor while captured local variables are still alive.
    fixture.tr->react({});
  }
}

TEST_CASE("new checkpoint donors are considered immediately without repeated requests") {
  RecoveryFixture fixture;
  const auto state = transferred_state();
  votes(fixture, 1, state);
  REQUIRE(fixture.tr->count(msg::Kind::kStateRequest) == msg::kQuorum);
  vote(fixture, 1, state.digest(), "n1");
  CHECK(fixture.tr->count(msg::Kind::kStateRequest, "n1") == 1);
  vote(fixture, 1, state.digest(), "n1");
  CHECK(fixture.tr->count(msg::Kind::kStateRequest, "n1") == 1);
}

TEST_CASE("transfer retries cannot cross reset quiesce or shutdown") {
  for (const auto& op : {msg::kOpFlush, msg::kOpQuiesce, msg::kOpShutdown}) {
    CAPTURE(op);
    RecoveryFixture fixture(100);
    votes(fixture, 1, transferred_state());
    REQUIRE(fixture.tr->count(msg::Kind::kStateRequest) == msg::kQuorum);
    msg::ControlReq req;
    req.op = op;
    req.cfg.alive = true;
    req.cfg.epoch = 1;
    req.cfg.checkpoint_period = 1;
    fixture.n->control(req);
    const auto sent = fixture.tr->count(msg::Kind::kStateRequest);
    std::this_thread::sleep_for(std::chrono::milliseconds{160});
    fixture.settle();
    CHECK(fixture.tr->count(msg::Kind::kStateRequest) == sent);
  }
}

TEST_CASE("crashed replica records checkpoints without installing state") {
  RecoveryFixture fixture(100, true);
  const auto state = transferred_state();
  votes(fixture, 1, state);
  fixture.deliver(msg::Kind::kStateResponse, [&](msg::Envelope& env) { env.state_response = response(1, state); });
  CHECK(fixture.last_exec() == 0);
  CHECK(fixture.balance("A") == 10);
  CHECK(fixture.tr->count(msg::Kind::kStateRequest) == 0);
}

}  // TEST_SUITE
