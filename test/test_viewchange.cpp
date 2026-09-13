// The regression tests for the liveness failure set 10 showed on a heavily
// loaded machine: a backup's view-change timer expired while the leader was
// merely slow, a view change started, and afterwards a large fraction of the
// fifty transfers never completed even though every client retried. Slowness
// must cost latency, and at worst a few view changes, never a request.
//
// The stall hook (README §9.1.1) takes the place of the load. Real CPU
// starvation does reproduce the bug — four busy-loop processes of twelve threads
// each turned set 10 into a view-change storm that answered 38 of 50 transfers —
// but it reproduces it whenever the scheduler feels like it. The hook does the
// same thing on purpose and repeatably: a replica stops sending for a while,
// queueing everything, and then catches up. That is what a replica looks like
// from the outside when it is not being scheduled, and unlike the `time` attack
// it leaves the replica's timers running, which is the asymmetry the bug lived
// in.
//
// The four rules one at a time are in test/test_node.cpp.
#include "doctest.h"

#include <chrono>
#include <cstdlib>
#include <format>
#include <functional>
#include <map>
#include <numeric>
#include <set>
#include <string>
#include <vector>

#include "client/client.hpp"
#include "driver/cluster.hpp"
#include "driver/driver.hpp"
#include "testcase/testcase.hpp"

namespace {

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
  return c;
}

std::string tests_dir() { return std::string(PBFT_PROJECT_DIR) + "/tests/"; }

const std::vector<int> kFresh{10, 10, 10, 10, 10, 10, 10, 10, 10, 10};

testcase::Set load_set(const std::string& path, int number) {
  auto sets = testcase::load(path);
  REQUIRE(sets.has_value());
  for (const auto& s : *sets)
    if (s.number == number) return s;
  FAIL("no such set in ", path);
  return testcase::Set{};
}

// Stall describes one squeeze: a replica goes mute for mute, sends freely for
// run, and repeats that cycles times (0 = for the rest of the set).
struct Stall {
  driver::Millis mute{0};
  driver::Millis run{0};
  int cycles = 0;
};

struct ExecutedSlot {
  int seq = 0;
  node::Status status = node::Status::kNone;
  std::string digest;
  msg::RequestPtr req;
};

struct ReplicaPrefix {
  int last_exec = 0;
  int executed = 0;
  std::map<int, ExecutedSlot> log;
  std::vector<int> balances;
};

using PrefixSnapshots = std::map<std::string, ReplicaPrefix>;

driver::SetResult run_stalled_set10_with(const std::vector<std::string>& nodes, const Stall& sq,
                                         const std::function<void(driver::Config&)>& tune,
                                         PrefixSnapshots* prefixes = nullptr);

// run_stalled_set10 runs set 10 — fifty concurrent transfers in a ring — with
// the named replicas squeezed as described.
driver::SetResult run_stalled_set10(const std::vector<std::string>& nodes, const Stall& sq,
                                   PrefixSnapshots* prefixes = nullptr) {
  return run_stalled_set10_with(nodes, sq, [](driver::Config&) {}, prefixes);
}

// run_stalled_set10_with is the same with a hook that adjusts the
// configuration, so that one squeeze can be run under two different client
// retry rules.
driver::SetResult run_stalled_set10_with(const std::vector<std::string>& nodes, const Stall& sq,
                                         const std::function<void(driver::Config&)>& tune,
                                         PrefixSnapshots* prefixes) {
  const testcase::Set set = load_set(tests_dir() + "testcases.csv", 10);
  auto cfg = test_config();
  cfg.stall_nodes = nodes;
  cfg.stall_for = sq.mute;
  cfg.stall_run_for = sq.run;
  cfg.stall_cycles = sq.cycles;
  // Six messages is one pre-prepare broadcast: the backups learn that work
  // exists and start their view-change timers, and then the squeeze begins.
  cfg.stall_after = 6;
  // A squeezed cluster is genuinely slower, and the clients are left on the
  // ordinary retry rule on purpose: the squeeze never silences the whole hub for
  // a stall window, because the replicas keep releasing what they held and
  // answering somebody, so no request may be abandoned however many attempts it
  // takes. Before the progress rule this test needed its retry budget widened by
  // hand to pass.
  cfg.client_timeout = 3 * cfg.replica_timeout;
  tune(cfg);
  driver::MemCluster cluster(false);
  client::Hub hub(cluster.client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();
  std::string out;
  driver::Driver d(cfg, &cluster, &hub, driver::string_sink(&out));
  auto res = d.run_set(set);
  REQUIRE(res.has_value());
  if (prefixes != nullptr) {
    for (const auto& id : msg::node_ids()) {
      auto* replica = cluster.node_for(id);
      REQUIRE(replica != nullptr);
      (*prefixes)[id] = replica->run_on([&] {
        ReplicaPrefix snapshot;
        snapshot.last_exec = replica->last_executed();
        snapshot.executed = replica->counters().executed;
        for (const auto& [seq, inst] : replica->log_entries())
          snapshot.log.emplace(seq, ExecutedSlot{inst.seq, inst.status, inst.digest, inst.req});
        for (const auto& client : msg::client_ids()) snapshot.balances.push_back(replica->balance_of(client));
        return snapshot;
      });
    }
  }
  hub.stop();
  cluster.close();
  return *res;
}

// For the slow-primary test, every replica catches up without changing view:
// every transfer is
// answered, money conserved, and — because the fifty one-unit transfers form a
// closed ring — every client back on ten units at every replica.
void check_ring_completed(const driver::SetResult& res) {
  CHECK_MESSAGE(res.no_reply == 0, res.no_reply, " of ", res.set.txns.size(), " transfers went unanswered after ",
                res.rounds, " view-change round(s) in ", std::chrono::duration<double, std::milli>(res.elapsed).count(), "ms");
  CHECK(res.executed == static_cast<int>(res.set.txns.size()));
  CHECK(res.conserved);
  CHECK(res.consistent);
  for (const auto& id : msg::node_ids()) {
    CAPTURE(id);
    CHECK(res.balances.at(id) == kFresh);
  }
}

// A completed client quorum does not require all seven replicas to have caught
// up. A backup can enter a later view change alone after other replicas finish.
// Check the actual safety condition: all executed logs are prefixes of one
// history, and each replica's balances/count follow exactly from its prefix.
// Keep the liveness check strong: all submitted requests succeeded and at least
// f+1 replicas executed all of them. Checkpointing is disabled in this fixture.
std::string prefix_error(const std::vector<client::Outcome>& outcomes, const PrefixSnapshots& replicas) {
  std::map<std::string, msg::RequestPtr> submitted;
  std::set<std::pair<std::string, std::int64_t>> identities;
  for (const auto& outcome : outcomes) {
    if (!outcome.req || !outcome.ok || outcome.skipped || outcome.result != "SUCCESS" ||
        outcome.replies < msg::kF + 1 || outcome.req->type != msg::ReqType::kTransfer)
      return "a submitted transfer has no successful client quorum";
    if (!submitted.emplace(outcome.req->digest, outcome.req).second ||
        !identities.emplace(outcome.req->client, outcome.req->timestamp).second)
      return "duplicate submitted request identity";
  }
  if (submitted.empty() || replicas.size() != msg::node_ids().size()) return "missing requests or replica snapshots";
  const ReplicaPrefix* longest = nullptr;
  for (const auto& id : msg::node_ids()) {
    const auto found = replicas.find(id);
    if (found == replicas.end()) return "missing registered replica snapshot";
    const auto& replica = found->second;
    if (replica.last_exec < 0) return "negative executed prefix length";
    for (int seq = 1; seq <= replica.last_exec; ++seq) {
      const auto slot = replica.log.find(seq);
      if (slot == replica.log.end() || slot->second.seq != seq || slot->second.status != node::Status::kE ||
          !slot->second.req || slot->second.digest != slot->second.req->digest)
        return std::format("{} has a missing or malformed executed slot {}", id, seq);
    }
    for (const auto& [seq, slot] : replica.log)
      if (slot.status == node::Status::kE && (seq <= 0 || seq > replica.last_exec))
        return std::format("{} has an executed slot outside its prefix", id);
    if (longest == nullptr || replica.last_exec > longest->last_exec) longest = &replica;
  }
  int completed = 0;
  for (const auto& [id, replica] : replicas) {
    std::map<std::string, int> balances;
    for (const auto& client : msg::client_ids()) balances[client] = msg::kStartingBalance;
    std::set<std::string> applied;
    std::map<std::string, std::int64_t> last_ts;
    for (int seq = 1; seq <= replica.last_exec; ++seq) {
      const auto& slot = replica.log.at(seq);
      const auto& reference = longest->log.at(seq);
      if (slot.digest != reference.digest || slot.req->sign_bytes() != reference.req->sign_bytes())
        return std::format("{} disagrees with the common history at slot {}", id, seq);
      const auto& req = *slot.req;
      if (req.type == msg::ReqType::kNoOp) continue;
      const auto expected = submitted.find(slot.digest);
      if (expected == submitted.end() || req.sign_bytes() != expected->second->sign_bytes())
        return std::format("{} executed an unknown request at slot {}", id, seq);
      if (applied.contains(slot.digest)) continue;
      if (last_ts.contains(req.client) && req.timestamp < last_ts.at(req.client)) continue;
      if (!balances.contains(req.sender) || !balances.contains(req.receiver) || req.amount < 0 ||
          balances.at(req.sender) < req.amount)
        return std::format("{} cannot replay a supposedly successful transfer at slot {}", id, seq);
      balances.at(req.sender) -= req.amount;
      balances.at(req.receiver) += req.amount;
      applied.insert(slot.digest);
      last_ts[req.client] = req.timestamp;
    }
    std::vector<int> derived;
    for (const auto& client : msg::client_ids()) derived.push_back(balances.at(client));
    if (replica.balances != derived || std::accumulate(derived.begin(), derived.end(), 0) != 100)
      return std::format("{} balances do not match its executed prefix", id);
    if (replica.executed != static_cast<int>(applied.size()))
      return std::format("{} executed count does not match its prefix", id);
    if (applied.size() == submitted.size()) ++completed;
  }
  if (completed < msg::kF + 1) return "fewer than f+1 replicas completed all submitted requests";
  return {};
}

}  // namespace

TEST_SUITE("viewchange") {

TEST_CASE("executed-prefix validation accepts lag but detects divergent state or missing completion") {
  auto transfer = [](const std::string& from, const std::string& to) -> msg::RequestPtr {
    auto req = std::make_shared<msg::Request>();
    req->client = from;
    req->sender = from;
    req->receiver = to;
    req->amount = 1;
    req->timestamp = 1;
    req->seal();
    return req;
  };
  const auto a = transfer("A", "B");
  const auto b = transfer("B", "A");
  const auto noop = msg::no_op_request();
  auto outcome = [](const msg::RequestPtr& req) {
    client::Outcome result;
    result.req = req;
    result.ok = true;
    result.result = "SUCCESS";
    result.replies = msg::kWeakQuorum;
    return result;
  };
  const std::vector<client::Outcome> outcomes{outcome(a), outcome(b)};
  auto slot = [](int seq, const msg::RequestPtr& req) {
    return ExecutedSlot{seq, node::Status::kE, req->digest, req};
  };
  ReplicaPrefix full;
  full.last_exec = 4;
  full.executed = 2;
  full.log = {{1, slot(1, a)}, {2, slot(2, noop)}, {3, slot(3, b)}, {4, slot(4, a)}};
  full.balances = kFresh;
  ReplicaPrefix lag;
  lag.last_exec = 1;
  lag.executed = 1;
  lag.log = {{1, slot(1, a)}};
  lag.balances = {9, 11, 10, 10, 10, 10, 10, 10, 10, 10};
  PrefixSnapshots valid;
  for (const auto& id : msg::node_ids()) valid[id] = id <= "n4" ? full : lag;
  CHECK(prefix_error(outcomes, valid).empty());
  auto reject_mutation = [&](const auto& mutate) {
    auto changed = valid;
    mutate(changed);
    CHECK_FALSE(prefix_error(outcomes, changed).empty());
  };
  reject_mutation([&](auto& changed) { changed.at("n7").log.at(1) = slot(1, b); });
  reject_mutation([](auto& changed) { changed.at("n1").log.erase(2); });
  reject_mutation([](auto& changed) { changed.at("n1").log.at(2).status = node::Status::kC; });
  reject_mutation([](auto& changed) { changed.at("n1").log.at(2).seq = 9; });
  reject_mutation([](auto& changed) { changed.at("n1").log.at(2).digest = "corrupt"; });
  reject_mutation([&](auto& changed) { changed.at("n7").log.emplace(2, slot(2, noop)); });
  reject_mutation([](auto& changed) { changed.at("n7").balances = kFresh; });
  reject_mutation([](auto& changed) { ++changed.at("n7").executed; });
  const auto unknown = transfer("C", "D");
  reject_mutation([&](auto& changed) {
    for (auto& [id, replica] : changed)
      if (replica.last_exec == 4) replica.log.at(3) = slot(3, unknown);
  });
  reject_mutation([&](auto& changed) {
    for (const auto& id : {"n2", "n3", "n4"}) changed.at(id) = lag;
  });
  reject_mutation([](auto& changed) { changed.erase("n7"); });
  auto missing = outcomes;
  missing.push_back(outcome(unknown));
  CHECK_FALSE(prefix_error(missing, valid).empty());
  auto no_quorum = outcomes;
  no_quorum.at(0).replies = msg::kF;
  CHECK_FALSE(prefix_error(no_quorum, valid).empty());
  auto duplicate = outcomes;
  duplicate.push_back(outcomes.front());
  CHECK_FALSE(prefix_error(duplicate, valid).empty());
}

// The timer rule end to end. The leader of view 1 is squeezed hard enough that
// the fifty transfers take several times as long as they should — but it is
// never mute for as long as the view-change timer, so it never goes a whole
// timeout without executing something. A leader like that must not be deposed
// however long the whole burst takes, because the timer is for the earliest
// request still waiting and executing one restarts it.
TEST_CASE("a leader that is only slow is not deposed") {
  const auto to = test_config().replica_timeout;
  const auto res = run_stalled_set10({"n1"}, Stall{to / 2, to / 20, 0});

  REQUIRE_MESSAGE(res.elapsed >= to, "the burst finished inside one timer, so this test proves nothing");
  CHECK_MESSAGE(res.rounds == 0, res.rounds, " view-change round(s) in ", std::chrono::duration<double, std::milli>(res.elapsed).count(),
                "ms against a leader that never went a whole timeout without executing something");
  check_ring_completed(res);
}

// What happens after the trigger has fired anyway. The squeeze here is longer
// than the view-change timer, so the backups are right to call a view change and
// no timer rule can prevent it; the cluster goes through a few rounds while
// whoever is leading is off the air, and then the machine frees up. Every one of
// the fifty transfers must still be executed and answered.
//
// Before the fix this is where the requests went missing: a slot that a later
// view re-proposed lost its prepared status, so it vanished from the P set of
// the next VIEW-CHANGE, the next O set came back empty, and each round threw
// away what the round before it had agreed on.
TEST_CASE("a spurious view change costs latency, never a request") {
  const auto to = test_config().replica_timeout;
  PrefixSnapshots prefixes;
  const auto res = run_stalled_set10(msg::node_ids(), Stall{6 * to / 5, 2 * to / 5, 4}, &prefixes);

  REQUIRE_MESSAGE(res.rounds > 0, "the squeeze provoked no view change, so this test proves nothing");
  CHECK(res.no_reply == 0);
  CHECK(res.skipped == 0);
  CHECK(res.executed == static_cast<int>(res.set.txns.size()));
  REQUIRE(res.outcomes.size() == res.set.txns.size());
  CHECK(res.conserved);
  const auto error = prefix_error(res.outcomes, prefixes);
  CHECK_MESSAGE(error.empty(), error);
}

// The A/B behind the retry rule, run deterministically rather than by loading
// the machine. The same squeeze is applied twice: once with the client budget
// capped at its attempt floor, which is exactly the old fixed rule, and once
// with the shipped progress rule.
//
// The regime this reproduces is the one that matters and the one a loaded
// machine will not reproduce on demand: the cluster is *slow but working*. The
// replicas keep releasing what they held and answering somebody, so the hub is
// never silent for a stall window and the progress rule keeps waiting, while a
// fixed budget expires against a cluster that is visibly making progress.
//
// The assertion is one-sided on purpose. The progress rule must answer
// everything; how badly the fixed budget does depends on how the squeeze lines
// up with the timers, so that half is reported rather than required.
TEST_CASE("the progress rule beats a fixed budget") {
  const auto to = test_config().replica_timeout;
  const Stall sq{6 * to / 5, 2 * to / 5, 4};
  // The client timer is pulled down to half a replica timeout so that the fixed
  // budget — the attempt floor times the client timer — is shorter than the
  // squeezed cluster takes to work through the fifty transfers. That inequality
  // is the failure: the budget runs out while the replicas are still executing.
  //
  // The stall window is then pinned to the *replica* timer rather than left at
  // its default of four client timers, which the line above would have halved
  // along with everything else. The squeeze is mute for 1.2 replica timeouts at
  // a stretch, so a window of eight of them cannot elapse in silence however
  // slow the build is — and that has to be true by construction, not by luck.
  auto timers = [](driver::Config& c) {
    c.client_timeout = c.replica_timeout / 2;
    c.client_stall_window = 8 * c.replica_timeout;
  };

  const auto fixed = run_stalled_set10_with(msg::node_ids(), sq, [&timers](driver::Config& c) {
    timers(c);
    // A cap equal to the floor is the old rule: the attempts run out and the
    // request is abandoned, whatever the cluster is doing.
    c.max_attempts = c.min_attempts;
  });
  const auto progress = run_stalled_set10_with(msg::node_ids(), sq, timers);

  MESSAGE("fixed budget of ", test_config().min_attempts, " attempts: ", fixed.executed, "/", fixed.set.txns.size(),
          " replied over ", fixed.rounds, " view-change round(s) in ", std::chrono::duration<double, std::milli>(fixed.elapsed).count(), "ms");
  MESSAGE("progress rule: ", progress.executed, "/", progress.set.txns.size(), " replied over ", progress.rounds,
          " view-change round(s) in ", std::chrono::duration<double, std::milli>(progress.elapsed).count(), "ms");

  CHECK_MESSAGE(progress.no_reply == 0, "the progress rule abandoned ", progress.no_reply,
                " request(s) against a cluster that kept answering other clients throughout");
  CHECK_MESSAGE(progress.executed >= fixed.executed, "the progress rule answered ", progress.executed,
                " requests and the fixed budget ", fixed.executed,
                "; it is strictly more patient, so it cannot answer fewer");
}

}  // TEST_SUITE
