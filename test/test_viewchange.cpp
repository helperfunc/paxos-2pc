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
  c.max_retries = 3;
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

// run_stalled_set10 runs set 10 — fifty concurrent transfers in a ring — with
// the named replicas squeezed as described.
driver::SetResult run_stalled_set10(const std::vector<std::string>& nodes, const Stall& sq) {
  const testcase::Set set = load_set(tests_dir() + "testcases.csv", 10);
  auto cfg = test_config();
  cfg.stall_nodes = nodes;
  cfg.stall_for = sq.mute;
  cfg.stall_run_for = sq.run;
  cfg.stall_cycles = sq.cycles;
  // Six messages is one pre-prepare broadcast: the backups learn that work
  // exists and start their view-change timers, and then the squeeze begins.
  cfg.stall_after = 6;
  // A squeezed cluster is genuinely slower, so the clients get a budget that
  // outlasts the squeeze. What is under test is that every request is eventually
  // executed and answered, not that a cluster running at a fraction of its speed
  // still answers inside the ordinary budget: a client that runs out of patience
  // is not the protocol losing a request.
  cfg.client_timeout = 3 * cfg.replica_timeout;
  cfg.max_retries = 12;
  driver::MemCluster cluster(false);
  client::Hub hub(cluster.client_transport(), cfg.client_timeout, cfg.max_retries);
  hub.start();
  std::string out;
  driver::Driver d(cfg, &cluster, &hub, driver::string_sink(&out));
  auto res = d.run_set(set);
  REQUIRE(res.has_value());
  hub.stop();
  cluster.close();
  return *res;
}

// check_ring_completed asserts what set 10 must always end with: every transfer
// answered, money conserved, and — because the fifty one-unit transfers form a
// closed ring — every client back on ten units at every replica.
void check_ring_completed(const driver::SetResult& res) {
  CHECK_MESSAGE(res.no_reply == 0, res.no_reply, " of ", res.set.txns.size(), " transfers went unanswered after ",
                res.rounds, " view-change round(s) in ", res.elapsed.count(), "ms");
  CHECK(res.executed == static_cast<int>(res.set.txns.size()));
  CHECK(res.conserved);
  CHECK(res.consistent);
  for (const auto& id : msg::node_ids()) {
    CAPTURE(id);
    CHECK(res.balances.at(id) == kFresh);
  }
}

}  // namespace

TEST_SUITE("viewchange") {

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
  CHECK_MESSAGE(res.rounds == 0, res.rounds, " view-change round(s) in ", res.elapsed.count(),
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
  const auto res = run_stalled_set10(msg::node_ids(), Stall{6 * to / 5, 2 * to / 5, 4});

  REQUIRE_MESSAGE(res.rounds > 0, "the squeeze provoked no view change, so this test proves nothing");
  check_ring_completed(res);
}

}  // TEST_SUITE
