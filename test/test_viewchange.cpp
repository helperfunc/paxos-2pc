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
#include <functional>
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

driver::SetResult run_stalled_set10_with(const std::vector<std::string>& nodes, const Stall& sq,
                                         const std::function<void(driver::Config&)>& tune);

// run_stalled_set10 runs set 10 — fifty concurrent transfers in a ring — with
// the named replicas squeezed as described.
driver::SetResult run_stalled_set10(const std::vector<std::string>& nodes, const Stall& sq) {
  return run_stalled_set10_with(nodes, sq, [](driver::Config&) {});
}

// run_stalled_set10_with is the same with a hook that adjusts the
// configuration, so that one squeeze can be run under two different client
// retry rules.
driver::SetResult run_stalled_set10_with(const std::vector<std::string>& nodes, const Stall& sq,
                                         const std::function<void(driver::Config&)>& tune) {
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
          " replied over ", fixed.rounds, " view-change round(s) in ", fixed.elapsed.count(), "ms");
  MESSAGE("progress rule: ", progress.executed, "/", progress.set.txns.size(), " replied over ", progress.rounds,
          " view-change round(s) in ", progress.elapsed.count(), "ms");

  CHECK_MESSAGE(progress.no_reply == 0, "the progress rule abandoned ", progress.no_reply,
                " request(s) against a cluster that kept answering other clients throughout");
  CHECK_MESSAGE(progress.executed >= fixed.executed, "the progress rule answered ", progress.executed,
                " requests and the fixed budget ", fixed.executed,
                "; it is strictly more patient, so it cannot answer fewer");
}

}  // TEST_SUITE
