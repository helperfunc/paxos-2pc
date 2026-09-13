// The smoke test for the deployment the assignment asks for: seven operating
// system processes talking over TCP. It skips cleanly when the loopback ports
// are already in use, because a sibling run may legitimately hold them.
#include "doctest.h"

#include <chrono>
#include <string>
#include <thread>
#include <vector>

#include "client/client.hpp"
#include "common/net.hpp"
#include "driver/cluster.hpp"
#include "driver/driver.hpp"
#include "testcase/testcase.hpp"

namespace {

bool ports_free() {
  for (const auto& a : driver::every_addr())
    if (!common::port_free(a)) return false;
  return true;
}

std::string tests_dir() { return std::string(PBFT_PROJECT_DIR) + "/tests/"; }

}  // namespace

TEST_SUITE("process") {

TEST_CASE("seven real replica processes agree over TCP") {
  if (!ports_free()) {
    MESSAGE("the loopback ports 9400-9407 are in use; skipping");
    return;
  }
  auto sets = testcase::load(tests_dir() + "testcases.csv");
  REQUIRE(sets.has_value());

  auto cluster = driver::ProcCluster::start(PBFT_BINARY, false);
  REQUIRE(cluster.has_value());

  auto cfg = driver::default_config();
  cfg.stagger = driver::Millis(20);
  client::Hub hub((*cluster)->client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();
  std::string out;
  driver::Driver d(cfg, cluster->get(), &hub, driver::string_sink(&out));

  // Set 7 gives the clients no quorum to talk to, so it is only as long as
  // their retry budget. A shorter budget reaches the same end state and keeps
  // the smoke test to a few seconds.
  auto quick = cfg;
  quick.client_timeout = driver::Millis(1500);
  quick.min_attempts = 2;
  driver::Driver d_quick(quick, cluster->get(), &hub, driver::string_sink(&out));

  struct Case {
    int set;
    int no_reply;
    int installed;
    std::vector<int> n1;
  };
  // Set 1 (all seven honest), set 5 (the equivocating leader, which forces a
  // view change) and set 7 (no agreement is possible, so every client gives
  // up) exercise the normal case, the view change and the give-up path over
  // real sockets.
  const std::vector<Case> cases{{1, 0, 0, {9, 9, 9, 9, 14, 10, 10, 10, 10, 10}},
                                {5, 0, 1, {9, 9, 9, 9, 10, 10, 11, 11, 11, 11}},
                                {7, 5, 0, {10, 10, 10, 10, 10, 10, 10, 10, 10, 10}}};
  for (const auto& c : cases) {
    CAPTURE(c.set);
    testcase::Set set;
    for (const auto& s : *sets)
      if (s.number == c.set) set = s;
    REQUIRE(set.number == c.set);
    auto res = (c.set == 7 ? d_quick : d).run_set(set);
    REQUIRE(res.has_value());
    CHECK(res->no_reply == c.no_reply);
    CHECK(res->unreachable.empty());
    CHECK(res->conserved);
    CHECK(res->consistent);
    CHECK(res->installed == c.installed);
    // Every live replica ends where n1 does in these three sets.
    for (const auto& id : set.live) {
      CAPTURE(id);
      CHECK(res->balances[id] == c.n1);
    }
  }
  hub.stop();
  (*cluster)->close();
}

// A driver that is killed rather than shut down must not leave seven replicas
// holding 9401-9407: a stale cluster makes every later run fail at start-up
// with a bind error, which is how a single crash turns into a permanently
// broken deployment.
TEST_CASE("replicas leave with their driver") {
  if (!ports_free()) {
    MESSAGE("the loopback ports 9400-9407 are in use; skipping");
    return;
  }
  auto cluster = driver::ProcCluster::start(PBFT_BINARY, false);
  REQUIRE(cluster.has_value());
  // Drop the pipes the way a dying driver does, without killing anybody, and
  // wait for the replicas to notice.
  (*cluster)->release_parent_pipes();
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(20);
  bool freed = false;
  while (std::chrono::steady_clock::now() < deadline) {
    bool all = true;
    for (const auto& [id, a] : driver::default_addrs())
      if (!common::port_free(a)) all = false;
    if (all) {
      freed = true;
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  CHECK_MESSAGE(freed, "the replicas outlived their driver and are still holding 9401-9407");
  (*cluster)->close();
}

}  // TEST_SUITE
