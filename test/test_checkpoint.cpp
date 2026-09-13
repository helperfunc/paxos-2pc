// The end-to-end side of checkpointing: the supplied test file run with a
// period small enough that checkpoints actually happen, and what changes when
// they do.
//
// Checkpointing is off unless --checkpoint-period switches it on, so none of
// this touches a plain run; the baseline suite is what holds that.
#include "doctest.h"

#include <cstdlib>
#include <map>
#include <string>
#include <vector>

#include "client/client.hpp"
#include "driver/cluster.hpp"
#include "driver/driver.hpp"
#include "msg/msg.hpp"
#include "testcase/testcase.hpp"

TEST_SUITE("checkpoint") {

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

using Balances = std::vector<int>;

const Balances kFresh{10, 10, 10, 10, 10, 10, 10, 10, 10, 10};
const std::vector<std::string> kAll{"n1", "n2", "n3", "n4", "n5", "n6", "n7"};

struct Expectation {
  std::map<std::string, Balances> balances;
  int no_reply = 0;
  int installed = 0;
};

std::map<std::string, Balances> same(const std::vector<std::string>& nodes, const Balances& b) {
  std::map<std::string, Balances> m;
  for (const auto& n : nodes) m[n] = b;
  return m;
}

std::map<std::string, Balances> merge(std::map<std::string, Balances> a, const std::map<std::string, Balances>& b) {
  for (const auto& [k, v] : b) a[k] = v;
  return a;
}

// checkpointed_expected records the supplied test file with checkpointing.
// Set 4's leader n1 hides from n6 and n7 is offline. The four checkpoints n6
// can receive do not prove a stable checkpoint, so it must remain behind.
//
// Set 6 has all seven replicas live, so the in-dark n6 there reaches a full
// 2f+1 certificate -- but it already caught up in that set without
// checkpointing, under the honest leader of view 2, so its balances do not move.
//
//                                       A   B   C   D   E   F   G   H   I   J
const std::map<int, Expectation>& checkpointed_expected() {
  static const std::map<int, Expectation> m = {
      {1, {same(kAll, {9, 9, 9, 9, 14, 10, 10, 10, 10, 10}), 0, 0}},
      {2,
       {merge(same({"n1", "n2", "n3", "n4", "n5"}, {10, 10, 10, 10, 10, 10, 9, 0, 10, 21}),
              same({"n6", "n7"}, kFresh)),
        0, 0}},
      {3,
       {merge(same({"n1", "n3", "n4", "n5", "n6"}, {9, 11, 8, 12, 7, 13, 6, 14, 10, 10}),
              same({"n2", "n7"}, kFresh)),
        0, 0}},
      {4,
       {merge(merge(same({"n1", "n2", "n3", "n4", "n5"}, {9, 10, 10, 10, 11, 10, 10, 10, 10, 10}),
                    same({"n6"}, kFresh)),
              same({"n7"}, kFresh)),
        0, 0}},
      {5, {same(kAll, {9, 9, 9, 9, 10, 10, 11, 11, 11, 11}), 0, 1}},
      {6, {same(kAll, {9, 9, 9, 9, 14, 10, 10, 10, 10, 10}), 0, 1}},
      {7, {same(kAll, kFresh), 5, 0}},
      {8,
       {merge(same({"n1", "n2", "n3", "n4", "n5", "n6"}, {9, 11, 8, 12, 7, 13, 6, 14, 10, 10}),
              same({"n7"}, kFresh)),
        0, 1}},
      {9,
       {merge(same({"n3", "n4", "n5", "n6", "n7"}, {9, 11, 9, 11, 9, 11, 9, 11, 10, 10}),
              same({"n1", "n2"}, kFresh)),
        0, 1}},
      {10, {same(kAll, kFresh), 0, 0}},
  };
  return m;
}

testcase::Set load_set(const std::string& path, int number) {
  auto sets = testcase::load(path);
  REQUIRE(sets.has_value());
  for (const auto& s : *sets)
    if (s.number == number) return s;
  FAIL("no such set in ", path);
  return testcase::Set{};
}

}  // namespace

// The whole supplied file at a period of three. A checkpoint does not authorize
// recovery until the receiving replica has the complete 2f+1 proof.
TEST_CASE("testcases.csv with checkpointing on") {
  auto sets = testcase::load(tests_dir() + "testcases.csv");
  REQUIRE(sets.has_value());
  auto cfg = test_config();
  cfg.checkpoint_period = 3;
  driver::MemCluster cluster(false);
  client::Hub hub(cluster.client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();
  std::string out;
  driver::Driver d(cfg, &cluster, &hub, driver::string_sink(&out));

  for (const auto& s : *sets) {
    CAPTURE(s.number);
    auto res = d.run_set(s);
    REQUIRE(res.has_value());
    const auto it = checkpointed_expected().find(s.number);
    REQUIRE(it != checkpointed_expected().end());
    const Expectation& exp = it->second;
    CHECK(res->conserved);
    CHECK(res->consistent);
    CHECK(res->no_reply == exp.no_reply);
    CHECK(res->installed == exp.installed);
    for (const auto& [id, bal] : exp.balances) {
      CAPTURE(id);
      CHECK(res->balances[id] == bal);
    }
    // A replica that is not live must not have touched its state at all, not
    // even through a checkpoint.
    for (const auto& id : msg::node_ids()) {
      if (s.is_live(id)) continue;
      CAPTURE(id);
      CHECK(res->balances[id] == kFresh);
    }
  }
  hub.stop();
  cluster.close();
}

// The supplied set 4 leaves only four checkpoint senders visible to n6. Making
// n7 live gives it a fifth donor, allowing recovery with a complete proof.
TEST_CASE("an in-dark replica catches up only with a full checkpoint proof") {
  bool fifth_donor = false;
  SUBCASE("four visible checkpoint donors") {}
  SUBCASE("five visible checkpoint donors") { fifth_donor = true; }
  auto set = load_set(tests_dir() + "testcases.csv", 4);
  if (fifth_donor) set.live.push_back("n7");
  auto cfg = test_config();
  cfg.checkpoint_period = 2;
  driver::MemCluster cluster(false);
  client::Hub hub(cluster.client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();
  std::string out;
  driver::Driver d(cfg, &cluster, &hub, driver::string_sink(&out));
  auto res = d.run_set(set);
  REQUIRE(res.has_value());
  hub.stop();

  const Balances want{9, 10, 10, 10, 11, 10, 10, 10, 10, 10};
  CHECK(res->balances["n6"] == (fifth_donor ? want : kFresh));
  for (const auto& id : {"n1", "n2", "n3", "n4", "n5"}) {
    CAPTURE(id);
    CHECK(res->balances[id] == want);
  }
  CHECK(res->conserved);
  CHECK(res->no_reply == 0);
  CHECK_MESSAGE(res->installed == 0, "set 4 is supposed to finish in view 1");

  // n6 says how it got there.
  node::Node* n6 = cluster.node_for("n6");
  const auto transfers = n6->run_on([n6] { return n6->state_transfers(); });
  CHECK(transfers.empty() == !fifth_donor);
  cluster.close();
}

// The new inspection command.
TEST_CASE("PrintCheckpoints reports the certificates") {
  const auto set = load_set(tests_dir() + "testcases.csv", 1);
  auto cfg = test_config();
  cfg.checkpoint_period = 2;
  driver::MemCluster cluster(false);
  client::Hub hub(cluster.client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();
  std::string out;
  driver::Driver d(cfg, &cluster, &hub, driver::string_sink(&out));
  REQUIRE(d.run_set(set).has_value());
  out.clear();
  d.print_checkpoints();
  hub.stop();
  cluster.close();

  REQUIRE_MESSAGE(out.find("-- PrintCheckpoints --") != std::string::npos, "PrintCheckpoints printed no block");
  for (const char* want : {"period=2", "seq=2", "matching="}) {
    CAPTURE(want);
    CHECK(out.find(want) != std::string::npos);
  }
  CHECK_MESSAGE(out.find("stable=true") != std::string::npos,
                "no checkpoint became stable in a set with seven honest replicas");
}

// With checkpointing off the command says so rather than reporting an empty
// period, and --auto leaves the section out altogether -- which is what the
// baseline suite checks from the other side.
TEST_CASE("PrintCheckpoints says checkpointing is off when it is") {
  const auto set = load_set(tests_dir() + "testcases.csv", 1);
  const auto cfg = test_config();  // checkpoint_period stays at its default of 0
  driver::MemCluster cluster(false);
  client::Hub hub(cluster.client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();
  std::string out;
  driver::Driver d(cfg, &cluster, &hub, driver::string_sink(&out));
  REQUIRE(d.run_set(set).has_value());
  out.clear();
  d.print_checkpoints();
  hub.stop();
  cluster.close();

  CHECK(out.find("checkpointing is off") != std::string::npos);
}

// The specification's explicit requirement that the data of completed instances
// is not discarded: after a checkpoint has gone stable, PrintStatus and PrintLog
// still answer for the sequence numbers below it.
TEST_CASE("old sequence numbers survive a checkpoint") {
  const auto set = load_set(tests_dir() + "testcases.csv", 1);
  auto cfg = test_config();
  cfg.checkpoint_period = 2;
  driver::MemCluster cluster(false);
  client::Hub hub(cluster.client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();
  std::string out;
  driver::Driver d(cfg, &cluster, &hub, driver::string_sink(&out));
  REQUIRE(d.run_set(set).has_value());
  out.clear();
  d.print_status(1);
  d.print_log("n3");
  hub.stop();
  cluster.close();

  CHECK_MESSAGE(out.find("n3=E") != std::string::npos, "sequence number 1 was discarded by the checkpoint at 2");
  CHECK_MESSAGE(out.find("seq=1  ") != std::string::npos, "PrintLog(n3) no longer shows sequence number 1");
}

}  // TEST_SUITE
