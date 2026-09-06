// In-process integration: seven replicas and the client hub on their own event
// loops inside this test binary, driven end to end through the same Driver the
// binary uses, over both CSV files.
//
// Every protocol timer is multiplied by PBFT_TIME_SCALE (default 1). Raise it
// when the machine is loaded: the ratios between the timers, and with them the
// behaviour each set exercises, are unchanged.
#include "doctest.h"

#include <cstdlib>
#include <map>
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

using Balances = std::vector<int>;

const Balances kFresh{10, 10, 10, 10, 10, 10, 10, 10, 10, 10};
const std::vector<std::string> kAll{"n1", "n2", "n3", "n4", "n5", "n6", "n7"};

// expectation describes what a test set must produce.
struct Expectation {
  std::map<std::string, Balances> balances;
  int no_reply = 0;
  int installed = 0;
  int rounds = 0;  // when non-zero, the number of view-change rounds started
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

//                                       A   B   C   D   E   F   G   H   I   J
const std::map<int, Expectation>& testcases_expected() {
  static const std::map<int, Expectation> m = {
      {1, {same(kAll, {9, 9, 9, 9, 14, 10, 10, 10, 10, 10}), 0, 0, 0}},
      {2,
       {merge(same({"n1", "n2", "n3", "n4", "n5"}, {10, 10, 10, 10, 10, 10, 9, 0, 10, 21}),
              same({"n6", "n7"}, kFresh)),
        0, 0, 0}},
      {3,
       {merge(same({"n1", "n3", "n4", "n5", "n6"}, {9, 11, 8, 12, 7, 13, 6, 14, 10, 10}),
              same({"n2", "n7"}, kFresh)),
        0, 0, 0}},
      {4,
       {merge(same({"n1", "n2", "n3", "n4", "n5"}, {9, 10, 10, 10, 11, 10, 10, 10, 10, 10}),
              same({"n6", "n7"}, kFresh)),
        0, 0, 0}},
      {5, {same(kAll, {9, 9, 9, 9, 10, 10, 11, 11, 11, 11}), 0, 1, 1}},
      {6, {same(kAll, {9, 9, 9, 9, 14, 10, 10, 10, 10, 10}), 0, 1, 1}},
      {7, {same(kAll, kFresh), 5, 0, 0}},
      {8,
       {merge(same({"n1", "n2", "n3", "n4", "n5", "n6"}, {9, 11, 8, 12, 7, 13, 6, 14, 10, 10}),
              same({"n7"}, kFresh)),
        0, 1, 1}},
      {9,
       {merge(same({"n3", "n4", "n5", "n6", "n7"}, {9, 11, 9, 11, 9, 11, 9, 11, 10, 10}),
              same({"n1", "n2"}, kFresh)),
        0, 1, 2}},
      {10, {same(kAll, kFresh), 0, 0, 0}},
  };
  return m;
}

const std::map<int, Expectation>& demo_expected() {
  static const std::map<int, Expectation> m = {
      {1,
       {merge(same({"n1", "n2", "n3", "n4", "n5"}, {9, 11, 9, 11, 9, 11, 9, 11, 9, 11}),
              same({"n6", "n7"}, kFresh)),
        0, 0, 0}},
      {2,
       {merge(same({"n1", "n2", "n3", "n4", "n5"}, {9, 11, 9, 11, 9, 11, 9, 11, 9, 11}),
              same({"n6", "n7"}, kFresh)),
        0, 0, 0}},
      {3, {same(kAll, {9, 11, 9, 11, 9, 11, 9, 11, 9, 11}), 0, 1, 1}},
      {4,
       {merge(same({"n3", "n4", "n5", "n6", "n7"}, {9, 11, 9, 11, 9, 11, 9, 11, 9, 11}),
              same({"n1", "n2"}, kFresh)),
        0, 1, 2}},
      {5, {same(kAll, kFresh), 0, 0, 0}},
  };
  return m;
}

void run_file(const std::string& path, const std::map<int, Expectation>& want) {
  auto sets = testcase::load(path);
  REQUIRE(sets.has_value());
  const auto cfg = test_config();
  driver::MemCluster cluster(false);
  client::Hub hub(cluster.client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();
  std::string out;
  driver::Driver d(cfg, &cluster, &hub, driver::string_sink(&out));

  for (const auto& s : *sets) {
    CAPTURE(s.number);
    auto res = d.run_set(s);
    REQUIRE(res.has_value());
    const auto it = want.find(s.number);
    REQUIRE(it != want.end());
    const Expectation& exp = it->second;

    // Invariants that hold for every set.
    CHECK(res->conserved);
    CHECK(res->consistent);
    CHECK(res->no_reply == exp.no_reply);
    CHECK(res->executed == static_cast<int>(s.txns.size()) - exp.no_reply);
    CHECK(res->installed == exp.installed);
    if (exp.rounds != 0) CHECK(res->rounds == exp.rounds);
    for (const auto& [id, bal] : exp.balances) {
      CAPTURE(id);
      CHECK(res->balances[id] == bal);
    }
    // A replica that is not live must not have touched its state at all.
    for (const auto& id : msg::node_ids()) {
      if (s.is_live(id)) continue;
      CAPTURE(id);
      CHECK(res->balances[id] == kFresh);
    }
  }
  hub.stop();
  cluster.close();
}

}  // namespace

TEST_SUITE("integration") {

TEST_CASE("segments keep a read-only row behind the transfers written above it") {
  std::vector<testcase::Txn> txns(4);
  txns[0].type = msg::ReqType::kTransfer;
  txns[1].type = msg::ReqType::kTransfer;
  txns[2].type = msg::ReqType::kRead;
  txns[3].type = msg::ReqType::kTransfer;
  const auto got = driver::Driver::segments(txns);
  REQUIRE(got.size() == 3);
  CHECK(got[0].size() == 2);
  CHECK(got[1].size() == 1);
  CHECK(got[2].size() == 1);
}

TEST_CASE("the demo test file") { run_file(tests_dir() + "demo.csv", demo_expected()); }

TEST_CASE("the official test file") { run_file(tests_dir() + "testcases.csv", testcases_expected()); }

TEST_CASE("no request is executed twice when the leader equivocates") {
  auto sets = testcase::load(tests_dir() + "testcases.csv");
  REQUIRE(sets.has_value());
  testcase::Set set;
  for (const auto& s : *sets)
    if (s.number == 5) set = s;
  REQUIRE(set.number == 5);

  const auto cfg = test_config();
  driver::MemCluster cluster(false);
  client::Hub hub(cluster.client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();
  std::string out;
  driver::Driver d(cfg, &cluster, &hub, driver::string_sink(&out));
  auto res = d.run_set(set);
  REQUIRE(res.has_value());
  // Four transfers of one unit each: exactly four senders lost a unit.
  for (const auto& [id, bal] : res->balances) {
    CAPTURE(id);
    int lost = 0;
    for (int b : bal)
      if (b < 10) lost += 10 - b;
    CHECK(lost == 4);
  }
  hub.stop();
  cluster.close();
}

// Set 7 is the set that cannot reach agreement: five replicas are live and one
// of them signs everything wrongly, so only four of the five needed votes ever
// verify. Every transfer must time out, every client must give up inside its
// retry budget, the driver must still print the set's report, and the run must
// go on to set 8.
TEST_CASE("set 7 reports and the run continues") {
  auto sets = testcase::load(tests_dir() + "testcases.csv");
  REQUIRE(sets.has_value());
  auto cfg = test_config();
  cfg.auto_run = true;
  cfg.sets = {7, 8};
  driver::MemCluster cluster(false);
  client::Hub hub(cluster.client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();
  std::string out;
  driver::Driver d(cfg, &cluster, &hub, driver::string_sink(&out));
  auto ok = d.run(*sets, nullptr);
  CHECK(ok.has_value());

  for (const auto* want : {"=== Set 7 ===", "replied: 0, no reply: 5", "NO REPLY after", "-- PrintDB --",
                           "-- PrintStatus (all sequence numbers) --", "-- PrintView --", "-- PrintLog(n1) --",
                           "=== Set 8 ==="}) {
    CAPTURE(want);
    CHECK(out.find(want) != std::string::npos);
  }
  // Nothing ever prepares in set 7, so no instance gets past PP anywhere, and
  // the two replicas that are not live never log anything and stay at X.
  const auto set7 = out.substr(out.find("=== Set 7 ==="), out.find("=== Set 8 ===") - out.find("=== Set 7 ==="));
  int status_lines = 0;
  std::size_t pos = 0;
  while ((pos = set7.find("PrintStatus(", pos)) != std::string::npos) {
    const std::size_t end = set7.find('\n', pos);
    const std::string line = set7.substr(pos, end - pos);
    pos = end;
    ++status_lines;
    CHECK(line.find("=P ") == std::string::npos);
    CHECK(line.find("=C ") == std::string::npos);
    CHECK(line.find("=E ") == std::string::npos);
    for (const auto* id : {"n6=X", "n7=X"}) CHECK(line.find(id) != std::string::npos);
    for (const auto* id : {"n1=PP", "n2=PP", "n3=PP", "n4=PP", "n5=PP"})
      CHECK(line.find(id) != std::string::npos);
  }
  CHECK(status_lines >= 4);
  hub.stop();
  cluster.close();
}

// brokenCluster makes chosen control calls fail, the way a replica process that
// has died makes them fail.
class BrokenCluster final : public driver::Cluster {
 public:
  BrokenCluster(driver::Cluster* inner, std::string node, std::string op, int times)
      : inner_(inner), node_(std::move(node)), op_(std::move(op)), times_(times) {}

  driver::ControlResult control(const std::string& id, const msg::ControlReq& req) override {
    const bool broken = id == node_ && (op_.empty() || op_ == req.op) && times_ != 0;
    if (broken) {
      if (times_ > 0) --times_;
      return std::unexpected(req.op + " on " + id + ": connection is shut down");
    }
    return inner_->control(id, req);
  }
  transport::TransportPtr client_transport() override { return inner_->client_transport(); }
  void close() override { inner_->close(); }

 private:
  driver::Cluster* inner_;
  std::string node_;
  std::string op_;
  int times_;
};

TEST_CASE("a replica that stops answering costs its row, not the run") {
  auto sets = testcase::load(tests_dir() + "testcases.csv");
  REQUIRE(sets.has_value());
  auto cfg = test_config();
  cfg.auto_run = true;
  cfg.sets = {7, 8};
  driver::MemCluster mem(false);
  BrokenCluster broken(&mem, "n4", msg::kOpPrintDB, -1);
  client::Hub hub(mem.client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();
  std::string out;
  driver::Driver d(cfg, &broken, &hub, driver::string_sink(&out));
  auto ok = d.run(*sets, nullptr);
  CHECK(ok.has_value());
  CHECK(out.find("! replica did not answer the inspection calls: n4:") != std::string::npos);
  CHECK(out.find("=== Set 7 ===") != std::string::npos);
  CHECK(out.find("=== Set 8 ===") != std::string::npos);
  hub.stop();
  mem.close();
}

// SkewedCluster moves a unit between two clients in one replica's PrintDB
// answer, the way a replica whose datastore had diverged would report it. The
// total stays at 100, so it is the agreement check and only the agreement check
// that has to notice.
class SkewedCluster final : public driver::Cluster {
 public:
  SkewedCluster(driver::Cluster* inner, std::string node) : inner_(inner), node_(std::move(node)) {}

  driver::ControlResult control(const std::string& id, const msg::ControlReq& req) override {
    auto r = inner_->control(id, req);
    if (r && id == node_ && req.op == msg::kOpPrintDB && r->balances.size() >= 2) {
      ++r->balances[0];
      --r->balances[1];
    }
    return r;
  }
  transport::TransportPtr client_transport() override { return inner_->client_transport(); }
  void close() override { inner_->close(); }

 private:
  driver::Cluster* inner_;
  std::string node_;
};

// The reference replica of the agreement check has to be one whose state can be
// compared at all. Set 10 is where getting that wrong showed: `n7` keeps `n1`
// and `n2` in the dark, so taking the first live replica as the reference made
// every comparison a no-op and the check reported agreement whatever the
// replicas held. These two runs pin both halves of the rule.
TEST_CASE("the agreement check notices a replica that disagrees") {
  auto sets = testcase::load(tests_dir() + "testcases.csv");
  REQUIRE(sets.has_value());
  testcase::Set set;
  for (const auto& s : *sets)
    if (s.number == 10) set = s;
  REQUIRE(set.number == 10);
  const auto cfg = test_config();

  auto run_with_skew = [&](const std::string& node) {
    driver::MemCluster mem(false);
    SkewedCluster skewed(&mem, node);
    client::Hub hub(mem.client_transport(), cfg.client_timeout, cfg.min_attempts);
    hub.start();
    std::string out;
    driver::Driver d(cfg, &skewed, &hub, driver::string_sink(&out));
    auto res = d.run_set(set);
    REQUIRE(res.has_value());
    d.summary(*res);
    hub.stop();
    mem.close();
    return std::pair<driver::SetResult, std::string>{*res, out};
  };

  SUBCASE("an honest replica that was not kept in the dark") {
    const auto [res, out] = run_with_skew("n3");
    CHECK_FALSE(res.consistent);
    CHECK(res.conserved);  // the skew moves a unit; it does not create one
    CHECK(out.find("honest live replicas agree: false") != std::string::npos);
  }
  SUBCASE("a replica the Byzantine replica kept in the dark") {
    // n1 is one of n7's dark targets, so it may legitimately fall behind and a
    // difference there is not disagreement.
    const auto [res, out] = run_with_skew("n1");
    CHECK(res.consistent);
    CHECK(out.find("honest live replicas agree: true") != std::string::npos);
  }
}

TEST_CASE("a set that cannot even be set up does not abort the run") {
  auto sets = testcase::load(tests_dir() + "demo.csv");
  REQUIRE(sets.has_value());
  auto cfg = test_config();
  cfg.auto_run = true;
  cfg.sets = {1, 2};
  driver::MemCluster mem(false);
  // Flush stops at the first replica that will not answer, so one failure is
  // enough to take out set 1 and leave set 2 alone.
  BrokenCluster broken(&mem, "n4", msg::kOpFlush, 1);
  client::Hub hub(mem.client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();
  std::string out;
  driver::Driver d(cfg, &broken, &hub, driver::string_sink(&out));
  auto ok = d.run(*sets, nullptr);
  CHECK_FALSE(ok.has_value());
  if (!ok) CHECK(ok.error().find("[1]") != std::string::npos);
  CHECK(out.find("!! set 1 could not be run: flushing n4 for set 1:") != std::string::npos);
  CHECK(out.find("=== Set 2 ===") != std::string::npos);
  hub.stop();
  mem.close();
}

}  // TEST_SUITE
