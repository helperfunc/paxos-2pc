// The SmallBank benchmark: the workload generator and the measurement on their
// own, then the whole thing end to end against a real seven-replica cluster and
// the real consensus path.
#include "doctest.h"

#include <cmath>
#include <cstdlib>
#include <map>
#include <set>
#include <string>
#include <vector>

#include "bench/bench.hpp"
#include "client/client.hpp"
#include "common/timing.hpp"
#include "driver/cluster.hpp"
#include "driver/driver.hpp"
#include "msg/msg.hpp"
#include "node/node.hpp"
#include "testcase/testcase.hpp"

TEST_SUITE("bench") {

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

// StubSubmitter answers every operation the way a healthy cluster would, so
// that run's accounting can be checked without a cluster.
class StubSubmitter final : public bench::Submitter {
 public:
  StubSubmitter(int fail_each, int drop_each) : fail_each_(fail_each), drop_each_(drop_each) {}

  std::vector<client::Outcome> submit(const std::vector<bench::Op>& ops,
                                      const std::vector<std::string>& clients) override {
    std::vector<client::Outcome> out;
    out.reserve(ops.size());
    for (std::size_t i = 0; i < ops.size(); ++i) {
      const int n = static_cast<int>(i) + 1;
      auto req = std::make_shared<msg::Request>();
      req->client = clients[i % clients.size()];
      req->type = ops[i].type;
      req->sender = ops[i].sender;
      req->receiver = ops[i].receiver;
      req->amount = ops[i].amount;
      req->seal();
      seen_clients.insert(req->client);
      client::Outcome o;
      o.req = req;
      o.latency = std::chrono::microseconds(1000 + n);
      if (drop_each_ > 0 && n % drop_each_ == 0) {
        o.ok = false;
        o.gave_up = "stub";
      } else if (fail_each_ > 0 && n % fail_each_ == 0) {
        o.ok = true;
        o.result = "FAILED (insufficient checking)";
      } else {
        o.ok = true;
        o.result = "SUCCESS";
      }
      out.push_back(std::move(o));
    }
    return out;
  }

  std::set<std::string> seen_clients;

 private:
  int fail_each_;
  int drop_each_;
};

// Fixture is a driver over an in-process cluster, ready to run a benchmark.
struct Fixture {
  driver::Config cfg = test_config();
  driver::MemCluster cluster{false};
  client::Hub hub{cluster.client_transport(), cfg.client_timeout, cfg.min_attempts};
  std::string out;
  driver::Driver d{cfg, &cluster, &hub, driver::string_sink(&out)};

  Fixture() { hub.start(); }
  ~Fixture() {
    hub.stop();
    cluster.close();
  }
  Fixture(const Fixture&) = delete;
  Fixture& operator=(const Fixture&) = delete;
};

bench::Config small_config(int ops, int accounts) {
  bench::Config c;
  c.ops = ops;
  c.accounts = accounts;
  return c;
}

// Accounts is the two balances of every seeded account, in account order.
struct Accounts {
  std::vector<int> checking;
  std::vector<int> savings;
};

// TypeFixture funds a small account population through the ordinary per-set
// flush and then issues single operations through the real client hub, so that
// each transaction type's effect is read back off the replicated datastore
// after it has been through consensus.
struct TypeFixture : Fixture {
  static constexpr int kAccounts = 3;
  static constexpr int kChecking = 100;
  static constexpr int kSavings = 50;

  TypeFixture() {
    cfg.bench_accounts = kAccounts;
    cfg.bench_checking = kChecking;
    cfg.bench_savings = kSavings;
    // The driver copies the configuration, so it has to be built after the
    // benchmark population is set.
    d = driver::Driver(cfg, &cluster, &hub, driver::string_sink(&out));
    reset();
  }

  // reset flushes the cluster back to the funded starting state.
  void reset() {
    testcase::Set s;
    s.number = 0;
    s.live = msg::node_ids();
    s.attack_raw = "[]";
    REQUIRE(d.flush(s).has_value());
  }

  // apply issues one operation and returns its outcome.
  client::Outcome apply(msg::ReqType type, int sender, int receiver, int amount) {
    client::Row row;
    row.index = 0;
    row.type = type;
    row.sender = bench::account_name(sender);
    row.receiver = receiver < 0 ? std::string() : bench::account_name(receiver);
    row.amount = amount;
    row.client = "A";
    auto out_rows = hub.run_segment({row}, driver::Millis(0), cfg.set_deadline);
    REQUIRE(out_rows.size() == 1);
    REQUIRE_MESSAGE(out_rows[0].ok, "the operation went unanswered");
    return out_rows[0];
  }

  // accounts_of reads one replica's benchmark accounts back.
  Accounts accounts_of(const std::string& id) {
    msg::ControlReq q;
    q.op = msg::kOpPrintBench;
    auto r = cluster.control(id, q);
    REQUIRE(r.has_value());
    return Accounts{r->bench_checking, r->bench_savings};
  }

  // agreed reads the accounts back and requires all seven replicas to hold the
  // same thing, which is the property every one of these cases rests on.
  Accounts agreed() {
    const Accounts ref = accounts_of("n1");
    for (const auto& id : msg::node_ids()) {
      CAPTURE(id);
      const Accounts other = accounts_of(id);
      CHECK(other.checking == ref.checking);
      CHECK(other.savings == ref.savings);
    }
    return ref;
  }
};

}  // namespace

// ---------------------------------------------------------------------------
// The workload
// ---------------------------------------------------------------------------

// The benchmark names its accounts and the replica names them back; if the two
// ever drift the workload would address accounts nobody funded.
TEST_CASE("the account names agree") {
  for (int i : {0, 1, 7, 99}) {
    CAPTURE(i);
    CHECK(bench::account_name(i) == node::bench_account_name(i));
  }
}

TEST_CASE("the mix is honoured") {
  bench::Config cfg;
  cfg.ops = 6000;
  bench::Generator g(cfg);
  std::map<std::string, int> seen;
  for (int i = 0; i < cfg.ops; ++i) ++seen[g.next().name];
  REQUIRE(seen.size() == 6);
  const std::map<std::string, int> want{{"Amalgamate", 15},      {"Balance", 15},         {"DepositChecking", 15},
                                        {"SendPayment", 25},     {"TransactSavings", 15}, {"WriteCheck", 15}};
  for (const auto& [name, weight] : want) {
    CAPTURE(name);
    const double share = 100.0 * seen[name] / cfg.ops;
    CHECK_MESSAGE(std::abs(share - weight) < 3.0, name, " is ", share, "% of the stream, want about ", weight, "%");
  }
}

TEST_CASE("the hot set takes its share") {
  bench::Config cfg;
  cfg.ops = 6000;
  bench::Generator g(cfg);
  int hot = 0;
  std::set<std::string> accounts;
  for (int i = 0; i < cfg.ops; ++i) {
    const auto op = g.next();
    if (op.hot) ++hot;
    accounts.insert(op.sender);
  }
  const double share = static_cast<double>(hot) / cfg.ops;
  CHECK_MESSAGE((share > 0.85 && share < 0.95), "hot-set share ", share, ", want about the configured 0.9");
  CHECK_MESSAGE(accounts.size() > static_cast<std::size_t>(cfg.hot),
                "the workload never left the hot set, so the cold accounts are unreachable");
}

TEST_CASE("the generator is deterministic") {
  bench::Config cfg;
  cfg.ops = 200;
  bench::Generator a(cfg);
  bench::Generator b(cfg);
  for (int i = 0; i < cfg.ops; ++i) {
    const auto x = a.next();
    const auto y = b.next();
    CHECK(x.name == y.name);
    CHECK(x.sender == y.sender);
    CHECK(x.receiver == y.receiver);
    CHECK(x.amount == y.amount);
  }
  // A different seed is a different stream.
  bench::Config other = cfg;
  other.seed = 2;
  bench::Generator c(other);
  bench::Generator d(cfg);
  int same = 0;
  for (int i = 0; i < cfg.ops; ++i)
    if (c.next().sender == d.next().sender) ++same;
  CHECK_MESSAGE(same < cfg.ops, "seed 2 produced exactly the stream of seed 1");
}

TEST_CASE("transfers never exceed their bounds") {
  bench::Config cfg;
  cfg.ops = 5000;
  cfg.max_amount = 7;
  bench::Generator g(cfg);
  for (int i = 0; i < cfg.ops; ++i) {
    const auto op = g.next();
    CAPTURE(op.name);
    if (op.type == msg::ReqType::kBalance || op.type == msg::ReqType::kAmalgamate) {
      CHECK(op.amount == 0);
    } else if (op.type == msg::ReqType::kTransactSavings) {
      // Signed: SmallBank's savings transaction goes both ways.
      CHECK(op.amount >= -cfg.max_amount);
      CHECK(op.amount <= cfg.max_amount);
    } else {
      CHECK(op.amount >= 1);
      CHECK(op.amount <= cfg.max_amount);
    }
    if (op.type == msg::ReqType::kAmalgamate || op.type == msg::ReqType::kSendPayment) {
      CHECK(!op.receiver.empty());
      CHECK(op.receiver != op.sender);
    }
  }
}

// The measurement itself: every operation lands in exactly one bucket, the
// per-type rows add up to the totals, and the failure rate counts both refusals
// and give-ups.
TEST_CASE("run accounts for every outcome") {
  bench::Config cfg;
  cfg.ops = 300;
  StubSubmitter sub(5, 25);
  const auto res = bench::run(cfg, sub);

  CHECK(res.issued == cfg.ops);
  CHECK(res.succeeded + res.failed + res.no_reply == cfg.ops);
  CHECK_MESSAGE(res.failed > 0, "the stub refused every fifth operation but none was counted as failed");
  CHECK_MESSAGE(res.no_reply > 0, "the stub dropped every twenty-fifth operation but none was counted");
  const double want_rate = static_cast<double>(res.failed + res.no_reply) / cfg.ops;
  CHECK(std::abs(res.failure_rate() - want_rate) < 1e-9);

  int issued = 0;
  int ok = 0;
  int failed = 0;
  int noreply = 0;
  for (const auto& st : res.by_type) {
    CAPTURE(st.name);
    issued += st.issued;
    ok += st.succeeded;
    failed += st.failed;
    noreply += st.no_reply;
    CHECK(st.issued == st.succeeded + st.failed + st.no_reply);
  }
  CHECK(issued == cfg.ops);
  CHECK(ok == res.succeeded);
  CHECK(failed == res.failed);
  CHECK(noreply == res.no_reply);
  CHECK(res.mean.count() > 0);
  CHECK(res.median.count() > 0);
  CHECK(res.p99 >= res.median);
  const double hf = res.measured_hot_fraction();
  CHECK_MESSAGE((hf > 0.85 && hf < 0.95), "measured hot-set share ", hf, ", want about the configured 0.9");
}

TEST_CASE("run uses the configured concurrency") {
  bench::Config cfg;
  cfg.ops = 60;
  cfg.clients = 4;
  StubSubmitter sub(0, 0);
  (void)bench::run(cfg, sub);
  CHECK_MESSAGE(sub.seen_clients.size() == 4, "the workload was spread over ", sub.seen_clients.size(),
                " client identities, want ", cfg.clients);
}

TEST_CASE("unissued benchmark rows are excluded from issued outcomes and measurements") {
  class PartialSubmitter final : public bench::Submitter {
   public:
    bool omit_skipped = false;
    int issued_hot = 0;
    std::vector<client::Outcome> submit(const std::vector<bench::Op>& ops,
                                      const std::vector<std::string>&) override {
      std::vector<client::Outcome> out(omit_skipped ? 3 : ops.size());
      for (std::size_t i = 0; i < out.size(); ++i) {
        out[i].ok = i < 2;
        out[i].result = i == 1 ? "FAILED (insufficient checking)" : "SUCCESS";
        out[i].skipped = i >= 3;
        out[i].attempts = i < 3 ? 1 : 0;
        out[i].latency = std::chrono::microseconds(i < 2 ? 100 : 999999);
        if (i < 3 && ops[i].hot) ++issued_hot;
      }
      return out;
    }
  } sub;
  SUBCASE("explicit skipped outcomes") { sub.omit_skipped = false; }
  SUBCASE("missing outcomes were never issued") { sub.omit_skipped = true; }
  bench::Config cfg;
  cfg.ops = 80;
  const auto res = bench::run(cfg, sub);
  CHECK(res.issued == 3);
  CHECK(res.succeeded == 1);
  CHECK(res.failed == 1);
  CHECK(res.no_reply == 1);
  CHECK(res.skipped == 77);
  CHECK(res.failure_rate() == doctest::Approx(2.0 / 3.0));
  CHECK(res.hot_hits == sub.issued_hot);
  CHECK(res.measured_hot_fraction() == doctest::Approx(static_cast<double>(sub.issued_hot) / 3.0));
  CHECK(res.mean == std::chrono::microseconds(100));
  CHECK(res.p99 == std::chrono::microseconds(100));
  int issued = 0;
  int skipped = 0;
  for (const auto& st : res.by_type) {
    CHECK(st.issued == st.succeeded + st.failed + st.no_reply);
    issued += st.issued;
    skipped += st.skipped;
  }
  CHECK(issued == res.issued);
  CHECK(skipped == res.skipped);
}

TEST_CASE("a benchmark stops each unanswered client and reports the remaining operations as skipped") {
  class SilentCluster final : public driver::Cluster {
   public:
    driver::ControlResult control(const std::string&, const msg::ControlReq&) override {
      return msg::ControlResp{};
    }
    transport::TransportPtr client_transport() override { return net.endpoint(msg::kClientEndpoint); }
    void close() override { net.close(); }
    transport::MemNetwork net;
  } cluster;
  auto cfg = test_config();
  cfg.client_timeout = driver::Millis(40);
  cfg.min_attempts = 1;
  cfg.max_attempts = 1;
  cfg.set_deadline = driver::Millis(2000);
  client::Hub hub(cluster.client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();
  std::string output;
  driver::Driver d(cfg, &cluster, &hub, driver::string_sink(&output));
  auto workload = small_config(60, 10);
  workload.clients = 3;
  workload.mix = {};
  workload.mix.deposit_checking = 100;
  const auto res = d.run_bench(workload);
  REQUIRE(res.has_value());
  CHECK(res->issued == 3);
  CHECK(res->no_reply == 3);
  CHECK(res->skipped == 57);
  CHECK(res->succeeded == 0);
  CHECK(res->failed == 0);
  CHECK(res->failure_rate() == 1);
  REQUIRE(res->by_type.size() == 1);
  CHECK(res->by_type[0].issued == 3);
  CHECK(res->by_type[0].no_reply == 3);
  CHECK(res->by_type[0].skipped == 57);
  d.print_bench(*res);
  CHECK(output.find("57 skipped") != std::string::npos);
  hub.stop();
  cluster.close();
}

// ---------------------------------------------------------------------------
// End to end
// ---------------------------------------------------------------------------

// Each of the six transaction types, one at a time, against a replicated
// datastore of three accounts funded with 100 checking and 50 savings. The
// SmallBank definitions are the specification of what these have to do, and two
// of them create or destroy money on purpose.
TEST_CASE("each transaction type has its documented effect") {
  TypeFixture f;
  const int c0 = TypeFixture::kChecking;
  const int s0 = TypeFixture::kSavings;

  SUBCASE("Balance reads the customer's total holdings") {
    const auto o = f.apply(msg::ReqType::kBalance, 0, -1, 0);
    CHECK(o.result == "SUCCESS");
    CHECK(o.balance == c0 + s0);
    CHECK(o.read_path == "read-only");
    // A read moves nothing.
    const auto a = f.agreed();
    CHECK(a.checking[0] == c0);
    CHECK(a.savings[0] == s0);
  }

  SUBCASE("DepositChecking adds to checking and nothing else") {
    CHECK(f.apply(msg::ReqType::kDepositChecking, 0, -1, 20).result == "SUCCESS");
    const auto a = f.agreed();
    CHECK(a.checking[0] == c0 + 20);
    CHECK(a.savings[0] == s0);
    CHECK(a.checking[1] == c0);
  }

  SUBCASE("TransactSavings goes both ways and refuses to overdraw") {
    CHECK(f.apply(msg::ReqType::kTransactSavings, 0, -1, 20).result == "SUCCESS");
    CHECK(f.agreed().savings[0] == s0 + 20);
    CHECK(f.apply(msg::ReqType::kTransactSavings, 0, -1, -30).result == "SUCCESS");
    CHECK(f.agreed().savings[0] == s0 - 10);
    // More than the account holds is refused, and the balance does not move.
    const auto refused = f.apply(msg::ReqType::kTransactSavings, 0, -1, -1000);
    CHECK(refused.result == "FAILED (insufficient savings)");
    const auto a = f.agreed();
    CHECK(a.savings[0] == s0 - 10);
    CHECK(a.checking[0] == c0);
  }

  SUBCASE("Amalgamate empties the sender into the receiver's checking") {
    CHECK(f.apply(msg::ReqType::kAmalgamate, 0, 1, 0).result == "SUCCESS");
    const auto a = f.agreed();
    CHECK(a.checking[0] == 0);
    CHECK(a.savings[0] == 0);
    CHECK(a.checking[1] == c0 + c0 + s0);
    CHECK(a.savings[1] == s0);
    // It conserves money exactly.
    CHECK(a.checking[0] + a.savings[0] + a.checking[1] + a.savings[1] == 2 * (c0 + s0));
  }

  SUBCASE("SendPayment moves checking only if it is there") {
    CHECK(f.apply(msg::ReqType::kSendPayment, 0, 1, 40).result == "SUCCESS");
    auto a = f.agreed();
    CHECK(a.checking[0] == c0 - 40);
    CHECK(a.checking[1] == c0 + 40);
    CHECK(a.savings[0] == s0);
    // Savings do not back a payment: 60 left in checking, 50 in savings.
    const auto refused = f.apply(msg::ReqType::kSendPayment, 0, 1, 100);
    CHECK(refused.result == "FAILED (insufficient checking)");
    a = f.agreed();
    CHECK(a.checking[0] == c0 - 40);
    CHECK(a.checking[1] == c0 + 40);
  }

  SUBCASE("WriteCheck costs a penalty when it overdraws") {
    // Within the customer's total holdings: no penalty.
    CHECK(f.apply(msg::ReqType::kWriteCheck, 0, -1, 30).result == "SUCCESS");
    CHECK(f.agreed().checking[0] == c0 - 30);
    // Beyond them: the cheque bounces and costs one unit more.
    const auto bounced = f.apply(msg::ReqType::kWriteCheck, 0, -1, 200);
    CHECK(bounced.result == "SUCCESS (overdrawn, penalty applied)");
    CHECK(f.agreed().checking[0] == c0 - 30 - 201);
  }
}

// The whole claim of this item: the SmallBank operations are ordinary requests,
// so they are ordered and executed like everything else and every replica ends
// with the identical accounts.
TEST_CASE("the benchmark runs through consensus") {
  Fixture f;
  const auto cfg = small_config(120, 40);
  auto res = f.d.run_bench(cfg);
  REQUIRE(res.has_value());

  CHECK(res->issued == cfg.ops);
  CHECK_MESSAGE(res->no_reply == 0, res->no_reply, " operations went unanswered on a healthy cluster");
  CHECK(res->throughput > 0);
  CHECK(res->mean.count() > 0);
  const double hf = res->measured_hot_fraction();
  CHECK_MESSAGE((hf > 0.80 && hf < 0.97), "hot-set share ", hf, ", want about the configured 0.9");
  CHECK(res->by_type.size() == 6);

  // Every replica has to end with the identical accounts: that is the point of
  // running the workload through consensus rather than against one node.
  std::pair<int, int> ref{0, 0};
  for (std::size_t i = 0; i < msg::node_ids().size(); ++i) {
    const auto& id = msg::node_ids()[i];
    CAPTURE(id);
    auto totals = f.d.bench_totals(id);
    REQUIRE(totals.has_value());
    if (i == 0) {
      ref = *totals;
      continue;
    }
    CHECK(*totals == ref);
  }
  CHECK_MESSAGE(ref.first + ref.second > 0, "the accounts are empty, so nothing was executed");

  // Per-account agreement, not just the totals: two replicas could sum to the
  // same figure from different states.
  msg::ControlReq q;
  q.op = msg::kOpPrintBench;
  auto first = f.cluster.control("n1", q);
  REQUIRE(first.has_value());
  REQUIRE(static_cast<int>(first->bench_checking.size()) == cfg.accounts);
  for (const auto& id : msg::node_ids()) {
    if (id == "n1") continue;
    CAPTURE(id);
    auto r = f.cluster.control(id, q);
    REQUIRE(r.has_value());
    CHECK(r->bench_checking == first->bench_checking);
    CHECK(r->bench_savings == first->bench_savings);
  }
}

// The benchmark restricted to the two transaction types that only move money:
// the total must be exactly what the accounts were funded with. The full mix
// deliberately creates and destroys money, so this is the subset the invariant
// applies to.
TEST_CASE("the conserving mix conserves money") {
  Fixture f;
  auto cfg = small_config(120, 30);
  cfg.checking = 500;
  cfg.savings = 500;
  cfg.mix = bench::Mix{};
  cfg.mix.amalgamate = 50;
  cfg.mix.send_payment = 50;
  auto res = f.d.run_bench(cfg);
  REQUIRE(res.has_value());
  CHECK(res->no_reply == 0);

  const int want = cfg.accounts * (cfg.checking + cfg.savings);
  for (const auto& id : msg::node_ids()) {
    CAPTURE(id);
    auto totals = f.d.bench_totals(id);
    REQUIRE(totals.has_value());
    CHECK_MESSAGE(totals->first + totals->second == want, id, " holds ", totals->first + totals->second,
                  " after a workload of Amalgamate and SendPayment only, want ", want);
  }
}

// The report the prompt command and the subcommand both print.
TEST_CASE("PrintBench reports the measurement") {
  Fixture f;
  auto res = f.d.run_bench(small_config(40, 20));
  REQUIRE(res.has_value());
  f.out.clear();
  f.d.print_bench(*res);
  for (const char* want : {"-- SmallBank benchmark --", "throughput:", "latency:", "mean", "median", "p99",
                           "failure rate", "hot-set share", "Amalgamate", "Balance", "DepositChecking",
                           "SendPayment", "TransactSavings", "WriteCheck", "checking", "savings"}) {
    CAPTURE(want);
    CHECK(f.out.find(want) != std::string::npos);
  }
}

// The one operational property the prompt command needs: the benchmark flushes
// the cluster like any set, so a CSV set run afterwards is unaffected by it.
TEST_CASE("the benchmark leaves the cluster usable") {
  Fixture f;
  REQUIRE(f.d.run_bench(small_config(40, 20)).has_value());

  auto sets = testcase::load(tests_dir() + "testcases.csv");
  REQUIRE(sets.has_value());
  testcase::Set set;
  for (const auto& s : *sets)
    if (s.number == 1) set = s;
  REQUIRE(set.number == 1);
  auto res = f.d.run_set(set);
  REQUIRE(res.has_value());

  const std::vector<int> want{9, 9, 9, 9, 14, 10, 10, 10, 10, 10};
  for (const auto& id : msg::node_ids()) {
    CAPTURE(id);
    CHECK(res->balances.at(id) == want);
    // And the benchmark's accounts are gone: the flush cleared them.
    auto totals = f.d.bench_totals(id);
    REQUIRE(totals.has_value());
    CHECK_MESSAGE(totals->first == 0, id, " still holds benchmark accounts after a CSV set");
    CHECK(totals->second == 0);
  }
}

}  // TEST_SUITE
