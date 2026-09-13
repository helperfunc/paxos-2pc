// The driver side of the SmallBank benchmark: bring the cluster up with seven
// honest replicas and a funded account population, run the workload through the
// ordinary client hub, and report what came back.
#include <algorithm>
#include <format>
#include <thread>

#include "bench/bench.hpp"
#include "driver/driver.hpp"

namespace driver {
namespace {

// bench_set is the "test set" a benchmark run happens in. It exists so that the
// benchmark goes through exactly the same flush as a CSV set -- same epoch,
// same per-set reset, same liveness configuration -- rather than through a
// second path that could drift away from it.
testcase::Set bench_set() {
  testcase::Set s;
  s.number = 0;
  s.live = msg::node_ids();
  s.attack_raw = "[]";
  return s;
}

std::string ms(bench::Nanos d) {
  return std::format("{:.1f}ms", std::chrono::duration<double, std::milli>(d).count());
}

// HubSubmitter drives the workload through the real client hub. The hub already
// runs each client closed-loop and different clients in parallel, which is
// exactly the concurrency the benchmark offers, so one segment with the
// operations dealt round-robin across the client identities is the whole of it.
class HubSubmitter final : public bench::Submitter {
 public:
  HubSubmitter(client::Hub* hub, Millis deadline) : hub_(hub), deadline_(deadline) {}

  std::vector<client::Outcome> submit(const std::vector<bench::Op>& ops,
                                      const std::vector<std::string>& clients) override {
    std::vector<client::Row> rows;
    rows.reserve(ops.size());
    for (std::size_t i = 0; i < ops.size(); ++i) {
      client::Row row;
      row.index = static_cast<int>(i);
      row.type = ops[i].type;
      row.sender = ops[i].sender;
      row.receiver = ops[i].receiver;
      row.amount = ops[i].amount;
      row.client = clients[i % clients.size()];
      rows.push_back(std::move(row));
    }
    // No stagger: the benchmark is about offered concurrency, not about
    // reproducing a file's arrival order.
    return hub_->run_segment(std::move(rows), Millis(0), deadline_);
  }

 private:
  client::Hub* hub_;
  Millis deadline_;
};

}  // namespace

// run_bench funds the accounts, runs the workload and returns the measurement.
std::expected<bench::Result, std::string> Driver::run_bench(bench::Config cfg) {
  cfg.normalise();
  // The accounts are seeded by the flush rather than by a warm-up workload.
  // Every replica is handed the identical instruction, so they all start from
  // the identical datastore -- which is what an initial snapshot is, and it
  // keeps the funding out of the measurement.
  const int prev_accounts = cfg_.bench_accounts;
  const int prev_checking = cfg_.bench_checking;
  const int prev_savings = cfg_.bench_savings;
  cfg_.bench_accounts = cfg.accounts;
  cfg_.bench_checking = cfg.checking;
  cfg_.bench_savings = cfg.savings;
  auto restore = [&] {
    cfg_.bench_accounts = prev_accounts;
    cfg_.bench_checking = prev_checking;
    cfg_.bench_savings = prev_savings;
  };

  auto ok = flush(bench_set());
  if (!ok) {
    restore();
    return std::unexpected(std::format("setting the cluster up for the benchmark: {}", ok.error()));
  }
  HubSubmitter sub(hub_, cfg_.set_deadline);
  auto res = bench::run(cfg, sub);
  restore();
  // Let the last certificates settle before anything reads the datastore.
  await_quiescence();
  return res;
}

// bench_totals sums the checking and savings balances of every benchmark
// account at one replica. It is what the agreement check is drawn from.
std::expected<std::pair<int, int>, std::string> Driver::bench_totals(const std::string& id) {
  msg::ControlReq q;
  q.op = msg::kOpPrintBench;
  auto r = cluster_->control(id, q);
  if (!r) return std::unexpected(r.error());
  int checking = 0;
  int savings = 0;
  for (int v : r->bench_checking) checking += v;
  for (int v : r->bench_savings) savings += v;
  return std::pair<int, int>{checking, savings};
}

// print_bench renders a benchmark result.
void Driver::print_bench(const bench::Result& res) {
  const auto& c = res.cfg;
  printf_("\n-- SmallBank benchmark --\n");
  printf_("{} accounts ({} hot, {:.0f}% of accesses), funded with {} checking and {} savings\n", c.accounts, c.hot,
          c.hot_fraction * 100, c.checking, c.savings);
  printf_("{} operations from {} concurrent closed-loop clients, seed {}\n", c.ops, c.clients, c.seed);
  printf_("mix: Amalgamate {}, Balance {}, DepositChecking {}, SendPayment {}, TransactSavings {}, WriteCheck {}\n",
          c.mix.amalgamate, c.mix.balance, c.mix.deposit_checking, c.mix.send_payment, c.mix.transact_savings,
          c.mix.write_check);
  printf_("\n");
  printf_("elapsed:      {}\n", ms(res.elapsed));
  printf_("throughput:   {:.1f} operations/s\n", res.throughput);
  printf_("latency:      mean {}, median {}, p99 {}\n", ms(res.mean), ms(res.median), ms(res.p99));
  printf_("outcomes:     {} issued, {} succeeded, {} failed, {} unanswered, {} skipped (failure rate {:.1f}%)\n",
          res.issued, res.succeeded, res.failed, res.no_reply, res.skipped, res.failure_rate() * 100);
  printf_("hot-set share: {:.1f}% of operations addressed the hot set (configured {:.0f}%)\n",
          res.measured_hot_fraction() * 100, c.hot_fraction * 100);

  printf_("\n{:<18} {:>7} {:>7} {:>7} {:>7} {:>7} {:>10} {:>10}\n", "transaction", "issued", "ok", "failed", "noreply",
          "skipped", "mean", "p99");
  for (const auto& st : res.by_type)
    printf_("{:<18} {:>7} {:>7} {:>7} {:>7} {:>7} {:>10} {:>10}\n", st.name, st.issued, st.succeeded, st.failed,
            st.no_reply, st.skipped, ms(st.mean), ms(st.p99));

  // Money is only conserved over the transactions that move it; the deposits
  // and the cheque penalty change the total on purpose, so the report states
  // the totals rather than claiming an invariant that does not hold.
  printf_("\n{:<6} {:>12} {:>12} {:>12}\n", "node", "checking", "savings", "total");
  for (const auto& id : msg::node_ids()) {
    auto totals = bench_totals(id);
    if (!totals) {
      printf_("{:<6} <unreachable: {}>\n", id, totals.error());
      continue;
    }
    const auto [ch, sa] = *totals;
    printf_("{:<6} {:>12} {:>12} {:>12}\n", id, ch, sa, ch + sa);
  }
  printf_(
      "(DepositChecking and TransactSavings add money and WriteCheck removes it, so the total is not an invariant "
      "of a SmallBank run; the seven rows must agree with each other, which is the property that matters.)\n");
}

}  // namespace driver
