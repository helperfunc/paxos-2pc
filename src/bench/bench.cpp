#include "bench/bench.hpp"

#include <algorithm>
#include <format>
#include <map>

namespace bench {

Mix default_mix() {
  Mix m;
  m.amalgamate = 15;
  m.balance = 15;
  m.deposit_checking = 15;
  m.send_payment = 25;
  m.transact_savings = 15;
  m.write_check = 15;
  return m;
}

void Config::normalise() {
  if (accounts <= 0) accounts = 100;
  if (hot <= 0 || hot > accounts) hot = std::min(10, accounts);
  if (hot_fraction < 0 || hot_fraction > 1) hot_fraction = 0.9;
  if (ops <= 0) ops = 200;
  if (clients <= 0 || clients > msg::kNumClients) clients = msg::kNumClients;
  if (max_amount <= 0) max_amount = 50;
  if (checking <= 0) checking = 1000;
  if (savings <= 0) savings = 1000;
  if (mix.empty()) mix = default_mix();
  if (seed == 0) seed = 1;
}

double Result::failure_rate() const {
  if (issued == 0) return 0;
  return static_cast<double>(failed + no_reply) / static_cast<double>(issued);
}

double Result::measured_hot_fraction() const {
  if (issued == 0) return 0;
  return static_cast<double>(hot_hits) / static_cast<double>(issued);
}

std::string account_name(int i) { return std::format("acct{}", i); }

Generator::Generator(Config cfg) : cfg_(cfg), rnd_(cfg.seed) {
  cfg_.normalise();
  rnd_.seed(cfg_.seed);
  auto add = [this](msg::ReqType t, const char* name, int w) {
    if (w <= 0) return;
    weights_.push_back(Weighted{t, name, w});
    total_ += w;
  };
  add(msg::ReqType::kAmalgamate, "Amalgamate", cfg_.mix.amalgamate);
  add(msg::ReqType::kBalance, "Balance", cfg_.mix.balance);
  add(msg::ReqType::kDepositChecking, "DepositChecking", cfg_.mix.deposit_checking);
  add(msg::ReqType::kSendPayment, "SendPayment", cfg_.mix.send_payment);
  add(msg::ReqType::kTransactSavings, "TransactSavings", cfg_.mix.transact_savings);
  add(msg::ReqType::kWriteCheck, "WriteCheck", cfg_.mix.write_check);
}

namespace {

// below returns a uniform value in [0, n).
int below(std::mt19937_64& rnd, int n) {
  return static_cast<int>(std::uniform_int_distribution<std::uint64_t>(0, static_cast<std::uint64_t>(n) - 1)(rnd));
}

double unit(std::mt19937_64& rnd) { return std::uniform_real_distribution<double>(0.0, 1.0)(rnd); }

}  // namespace

std::pair<int, bool> Generator::account() {
  if (cfg_.hot > 0 && unit(rnd_) < cfg_.hot_fraction) return {below(rnd_, cfg_.hot), true};
  const int cold = cfg_.accounts - cfg_.hot;
  // Every account is hot, so the skew is trivially satisfied.
  if (cold <= 0) return {below(rnd_, cfg_.accounts), true};
  return {cfg_.hot + below(rnd_, cold), false};
}

Op Generator::next() {
  int pick = below(rnd_, total_);
  Weighted chosen = weights_.front();
  for (const auto& w : weights_) {
    if (pick < w.weight) {
      chosen = w;
      break;
    }
    pick -= w.weight;
  }
  const auto [a, hot] = account();
  Op op;
  op.type = chosen.type;
  op.name = chosen.name;
  op.sender = account_name(a);
  op.hot = hot;
  if (chosen.type == msg::ReqType::kAmalgamate || chosen.type == msg::ReqType::kSendPayment) {
    int b = a;
    for (int tries = 0; b == a && tries < 8 && cfg_.accounts > 1; ++tries) b = account().first;
    if (b == a && cfg_.accounts > 1) b = (a + 1) % cfg_.accounts;
    op.receiver = account_name(b);
  }
  switch (chosen.type) {
    case msg::ReqType::kBalance:
    case msg::ReqType::kAmalgamate:
      // No amount.
      break;
    case msg::ReqType::kTransactSavings:
      // SmallBank's savings transaction goes both ways, so the amount is
      // signed; a withdrawal that would overdraw the account is refused by the
      // state machine, which is where the benchmark's failures come from.
      op.amount = below(rnd_, 2 * cfg_.max_amount + 1) - cfg_.max_amount;
      break;
    default: op.amount = 1 + below(rnd_, cfg_.max_amount); break;
  }
  return op;
}

namespace {

// summarise returns the mean, median and 99th percentile of a latency sample.
struct Summary {
  Micros mean{0};
  Micros median{0};
  Micros p99{0};
};

Summary summarise(std::vector<Micros> xs) {
  Summary s;
  if (xs.empty()) return s;
  std::sort(xs.begin(), xs.end());
  Micros sum{0};
  for (const auto& x : xs) sum += x;
  s.mean = sum / static_cast<Micros::rep>(xs.size());
  s.median = xs[xs.size() / 2];
  std::size_t idx = xs.size() * 99 / 100;
  if (idx >= xs.size()) idx = xs.size() - 1;
  s.p99 = xs[idx];
  return s;
}

bool failed_result(const std::string& r) { return r.rfind("FAILED", 0) == 0; }

}  // namespace

Result run(Config cfg, Submitter& sub) {
  cfg.normalise();
  Generator gen(cfg);
  std::vector<Op> ops(static_cast<std::size_t>(cfg.ops));
  for (auto& op : ops) op = gen.next();

  const auto& all = msg::client_ids();
  const std::vector<std::string> clients(all.begin(), all.begin() + cfg.clients);

  Result res;
  res.cfg = cfg;
  res.issued = cfg.ops;

  const auto start = std::chrono::steady_clock::now();
  const auto outcomes = sub.submit(ops, clients);
  res.elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start);

  std::map<std::string, TypeStat> by_type;
  for (std::size_t i = 0; i < ops.size(); ++i) {
    const Op& op = ops[i];
    TypeStat& st = by_type[op.name];
    st.name = op.name;
    ++st.issued;
    if (op.hot) ++res.hot_hits;
    if (i >= outcomes.size() || !outcomes[i].ok) {
      ++st.no_reply;
      ++res.no_reply;
      continue;
    }
    const auto& o = outcomes[i];
    if (failed_result(o.result)) {
      ++st.failed;
      ++res.failed;
    } else {
      ++st.succeeded;
      ++res.succeeded;
    }
    st.latencies.push_back(o.latency);
  }

  std::vector<Micros> all_latencies;
  for (auto& [name, st] : by_type) {
    all_latencies.insert(all_latencies.end(), st.latencies.begin(), st.latencies.end());
    const auto s = summarise(st.latencies);
    st.mean = s.mean;
    st.p99 = s.p99;
    res.by_type.push_back(st);
  }
  const auto s = summarise(std::move(all_latencies));
  res.mean = s.mean;
  res.median = s.median;
  res.p99 = s.p99;
  if (res.elapsed.count() > 0) {
    res.throughput = static_cast<double>(res.succeeded + res.failed) /
                     (static_cast<double>(res.elapsed.count()) / 1000.0);
  }
  return res;
}

}  // namespace bench
