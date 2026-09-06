#include "driver/bench.hpp"

#include <algorithm>
#include <charconv>
#include <cstdlib>
#include <format>
#include <numeric>

namespace pb::driver {

void BenchOptions::defaults() {
    if (accounts <= 0) accounts = 100;
    if (hot <= 0) hot = 10;
    if (hot > accounts) hot = accounts;
    if (skew <= 0) skew = 0.9;
    if (ops <= 0) ops = 500;
    if (concurrency <= 0) concurrency = 10;
    if (initial <= 0) initial = 1000;
    if (seed == 0) seed = 1;
}

double BenchResult::abort_rate() const {
    if (ops == 0) return 0;
    return static_cast<double>(aborted + no_reply) / static_cast<double>(ops);
}

std::string acct_name(int i) { return std::format("sb{}", i); }

BenchGen::BenchGen(const BenchOptions& o) : opts_(o), rng_(o.seed) {}

// intn draws a uniform integer in [0, n).
int BenchGen::intn(int n) {
    if (n <= 1) return 0;
    std::uniform_int_distribution<int> d(0, n - 1);
    return d(rng_);
}

// account draws one account, honouring the skew.
std::string BenchGen::account(bool* hot) {
    std::uniform_real_distribution<double> unit(0.0, 1.0);
    if (opts_.hot >= opts_.accounts || unit(rng_) < opts_.skew) {
        if (hot != nullptr) *hot = true;
        return acct_name(intn(opts_.hot));
    }
    const int cold = opts_.accounts - opts_.hot;
    return acct_name(opts_.hot + intn(cold));
}

// other draws a second, different account.
std::string BenchGen::other(const std::string& not_this) {
    for (int i = 0; i < 8; ++i) {
        if (auto a = account(nullptr); a != not_this) return a;
    }
    return acct_name((intn(opts_.accounts) + 1) % opts_.accounts);
}

msg::Txn BenchGen::next() {
    ++n_;
    bool is_hot = false;
    const std::string a = account(&is_hot);
    if (is_hot) ++hot_;
    const int amt = 1 + intn(50);
    const int p = intn(100);
    if (p < 15) return msg::Txn{a, other(a), 0, msg::kOpAmalgamate};
    if (p < 30) return msg::Txn{a, {}, 0, msg::kOpBalance};
    if (p < 45) return msg::Txn{a, {}, amt, msg::kOpDepositChecking};
    if (p < 60) return msg::Txn{a, {}, amt - 25, msg::kOpTransactSavings};
    if (p < 75) return msg::Txn{a, {}, amt, msg::kOpWriteCheck};
    return msg::Txn{a, other(a), amt, msg::kOpSendPayment};
}

double BenchGen::hot_fraction() const {
    if (n_ == 0) return 0;
    return static_cast<double>(hot_) / static_cast<double>(n_);
}

namespace {

std::expected<int, std::string> to_int(const std::string& v) {
    int out = 0;
    const auto* first = v.data();
    const auto* last = first + v.size();
    const auto res = std::from_chars(first, last, out);
    if (res.ec != std::errc{} || res.ptr != last) {
        return std::unexpected(std::format("{:?} is not a number", v));
    }
    return out;
}

std::string trim(const std::string& s) {
    const auto first = s.find_first_not_of(" \t");
    if (first == std::string::npos) return {};
    const auto last = s.find_last_not_of(" \t");
    return s.substr(first, last - first + 1);
}

std::string lower(std::string s) {
    std::ranges::transform(s, s.begin(),
                           [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return s;
}

}  // namespace

std::expected<BenchOptions, std::string> parse_bench_args(const std::vector<std::string>& args) {
    BenchOptions o;
    for (const auto& a : args) {
        const auto eq = a.find('=');
        if (eq == std::string::npos) {
            return std::unexpected(std::format("expected key=value, got {:?}", a));
        }
        const std::string key = lower(trim(a.substr(0, eq)));
        const std::string val = trim(a.substr(eq + 1));

        const auto num = [&](int& dst) -> std::expected<void, std::string> {
            auto v = to_int(val);
            if (!v) return std::unexpected(std::format("{}: {}", key, v.error()));
            dst = *v;
            return {};
        };
        std::expected<void, std::string> r;
        if (key == "ops") {
            r = num(o.ops);
        } else if (key == "accounts") {
            r = num(o.accounts);
        } else if (key == "hot") {
            r = num(o.hot);
        } else if (key == "initial") {
            r = num(o.initial);
        } else if (key == "concurrency" || key == "conc") {
            r = num(o.concurrency);
        } else if (key == "seed") {
            int v = 0;
            r = num(v);
            o.seed = static_cast<std::uint64_t>(v);
        } else if (key == "skew") {
            // std::from_chars for double is not available on every libstdc++
            // configuration this project builds with, so strtod it is.
            char* end = nullptr;
            const double v = std::strtod(val.c_str(), &end);
            if (end == val.c_str() || *end != '\0') {
                r = std::unexpected(std::format("skew: {:?} is not a number", val));
            } else {
                o.skew = v;
            }
        } else {
            return std::unexpected(std::format("unknown key {:?}", key));
        }
        if (!r) return std::unexpected(r.error());
    }
    return o;
}

}  // namespace pb::driver
