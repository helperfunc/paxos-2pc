// The spec's second bonus part: a SmallBank benchmark driven through the same
// consensus path as the CSV transactions.
#pragma once

#include <chrono>
#include <cstdint>
#include <expected>
#include <map>
#include <random>
#include <string>
#include <vector>

#include "msg/msg.hpp"

namespace pb::driver {

// BenchOptions configures one benchmark run.
struct BenchOptions {
    int accounts = 0;     // SmallBank accounts, named sb0..sbN-1
    int hot = 0;          // how many of them make up the hot set
    double skew = 0;      // fraction of account picks that land in the hot set
    int ops = 0;          // operations to measure
    int concurrency = 0;  // client threads submitting in parallel
    int initial = 0;      // checking and savings each account is funded with
    std::uint64_t seed = 0;

    // defaults fills in the standard workload for any field left at zero.
    void defaults();
};

// BenchResult is what one benchmark run measured.
struct BenchResult {
    BenchOptions opts;
    int ops = 0;        // operations submitted
    int committed = 0;  // replied success
    int aborted = 0;    // replied failed: the account did not cover the transaction
    int no_reply = 0;   // the client gave up
    std::chrono::microseconds elapsed{0};
    double throughput = 0;  // committed operations per second
    std::chrono::microseconds mean{0};
    std::chrono::microseconds median{0};
    std::chrono::microseconds p99{0};
    double hot_fraction = 0;         // measured share of operations addressing the hot set
    std::map<std::string, int> by_type;  // operations generated of each type
    int warmup_fail = 0;

    // abort_rate is the share of operations that did not commit.
    [[nodiscard]] double abort_rate() const;
};

// acct_name is the datastore name of benchmark account i.
std::string acct_name(int i);

// BenchGen generates the SmallBank operation mix. The account picks are skewed:
// a skew share of them address the hot set, which is what makes the workload
// contend.
class BenchGen {
public:
    explicit BenchGen(const BenchOptions& o);

    // next returns the next transaction of the workload. The mix is SmallBank's
    // usual one: SendPayment 25 %, the other five 15 % each.
    msg::Txn next();

    // hot_fraction is the share of the transactions generated so far whose
    // account came from the hot set.
    [[nodiscard]] double hot_fraction() const;

private:
    std::string account(bool* hot);
    std::string other(const std::string& not_this);
    int intn(int n);

    BenchOptions opts_;
    std::mt19937_64 rng_;
    int hot_ = 0;  // operations whose account was drawn from the hot set
    int n_ = 0;
};

// parse_bench_args turns the prompt's "bench ops=500 skew=0.8" arguments into
// BenchOptions. Anything left out keeps its default.
std::expected<BenchOptions, std::string> parse_bench_args(const std::vector<std::string>& args);

}  // namespace pb::driver
