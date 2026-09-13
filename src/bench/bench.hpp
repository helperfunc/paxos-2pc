// A YCSB-style workload generator for the banking application, with the three
// parameters the project requires:
//
//   - the share of read-only versus read-write transactions,
//   - the share of intra-shard versus cross-shard transfers,
//   - the data distribution: uniform, or zipfian with a skew parameter in
//     [0, 1) that concentrates accesses on a few hot records.
#pragma once

#include <cstdint>
#include <random>
#include <string>
#include <vector>

#include "msg/msg.hpp"

namespace bench {

struct Params {
    int n = 0;         // number of transactions to generate
    int read_pct = 0;  // percentage of read-only transactions, 0..100
    int cross_pct = 0; // percentage of transfers that cross shards, 0..100
    double skew = 0;   // 0 = uniform, ->1 = heavily skewed (YCSB theta)
    int items = 9000;
    int clusters = 3;
    std::int64_t amount = 1;
    std::int64_t seed = 1;
};

struct Op {
    int sender = 0;
    int receiver = 0;
    std::int64_t amount = 0;
    bool read_only = false;
    bool cross = false;
};

// Zipf is the YCSB zipfian generator: it draws integers in [0, n) so that the
// probability of item i is proportional to 1/(i+1)^theta.  theta == 0 degrades
// to a uniform distribution.
class Zipf {
public:
    Zipf(int n, double theta, std::mt19937_64* rnd);
    int next();

private:
    int n_ = 1;
    double theta_ = 0;
    double zetan_ = 0;
    double alpha_ = 0;
    double eta_ = 0;
    std::mt19937_64* rnd_ = nullptr;
};

class Generator {
public:
    explicit Generator(Params p);
    Op next();
    std::vector<Op> all();
    const std::string& error() const { return error_; }

private:
    int item(int cl);
    int shard(const std::vector<int>& eligible, int exclude);

    Params p_;
    std::mt19937_64 rnd_;
    // One zipfian stream per cluster so that skew is applied within a shard;
    // this keeps the intra/cross ratio exactly as configured while still
    // creating hot keys.
    std::vector<Zipf> per_cluster_;
    std::vector<int> first_;
    std::vector<int> sizes_;
    std::vector<int> shards_;
    std::vector<int> intra_;
    std::string error_;
};

struct Mix {
    int reads = 0;
    int intra = 0;
    int cross = 0;
};

Mix describe(const std::vector<Op>& ops, const msg::Config& cfg);

} // namespace bench
