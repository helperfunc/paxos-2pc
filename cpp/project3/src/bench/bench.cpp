#include "bench/bench.hpp"

#include <cmath>

namespace bench {
namespace {

double zeta(int n, double theta)
{
    double s = 0;
    for (int i = 1; i <= n; ++i) {
        s += 1.0 / std::pow(static_cast<double>(i), theta);
    }
    return s;
}

// intn draws a uniform integer in [0, n), matching math/rand's Intn.
int intn(std::mt19937_64& rnd, int n)
{
    if (n <= 1) {
        return 0;
    }
    std::uniform_int_distribution<int> dist(0, n - 1);
    return dist(rnd);
}

double float64(std::mt19937_64& rnd)
{
    std::uniform_real_distribution<double> dist(0.0, 1.0);
    return dist(rnd);
}

} // namespace

Zipf::Zipf(int n, double theta, std::mt19937_64* rnd) : n_(n), theta_(theta), rnd_(rnd)
{
    if (n_ < 1) {
        n_ = 1;
    }
    if (theta_ < 0 || std::isnan(theta_)) {
        theta_ = 0;
    }
    if (theta_ > 0.999) {
        theta_ = 0.999;
    }
    zetan_ = zeta(n_, theta_);
    alpha_ = 1.0 / (1.0 - theta_);
    const double z2 = zeta(2, theta_);
    eta_ = (1 - std::pow(2.0 / static_cast<double>(n_), 1 - theta_)) / (1 - z2 / zetan_);
}

int Zipf::next()
{
    if (n_ == 1) {
        return 0;
    }
    if (theta_ == 0) {
        return intn(*rnd_, n_);
    }
    const double u = float64(*rnd_);
    const double uz = u * zetan_;
    if (uz < 1) {
        return 0;
    }
    if (uz < 1 + std::pow(0.5, theta_)) {
        return 1;
    }
    int v = static_cast<int>(static_cast<double>(n_) * std::pow(eta_ * u - eta_ + 1, alpha_));
    if (v < 0) {
        v = 0;
    }
    if (v >= n_) {
        v = n_ - 1;
    }
    return v;
}

Generator::Generator(Params p) : p_(p)
{
    if (p_.items == 0) {
        p_.items = 9000;
    }
    if (p_.clusters == 0) {
        p_.clusters = 3;
    }
    if (p_.amount == 0) {
        p_.amount = 1;
    }
    if (p_.seed == 0) {
        p_.seed = 1;
    }
    rnd_.seed(static_cast<std::uint64_t>(p_.seed));
    if (p_.items < 1 || p_.clusters < 1 || p_.n < 0 || p_.amount < 1) {
        error_ = "benchmark: items, clusters and amount must be positive; transaction count must be nonnegative";
        return;
    }
    if (p_.read_pct < 0 || p_.read_pct > 100 || p_.cross_pct < 0 || p_.cross_pct > 100 ||
        !std::isfinite(p_.skew) || p_.skew < 0 || p_.skew >= 1) {
        error_ = "benchmark: read and cross percentages must be in [0,100] and skew in [0,1)";
        return;
    }
    first_.resize(static_cast<std::size_t>(p_.clusters));
    sizes_.resize(static_cast<std::size_t>(p_.clusters));
    for (int id = 1; id <= p_.items; ++id) {
        const auto cl = static_cast<std::size_t>(msg::range_cluster_of(id, p_.items, p_.clusters) - 1);
        if (sizes_[cl] == 0) { first_[cl] = id; }
        ++sizes_[cl];
    }
    per_cluster_.reserve(static_cast<std::size_t>(p_.clusters));
    for (int i = 0; i < p_.clusters; ++i) {
        const int size = sizes_[static_cast<std::size_t>(i)];
        per_cluster_.emplace_back(size, p_.skew, &rnd_);
        if (size > 0) { shards_.push_back(i + 1); }
        if (size > 1) { intra_.push_back(i + 1); }
    }
    if (p_.read_pct < 100 && p_.cross_pct > 0 && shards_.size() < 2) {
        error_ = "benchmark: cross-shard transfers require two nonempty shards";
    }
    if (p_.read_pct < 100 && p_.cross_pct < 100 && intra_.empty()) {
        error_ = "benchmark: intra-shard transfers require a shard with two distinct items";
    }
}

int Generator::item(int cl)
{
    const auto index = static_cast<std::size_t>(cl - 1);
    return first_[index] + per_cluster_[index].next();
}

// Weight each eligible shard by its actual population. At zero skew this
// yields uniform record selection; Zipf still controls the within-shard mix.
int Generator::shard(const std::vector<int>& eligible, int exclude)
{
    int total = 0;
    for (const int cl : eligible) {
        if (cl != exclude) { total += sizes_[static_cast<std::size_t>(cl - 1)]; }
    }
    int draw = intn(rnd_, total);
    for (const int cl : eligible) {
        if (cl == exclude) { continue; }
        draw -= sizes_[static_cast<std::size_t>(cl - 1)];
        if (draw < 0) { return cl; }
    }
    return 0; // unreachable after workload validation
}

Op Generator::next()
{
    if (!error_.empty()) { return {}; }
    if (intn(rnd_, 100) < p_.read_pct) {
        Op o;
        o.sender = item(shard(shards_, 0));
        o.read_only = true;
        return o;
    }
    const bool cross = intn(rnd_, 100) < p_.cross_pct;
    const int cl = shard(cross ? shards_ : intra_, 0);
    const int s = item(cl);
    int rc = cl;
    if (cross) {
        rc = shard(shards_, cl);
    }
    int r = item(rc);
    for (int attempt = 0; r == s && attempt < 32; ++attempt) {
        r = item(rc);
    }
    if (r == s) {
        const auto index = static_cast<std::size_t>(cl - 1);
        r = first_[index] + (s - first_[index] + 1) % sizes_[index];
    }
    Op o;
    o.sender = s;
    o.receiver = r;
    o.amount = p_.amount;
    o.cross = cross;
    return o;
}

std::vector<Op> Generator::all()
{
    std::vector<Op> out;
    if (!error_.empty()) { return out; }
    out.reserve(static_cast<std::size_t>(p_.n > 0 ? p_.n : 0));
    for (int i = 0; i < p_.n; ++i) {
        out.push_back(next());
    }
    return out;
}

Mix describe(const std::vector<Op>& ops, const msg::Config& cfg)
{
    Mix m;
    for (const auto& o : ops) {
        if (o.read_only) {
            m.reads++;
        } else if (cfg.cluster_of(o.sender) == cfg.cluster_of(o.receiver)) {
            m.intra++;
        } else {
            m.cross++;
        }
    }
    return m;
}

} // namespace bench
