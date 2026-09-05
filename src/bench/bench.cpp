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
    if (theta_ < 0) {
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
    if (p_.items <= 0) {
        p_.items = 9000;
    }
    if (p_.clusters <= 0) {
        p_.clusters = 3;
    }
    if (p_.amount <= 0) {
        p_.amount = 1;
    }
    if (p_.seed == 0) {
        p_.seed = 1;
    }
    rnd_.seed(static_cast<std::uint64_t>(p_.seed));
    size_ = p_.items / p_.clusters;
    if (size_ < 1) {
        size_ = 1;
    }
    per_cluster_.reserve(static_cast<std::size_t>(p_.clusters));
    for (int i = 0; i < p_.clusters; ++i) {
        per_cluster_.emplace_back(size_, p_.skew, &rnd_);
    }
}

int Generator::item(int cl)
{
    const int off = (cl - 1) * size_;
    return off + per_cluster_[static_cast<std::size_t>(cl - 1)].next() + 1;
}

Op Generator::next()
{
    const int cl = intn(rnd_, p_.clusters) + 1;
    const int s = item(cl);
    if (intn(rnd_, 100) < p_.read_pct) {
        Op o;
        o.sender = s;
        o.read_only = true;
        return o;
    }
    const bool cross = p_.clusters > 1 && intn(rnd_, 100) < p_.cross_pct;
    int rc = cl;
    if (cross) {
        while (rc == cl) {
            rc = intn(rnd_, p_.clusters) + 1;
        }
    }
    int r = item(rc);
    while (r == s) {
        r = item(rc);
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
