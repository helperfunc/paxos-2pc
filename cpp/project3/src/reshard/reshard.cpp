#include "reshard/reshard.hpp"

#include <algorithm>
#include <set>

namespace reshard {
namespace {

std::vector<int> dedup(const std::vector<int>& in)
{
    std::vector<int> s;
    for (int v : in) {
        if (v > 0) {
            s.push_back(v);
        }
    }
    std::sort(s.begin(), s.end());
    s.erase(std::unique(s.begin(), s.end()), s.end());
    return s;
}

// State holds the incremental bookkeeping the refinement passes need.
class State {
public:
    explicit State(const Hypergraph& h);

    int cut() const;
    int gain(int v, int to) const;
    void move(int v, int to);

    std::map<int, int> part;
    std::vector<int> sizes; // 1-based per cluster
    int cap = 0;

private:
    static bool spans(const std::map<int, int>& m);

    mutable std::vector<std::map<int, int>> counts_; // per edge: cluster -> vertices there
    std::map<int, std::vector<int>> incident_;
    std::vector<int> weights_;
};

bool State::spans(const std::map<int, int>& m)
{
    int parts = 0;
    for (const auto& [cl, c] : m) {
        (void)cl;
        if (c > 0) {
            ++parts;
            if (parts > 1) {
                return true;
            }
        }
    }
    return false;
}

State::State(const Hypergraph& h)
{
    int k = h.k;
    if (k < 1) {
        k = 1;
    }
    sizes.assign(static_cast<std::size_t>(k) + 1, 0);
    for (const auto& [v, p] : h.part) {
        part[v] = (p < 1 || p > k) ? 1 : p;
    }
    int total = 0;
    if (static_cast<int>(h.sizes.size()) >= k) {
        for (int i = 0; i < k; ++i) {
            sizes[static_cast<std::size_t>(i) + 1] = h.sizes[static_cast<std::size_t>(i)];
            total += h.sizes[static_cast<std::size_t>(i)];
        }
    } else {
        for (const auto& [v, p] : part) {
            (void)v;
            sizes[static_cast<std::size_t>(p)]++;
        }
        total = static_cast<int>(part.size());
    }
    counts_.resize(h.edges.size());
    weights_.assign(h.edges.size(), 1);
    for (std::size_t i = 0; i < h.edges.size(); ++i) {
        std::map<int, int> m;
        for (int v : h.edges[i]) {
            m[part[v]]++;
            incident_[v].push_back(static_cast<int>(i));
        }
        counts_[i] = std::move(m);
        if (i < h.weights.size()) {
            weights_[i] = h.weights[i];
        }
    }
    const int avg = (total + k - 1) / k;
    cap = static_cast<int>(static_cast<double>(avg) * (1 + (h.tol > 0 ? h.tol : 0.1)));
    if (cap < avg) {
        cap = avg;
    }
}

int State::cut() const
{
    int total = 0;
    for (std::size_t i = 0; i < counts_.size(); ++i) {
        if (spans(counts_[i])) {
            total += weights_[i];
        }
    }
    return total;
}

int State::gain(int v, int to) const
{
    const auto pit = part.find(v);
    if (pit == part.end() || pit->second == to) {
        return 0;
    }
    const int from = pit->second;
    int g = 0;
    const auto it = incident_.find(v);
    if (it == incident_.end()) {
        return 0;
    }
    for (int ei : it->second) {
        auto& m = counts_[static_cast<std::size_t>(ei)];
        const bool before = spans(m);
        m[from]--;
        m[to]++;
        const bool after = spans(m);
        m[from]++;
        m[to]--;
        if (before && !after) {
            g += weights_[static_cast<std::size_t>(ei)];
        } else if (!before && after) {
            g -= weights_[static_cast<std::size_t>(ei)];
        }
    }
    return g;
}

void State::move(int v, int to)
{
    const int from = part[v];
    if (auto it = incident_.find(v); it != incident_.end()) {
        for (int ei : it->second) {
            auto& m = counts_[static_cast<std::size_t>(ei)];
            m[from]--;
            if (m[from] == 0) {
                m.erase(from);
            }
            m[to]++;
        }
    }
    part[v] = to;
    sizes[static_cast<std::size_t>(from)]--;
    sizes[static_cast<std::size_t>(to)]++;
}

} // namespace

Hypergraph build(const std::vector<std::vector<int>>& txns, const std::map<int, int>& part, int k)
{
    Hypergraph h;
    h.k = k;
    h.tol = 0.1;
    h.passes = 8;
    for (const auto& t : txns) {
        auto uniq = dedup(t);
        if (uniq.size() < 2) {
            continue;
        }
        for (int v : uniq) {
            if (!h.part.contains(v)) {
                auto it = part.find(v);
                h.part[v] = it == part.end() ? 0 : it->second;
            }
        }
        h.edges.push_back(std::move(uniq));
    }
    return h;
}

std::map<int, int> partition(const Hypergraph& h)
{
    State s(h);
    std::vector<int> verts;
    verts.reserve(s.part.size());
    for (const auto& [v, p] : s.part) {
        (void)p;
        verts.push_back(v); // std::map already orders the vertices by id
    }
    const int passes = h.passes > 0 ? h.passes : 8;
    for (int pass = 0; pass < passes; ++pass) {
        int moved = 0;
        for (int v : verts) {
            int best_gain = 0;
            int best_to = 0;
            for (int to = 1; to <= h.k; ++to) {
                if (to == s.part[v] || s.sizes[static_cast<std::size_t>(to)] >= s.cap) {
                    continue;
                }
                if (const int g = s.gain(v, to); g > best_gain) {
                    best_gain = g;
                    best_to = to;
                }
            }
            if (best_to != 0) {
                s.move(v, best_to);
                moved++;
            }
        }
        if (moved == 0) {
            break;
        }
    }
    return s.part;
}

int cut(const Hypergraph& h, const std::map<int, int>& part)
{
    Hypergraph c = h;
    c.part = part;
    return State(c).cut();
}

std::vector<Move> diff(const std::map<int, int>& old_part, const std::map<int, int>& new_part)
{
    std::vector<Move> out;
    for (const auto& [v, p] : new_part) {
        auto it = old_part.find(v);
        if (it != old_part.end() && it->second != p) {
            out.push_back(Move{v, it->second, p});
        }
    }
    std::sort(out.begin(), out.end(), [](const Move& a, const Move& b) { return a.item < b.item; });
    return out;
}

} // namespace reshard
