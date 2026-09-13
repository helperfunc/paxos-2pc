#include "driver/driver.hpp"

#include <algorithm>
#include <format>
#include <set>
#include <thread>

namespace driver {
namespace {
using Result = std::expected<void, std::string>;
using Values = std::map<int, std::int64_t>;

Result command(client::Client& cl, const std::vector<std::string>& nodes, const msg::Message& request)
{
    const auto replies = cl.admin_all(nodes, [&request](const std::string&) { return request; });
    for (const auto& node : nodes) {
        const auto it = replies.find(node);
        if (it == replies.end() || !it->second.ok) {
            return std::unexpected(std::format("driver: relocation command was not acknowledged by {}", node));
        }
    }
    return {};
}

std::expected<Values, std::string> export_items(client::Client& cl, const std::string& node,
                                              const std::vector<int>& items)
{
    msg::Message request;
    request.kind = msg::Kind::AdminExport;
    request.items = items;
    auto reply = cl.admin(node, std::move(request));
    if (!reply || !reply->ok || reply->items.size() != reply->values.size()) {
        return std::unexpected(std::format("driver: missing or malformed export from {}", node));
    }
    const std::set<int> wanted(items.begin(), items.end());
    Values values;
    for (std::size_t i = 0; i < reply->items.size(); ++i) {
        const int item = reply->items[i];
        if (!wanted.contains(item) || values.contains(item)) {
            return std::unexpected(std::format("driver: unexpected or duplicate export from {}", node));
        }
        values[item] = reply->values[i];
    }
    return values;
}

std::expected<std::map<std::string, int>, std::string> ready(client::Client& cl, const msg::Config& cfg)
{
    const auto nodes = cl.all_nodes();
    const auto deadline = client::Clock::now() + std::chrono::seconds(3);
    for (;;) {
        const auto replies = cl.admin_all(nodes, [](const std::string&) {
            msg::Message m;
            m.kind = msg::Kind::AdminStatus;
            return m;
        });
        std::map<std::string, int> seqs;
        std::map<int, int> clusters;
        std::string error;
        for (const auto& node : nodes) {
            const auto it = replies.find(node);
            if (it == replies.end() || it->second.status == "failed" || it->second.status == "storage_error") {
                return std::unexpected(std::format("driver: relocation requires every replica active ({} is unavailable or failed)", node));
            }
            const auto& r = it->second;
            if (r.status != "ready" || r.seq != r.commit_upto || !r.items.empty()) {
                error = std::format("driver: relocation requires every replica caught up and idle ({} is busy)", node);
                break;
            }
            const int cluster = msg::cluster_of_node(msg::node_index(node), cfg.per_cluster);
            if (clusters.contains(cluster) && clusters.at(cluster) != r.seq) {
                error = std::format("driver: replicas of c{} have not caught up", cluster);
                break;
            }
            clusters[cluster] = r.seq;
            seqs[node] = r.seq;
        }
        if (error.empty()) { return seqs; }
        if (client::Clock::now() >= deadline) { return std::unexpected(error); }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
}
} // namespace

// Offline relocation retains source records until every destination verifies
// its copy and every replica acknowledges the new mapping.
Result Driver::move(const std::vector<reshard::Move>& moves)
{
    if (moves.empty()) { return {}; }
    const auto cfg = cl_->config();
    std::map<int, std::vector<int>> by_src, by_dst;
    std::map<int, int> old, next;
    for (const auto& m : moves) {
        if (m.item < 1 || m.item > cfg.items || m.from < 1 || m.from > cfg.clusters ||
            m.to < 1 || m.to > cfg.clusters || m.from == m.to || cfg.cluster_of(m.item) != m.from ||
            next.contains(m.item)) {
            return std::unexpected("driver: invalid or duplicate relocation");
        }
        by_src[m.from].push_back(m.item);
        by_dst[m.to].push_back(m.item);
        old[m.item] = m.from;
        next[m.item] = m.to;
    }
    for (auto* groups : {&by_src, &by_dst}) {
        for (auto& [cluster, items] : *groups) {
            (void)cluster;
            std::sort(items.begin(), items.end());
        }
    }
    const auto initial = ready(*cl_, cfg);
    if (!initial) { return std::unexpected(initial.error()); }
    Values values;
    for (const auto& [src, items] : by_src) {
        for (const auto& node : msg::nodes_of(src, cfg.per_cluster)) {
            const auto got = export_items(*cl_, node, items);
            if (!got) { return std::unexpected(got.error()); }
            if (got->size() != items.size()) {
                return std::unexpected(std::format("driver: {} did not export every source item", node));
            }
            for (const int item : items) {
                if (!got->contains(item)) { return std::unexpected("driver: incomplete source export"); }
                const auto value = got->at(item);
                if (values.contains(item) && values.at(item) != value) {
                    return std::unexpected(std::format("driver: source replicas disagree on item {}", item));
                }
                values[item] = value;
            }
        }
    }
    for (const auto& [to, items] : by_dst) {
        for (const auto& node : msg::nodes_of(to, cfg.per_cluster)) {
            const auto got = export_items(*cl_, node, items);
            if (!got) { return std::unexpected(got.error()); }
            if (!got->empty()) { return std::unexpected(std::format("driver: destination {} already holds a moved item", node)); }
        }
    }
    const auto cleanup = [&](const std::string& cause) -> Result {
        for (const auto& [to, items] : by_dst) {
            msg::Message m;
            m.kind = msg::Kind::AdminDelete;
            m.items = items;
            if (const auto ok = command(*cl_, msg::nodes_of(to, cfg.per_cluster), m); !ok) {
                return std::unexpected(cause + "; staged-copy cleanup incomplete; source records retained: " + ok.error());
            }
        }
        return std::unexpected(cause);
    };
    for (const auto& [to, items] : by_dst) {
        msg::Message m;
        m.kind = msg::Kind::AdminImport;
        m.items = items;
        for (const int item : items) { m.values.push_back(values.at(item)); }
        const auto target_nodes = msg::nodes_of(to, cfg.per_cluster);
        if (const auto ok = command(*cl_, target_nodes, m); !ok) { return cleanup(ok.error()); }
        for (const auto& node : target_nodes) {
            const auto got = export_items(*cl_, node, items);
            if (!got) { return cleanup(got.error()); }
            if (got->size() != items.size()) { return cleanup("driver: incomplete import on " + node); }
            for (const int item : items) {
                if (!got->contains(item) || got->at(item) != values.at(item)) {
                    return cleanup(std::format("driver: import verification failed for item {} on {}", item, node));
                }
            }
        }
    }
    const auto final = ready(*cl_, cfg);
    if (!final) { return cleanup(final.error()); }
    if (*initial != *final) { return cleanup("driver: work executed during relocation"); }
    msg::Message mapping;
    mapping.kind = msg::Kind::AdminSetMapping;
    mapping.config.overrides = next;
    if (const auto ok = command(*cl_, nodes(), mapping); !ok) {
        mapping.config.overrides = old;
        if (const auto rollback = command(*cl_, nodes(), mapping); !rollback) {
            return std::unexpected(ok.error() + "; mapping rollback incomplete; both source and destination records retained: " + rollback.error());
        }
        return cleanup(ok.error() + "; original mapping restored");
    }
    cl_->add_overrides(next);
    cfg_ = cl_->config();
    for (const auto& [src, items] : by_src) {
        msg::Message m;
        m.kind = msg::Kind::AdminDelete;
        m.items = items;
        if (const auto ok = command(*cl_, msg::nodes_of(src, cfg.per_cluster), m); !ok) {
            return std::unexpected(ok.error() + "; new mapping active and verified destination records retained; source cleanup incomplete");
        }
    }
    return {};
}
} // namespace driver
