#include "driver/mem_cluster.hpp"

namespace pb::driver {

MemCluster::MemCluster(node::Config cfg, const std::vector<std::string>& ids) : order_(ids) {
    net_.register_inbox(msg::kClientID, inbox_);
    for (const auto& id : ids) {
        node::Config nc = cfg;
        nc.id = id;
        nc.peers = ids;
        auto n = std::make_unique<node::Node>(std::move(nc));
        n->set_transport(net_.view(id));
        net_.register_inbox(id, n->inbox());
        nodes_.emplace(id, std::move(n));
    }
    for (const auto& id : ids) nodes_[id]->start();
}

MemCluster::~MemCluster() { close(); }

node::Node* MemCluster::get(const std::string& id) {
    auto it = nodes_.find(id);
    return it == nodes_.end() ? nullptr : it->second.get();
}

bool MemCluster::set_live(const std::string& id, bool live) {
    auto* n = get(id);
    if (n == nullptr) return false;
    n->set_live(live);
    return true;
}

bool MemCluster::begin_set(const std::string& id, int set) {
    auto* n = get(id);
    if (n == nullptr) return false;
    n->begin_set(set);
    return true;
}

std::optional<msg::NodeStatus> MemCluster::status(const std::string& id) {
    auto* n = get(id);
    if (n == nullptr) return std::nullopt;
    return n->status();
}

std::optional<std::map<std::string, int>> MemCluster::db(const std::string& id) {
    auto* n = get(id);
    if (n == nullptr) return std::nullopt;
    return n->db();
}

std::optional<std::vector<msg::LogLine>> MemCluster::log_lines(const std::string& id) {
    auto* n = get(id);
    if (n == nullptr) return std::nullopt;
    return n->log_lines();
}

std::optional<std::string> MemCluster::seq_status(const std::string& id, int seq) {
    auto* n = get(id);
    if (n == nullptr) return std::nullopt;
    return n->seq_status(seq);
}

std::optional<std::vector<msg::ViewRecord>> MemCluster::views(const std::string& id) {
    auto* n = get(id);
    if (n == nullptr) return std::nullopt;
    return n->views();
}

std::optional<std::vector<msg::CheckpointRecord>> MemCluster::checkpoints(
    const std::string& id) {
    auto* n = get(id);
    if (n == nullptr) return std::nullopt;
    return n->checkpoints();
}

void MemCluster::send(const std::string& id, const msg::Envelope& e) { net_.send(id, e); }

void MemCluster::close() {
    if (closed_) return;
    closed_ = true;
    for (const auto& id : order_) {
        if (auto* n = get(id)) n->stop();
    }
    net_.close();
    nodes_.clear();
}

}  // namespace pb::driver
