#pragma once

#include <map>
#include <memory>
#include <string>
#include <vector>

#include "driver/cluster.hpp"
#include "node/node.hpp"
#include "transport/mem.hpp"

namespace pb::driver {

// MemCluster runs the five replicas inside the driver process on the in-memory
// transport, so the integration tests exercise the whole system - the same
// Runner, the same client hub, the same state machine - without opening a
// socket.
class MemCluster final : public Cluster {
public:
    MemCluster(node::Config cfg, const std::vector<std::string>& ids);
    ~MemCluster() override;

    [[nodiscard]] std::vector<std::string> nodes() const override { return order_; }
    // net returns the in-process network, so that a test can install a delivery
    // hook and hold messages back.
    MemNet& net() { return net_; }
    bool set_live(const std::string& id, bool live) override;
    bool begin_set(const std::string& id, int set) override;
    std::optional<msg::NodeStatus> status(const std::string& id) override;
    std::optional<std::map<std::string, int>> db(const std::string& id) override;
    std::optional<std::vector<msg::LogLine>> log_lines(const std::string& id) override;
    std::optional<std::string> seq_status(const std::string& id, int seq) override;
    std::optional<std::vector<msg::ViewRecord>> views(const std::string& id) override;
    std::optional<std::vector<msg::CheckpointRecord>> checkpoints(const std::string& id) override;
    void send(const std::string& id, const msg::Envelope& e) override;
    void set_inbox(std::shared_ptr<Inbox> in) override { inbox_->set(std::move(in)); }
    void close() override;

private:
    node::Node* get(const std::string& id);

    MemNet net_;
    std::map<std::string, std::unique_ptr<node::Node>> nodes_;
    std::vector<std::string> order_;
    std::shared_ptr<InboxRef> inbox_ = std::make_shared<InboxRef>();
    bool closed_ = false;
};

}  // namespace pb::driver
