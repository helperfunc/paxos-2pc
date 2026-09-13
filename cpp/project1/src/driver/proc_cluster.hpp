#pragma once

#include <expected>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "common/proc.hpp"
#include "driver/cluster.hpp"
#include "node/ctrl.hpp"
#include "transport/tcp.hpp"

namespace pb::driver {

struct ProcOptions {
    std::string exe;                              // defaults to this executable
    std::map<std::string, std::string> node_addrs;  // node id -> "127.0.0.1:930x"
    std::string client_addr;                       // where replies are delivered
    bool verbose = false;
    // checkpoint_period, when non-zero, is passed to every replica as
    // --checkpoint-period.
    int checkpoint_period = 0;
};

// ProcCluster runs each replica as its own OS process, which is how the system
// is meant to be deployed. The children live in a job object, so they die with
// the driver even if it is killed outright.
class ProcCluster final : public Cluster {
public:
    ProcCluster() = default;
    ~ProcCluster() override;

    std::expected<void, std::string> start(ProcOptions opts);

    [[nodiscard]] std::vector<std::string> nodes() const override { return order_; }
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
    std::optional<node::CtrlReply> call(const std::string& id, const node::CtrlRequest& req);

    ProcOptions opts_;
    std::vector<std::string> order_;
    ProcessGroup procs_;
    std::map<std::string, std::unique_ptr<CtrlClient>> ctrl_;
    std::unique_ptr<TcpTransport> transport_;
    TcpServer server_;
    std::shared_ptr<InboxRef> inbox_ = std::make_shared<InboxRef>();
    bool closed_ = false;
};

}  // namespace pb::driver
