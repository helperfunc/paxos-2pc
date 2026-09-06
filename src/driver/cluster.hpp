// Cluster is the driver's handle on the five replicas. It has two
// implementations: ProcCluster (five child processes talking over TCP, which is
// how the system is meant to be deployed) and MemCluster (five replicas inside
// this process, used by the integration tests so a whole CSV can be driven end
// to end through the same driver code the binary uses).
#pragma once

#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "msg/msg.hpp"
#include "transport/transport.hpp"

namespace pb::driver {

class Cluster {
public:
    virtual ~Cluster() = default;

    [[nodiscard]] virtual std::vector<std::string> nodes() const = 0;
    virtual bool set_live(const std::string& id, bool live) = 0;
    virtual bool begin_set(const std::string& id, int set) = 0;
    virtual std::optional<msg::NodeStatus> status(const std::string& id) = 0;
    virtual std::optional<std::map<std::string, int>> db(const std::string& id) = 0;
    virtual std::optional<std::vector<msg::LogLine>> log_lines(const std::string& id) = 0;
    virtual std::optional<std::string> seq_status(const std::string& id, int seq) = 0;
    virtual std::optional<std::vector<msg::ViewRecord>> views(const std::string& id) = 0;
    // checkpoints returns the checkpoints a replica has recorded.
    virtual std::optional<std::vector<msg::CheckpointRecord>> checkpoints(
        const std::string& id) = 0;
    // send delivers a client message to a replica.
    virtual void send(const std::string& id, const msg::Envelope& e) = 0;
    // set_inbox installs the destination for REPLY/NACK messages. The cluster is
    // built before the client hub exists, hence the late binding.
    virtual void set_inbox(std::shared_ptr<Inbox> in) = 0;
    virtual void close() = 0;
};

// InboxRef is a late-bound Inbox.
class InboxRef final : public Inbox {
public:
    void set(std::shared_ptr<Inbox> in) {
        std::lock_guard lk(mu_);
        in_ = std::move(in);
    }
    void deliver(const msg::Envelope& e) override {
        std::shared_ptr<Inbox> in;
        {
            std::lock_guard lk(mu_);
            in = in_;
        }
        if (in) in->deliver(e);
    }

private:
    std::mutex mu_;
    std::shared_ptr<Inbox> in_;
};

}  // namespace pb::driver
