// Node wraps a Replica in the single-threaded event loop described in
// CONVENTIONS.md: inbound messages, the 20 ms tick and control requests are all
// events on one queue, so there is exactly one writer of replica state.
#pragma once

#include <map>
#include <memory>
#include <string>
#include <vector>

#include "common/eventloop.hpp"
#include "node/ctrl.hpp"
#include "node/replica.hpp"
#include "transport/transport.hpp"

namespace pb::node {

class Node {
public:
    explicit Node(Config cfg);
    Node(const Node&) = delete;
    Node& operator=(const Node&) = delete;
    ~Node();

    void set_transport(std::shared_ptr<Transport> t);
    [[nodiscard]] const std::string& id() const { return id_; }

    void start();
    void stop();

    // deliver posts an inbound protocol message; it never blocks.
    void deliver(const msg::Envelope& e);
    // inbox returns an Inbox that posts into this node's event loop.
    std::shared_ptr<Inbox> inbox();

    // Control API. Each call runs on the loop thread and returns its result.
    void set_live(bool live);
    void begin_set(int set);
    [[nodiscard]] msg::NodeStatus status();
    [[nodiscard]] std::map<std::string, int> db();
    [[nodiscard]] std::vector<msg::LogLine> log_lines();
    [[nodiscard]] std::string seq_status(int seq);
    [[nodiscard]] std::vector<msg::ViewRecord> views();
    [[nodiscard]] std::vector<msg::CheckpointRecord> checkpoints();

    // handle_ctrl answers one encoded control request; used by the TCP server.
    CtrlReply handle_ctrl(const CtrlRequest& req);

private:
    void schedule_tick();

    std::string id_;
    Millis tick_;
    Replica replica_;
    std::shared_ptr<Transport> transport_;
    EventLoop loop_;
    bool running_ = false;
};

}  // namespace pb::node
