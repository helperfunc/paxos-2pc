// The out-of-band control plane of a replica. Control calls always work, even
// while the replica is disconnected, because the driver must be able to inspect
// a failed node. They travel over the same TCP port as protocol messages but
// use a request/reply frame instead of fire-and-forget.
#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <vector>

#include "common/codec.hpp"
#include "msg/msg.hpp"

namespace pb::node {

enum class CtrlOp : std::uint8_t {
    SetLive = 0,
    BeginSet,
    Status,
    DB,
    Log,
    SeqStatus,
    Views,
    Checkpoints,
    Shutdown,
};

struct CtrlRequest {
    CtrlOp op = CtrlOp::Status;
    bool live = false;
    int set = 0;
    int seq = 0;

    void encode(Writer& w) const;
    static CtrlRequest decode(Reader& r);
};

struct CtrlReply {
    bool ok = true;
    msg::NodeStatus status;
    std::map<std::string, int> db;
    std::vector<msg::LogLine> lines;
    std::string seq_status;
    std::vector<msg::ViewRecord> views;
    std::vector<msg::CheckpointRecord> checkpoints;

    void encode(Writer& w) const;
    static CtrlReply decode(Reader& r);
};

}  // namespace pb::node
