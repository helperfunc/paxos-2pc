// Transport moves Envelopes between replicas and the client process. Two
// implementations exist: Mem (in-process, used by the integration tests, which
// therefore run all five replicas and the client hub inside one process) and
// Tcp (the real network the node processes use).
#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>

#include "msg/msg.hpp"

namespace pb {

// Inbox receives messages addressed to one participant.
class Inbox {
public:
    virtual ~Inbox() = default;
    virtual void deliver(const msg::Envelope& e) = 0;
};

// InboxFn adapts a callable to Inbox.
class InboxFn final : public Inbox {
public:
    explicit InboxFn(std::function<void(const msg::Envelope&)> fn) : fn_(std::move(fn)) {}
    void deliver(const msg::Envelope& e) override { fn_(e); }

private:
    std::function<void(const msg::Envelope&)> fn_;
};

// Transport is the send side available to one participant. send never blocks
// and never reports failure: like a real network it may silently drop.
class Transport {
public:
    virtual ~Transport() = default;
    virtual void send(const std::string& to, const msg::Envelope& e) = 0;
};

// FrameKind tags a wire frame, so protocol traffic and control-plane
// request/reply share one connection format.
enum class FrameKind : std::uint8_t {
    Envelope = 0,
    CtrlRequest = 1,
    CtrlReply = 2,
};

}  // namespace pb
