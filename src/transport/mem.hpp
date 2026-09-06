// MemNet is an in-process network: participants register an Inbox under their
// id and a send hands the envelope straight to it. Every registered Inbox in
// this project posts into its owner's event loop, so a send returns
// immediately and the receiver still processes the message on its own thread.
#pragma once

#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

#include "transport/transport.hpp"

namespace pb {

class MemNet {
public:
    // Hook inspects every message before it is delivered; e.from is the sender
    // and to the destination. Returning false drops the message, which is how a
    // test cuts a link or holds a message back - a hold-back hook keeps the copy
    // it was handed and replays it later with inject.
    //
    // A Hook runs on the sender's thread, so it must not block and must guard
    // any state it shares with the test.
    using Hook = std::function<bool(const std::string& to, const msg::Envelope& e)>;

    void register_inbox(const std::string& id, std::shared_ptr<Inbox> in);
    void send(const std::string& to, const msg::Envelope& e);
    // set_hook installs (or, with nullptr, removes) the delivery hook. Only
    // tests use it; with no hook installed every message is delivered.
    void set_hook(Hook h);
    // inject delivers e to to without consulting the hook. It is the "deliver"
    // half of a hold-back hook: a test that dropped a message earlier replays it
    // here, in the order it chooses.
    void inject(const std::string& to, const msg::Envelope& e);
    // view returns the send side of the network as seen by participant self.
    std::shared_ptr<Transport> view(const std::string& self);
    void close();

private:
    [[nodiscard]] std::shared_ptr<Inbox> box(const std::string& to) const;

    mutable std::mutex mu_;
    std::unordered_map<std::string, std::shared_ptr<Inbox>> boxes_;
    Hook hook_;
    bool closed_ = false;
};

}  // namespace pb
