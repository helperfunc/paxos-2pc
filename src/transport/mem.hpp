// MemNet is an in-process network: participants register an Inbox under their
// id and a send hands the envelope straight to it. Every registered Inbox in
// this project posts into its owner's event loop, so a send returns
// immediately and the receiver still processes the message on its own thread.
#pragma once

#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

#include "transport/transport.hpp"

namespace pb {

class MemNet {
public:
    void register_inbox(const std::string& id, std::shared_ptr<Inbox> in);
    void send(const std::string& to, const msg::Envelope& e);
    // view returns the send side of the network as seen by participant self.
    std::shared_ptr<Transport> view(const std::string& self);
    void close();

private:
    mutable std::mutex mu_;
    std::unordered_map<std::string, std::shared_ptr<Inbox>> boxes_;
    bool closed_ = false;
};

}  // namespace pb
