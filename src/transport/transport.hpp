// Message transport.
//
// Two implementations share one interface:
//
//   - Tcp: one persistent connection per *directed* peer pair, a writer thread
//     per connection with a bounded queue (a full queue drops the message, as
//     a congested network would; the protocol retransmits), and one reader
//     thread per accepted connection.  Frames are a little-endian uint32
//     length followed by the encoded message.
//   - Mem: the same semantics inside one process.  Delivery hands the message
//     straight to the destination's event queue, which makes a whole
//     deployment run deterministically inside the test binary.
#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <expected>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "msg/msg.hpp"

namespace transport {

using Handler = std::function<void(msg::Message&&)>;

class Transport {
public:
    virtual ~Transport() = default;
    // send delivers m to the named endpoint, best effort and non-blocking.
    virtual void send(const std::string& to, msg::Message m) = 0;
    virtual std::string addr() const = 0;
    virtual void close() = 0;
};

// ------------------------------------------------------------------ Mem -----

class Mem;

// Filter inspects a message on its way to the endpoint named to.  Returning
// false holds the message back: it is not delivered, and the test that
// installed the filter may hand it over later with MemNet::deliver.  It is a
// test hook -- the default, an empty filter, delivers everything -- and it runs
// on the sending node's loop thread, so it must not block.
using Filter = std::function<bool(const std::string& to, const msg::Message& m)>;

class MemNet {
public:
    // set_drop makes every message to and from id disappear (a link failure).
    void set_drop(const std::string& id, bool drop);
    // set_filter installs f, or removes the current filter when f is empty.
    void set_filter(Filter f);
    // deliver hands m straight to the endpoint named to, bypassing the drop
    // set and the filter; tests use it to release a held-back message.
    void deliver(const std::string& to, msg::Message m);

private:
    friend class Mem;

    struct Endpoint {
        std::string id;
        Handler handler;
        std::mutex deliver_mu;
        bool closed = false;
    };

    std::shared_ptr<Endpoint> lookup(const std::string& id, const std::string& from) const;
    // allow runs the filter, if any, outside the network lock so that a filter
    // may call deliver on the spot.
    bool allow(const std::string& to, const msg::Message& m) const;
    static void push(const std::shared_ptr<Endpoint>& ep, msg::Message&& m);

    mutable std::mutex mu_;
    std::unordered_map<std::string, std::shared_ptr<Endpoint>> ends_;
    std::unordered_set<std::string> drops_;
    Filter filter_;
};

class Mem : public Transport {
public:
    static std::expected<std::unique_ptr<Mem>, std::string> create(MemNet& net, std::string id, Handler h);
    ~Mem() override { close(); }

    void send(const std::string& to, msg::Message m) override;
    std::string addr() const override { return id_; }
    void close() override;

private:
    Mem(MemNet& net, std::string id) : net_(net), id_(std::move(id)) {}

    MemNet& net_;
    std::string id_;
    std::shared_ptr<MemNet::Endpoint> self_;
    bool closed_ = false;
};

// ------------------------------------------------------------------ Tcp -----

class Tcp : public Transport {
public:
    static std::expected<std::unique_ptr<Tcp>, std::string> create(
        std::string id, const std::string& listen_addr,
        std::map<std::string, std::string> addrs, Handler h);
    ~Tcp() override { close(); }

    void send(const std::string& to, msg::Message m) override;
    std::string addr() const override { return addr_; }
    void close() override;

private:
    struct Peer {
        std::string addr;
        std::mutex mu;
        std::condition_variable cv;
        std::deque<std::vector<std::byte>> queue;
        bool done = false;
        std::thread thread;
    };

    Tcp() = default;
    void accept_loop();
    void reader_loop(std::shared_ptr<class SocketBox> box);
    void writer_loop(const std::shared_ptr<Peer>& peer);

    std::string id_;
    std::string addr_;
    std::map<std::string, std::string> addrs_;
    Handler handler_;

    std::mutex mu_;
    bool closed_ = false;
    std::map<std::string, std::shared_ptr<Peer>> peers_;
    std::vector<std::shared_ptr<class SocketBox>> conns_;
    std::vector<std::thread> readers_;
    std::thread acceptor_;
    std::shared_ptr<class SocketBox> listener_;
};

} // namespace transport
