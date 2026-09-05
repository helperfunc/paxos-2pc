// The real network: length-prefixed frames over TCP on loopback.
//
// TcpTransport is the send side. One persistent connection per directed peer
// pair, lazily connected and reconnected, with a writer thread per destination
// and a bounded drop-oldest queue, so a replica can send while it is inside its
// state machine and a dead peer never blocks it.
//
// TcpServer is the receive side: one reader thread per accepted connection,
// decoding frames and handing envelopes to an Inbox (which posts them into the
// owner's event loop) or answering a control-plane request in place.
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
#include <span>
#include <string>
#include <thread>
#include <vector>

#include "common/eventloop.hpp"
#include "common/net.hpp"
#include "transport/transport.hpp"

namespace pb {

class TcpTransport final : public Transport {
public:
    TcpTransport(std::string self, std::map<std::string, std::string> addrs);
    ~TcpTransport() override;

    void send(const std::string& to, const msg::Envelope& e) override;
    void close();

private:
    struct Peer {
        std::string addr;
        std::mutex mu;
        std::condition_variable cv;
        std::deque<std::vector<std::byte>> queue;
        bool stop = false;
        std::thread thread;
    };

    void writer(Peer* p);

    std::string self_;
    std::map<std::string, std::string> addrs_;
    std::mutex mu_;
    std::map<std::string, std::unique_ptr<Peer>> peers_;
    bool closed_ = false;
};

class TcpServer {
public:
    // A control handler turns a request payload into a reply payload.
    using CtrlHandler = std::function<std::vector<std::byte>(std::span<const std::byte>)>;

    TcpServer() = default;
    TcpServer(const TcpServer&) = delete;
    TcpServer& operator=(const TcpServer&) = delete;
    ~TcpServer();

    std::expected<void, std::string> start(const net::Address& addr, std::shared_ptr<Inbox> inbox,
                                           CtrlHandler ctrl);
    void stop();

private:
    void accept_loop();
    void read_loop(std::shared_ptr<net::Socket> conn);

    net::Socket listener_;
    std::shared_ptr<Inbox> inbox_;
    CtrlHandler ctrl_;
    std::thread acceptor_;
    std::mutex mu_;
    std::vector<std::shared_ptr<net::Socket>> conns_;
    std::vector<std::thread> readers_;
    std::atomic<bool> stopping_{false};
};

// CtrlClient is a synchronous request/reply connection to a node's control
// plane. Control calls are deliberately out of band: they work even while the
// replica is disconnected, so the driver can inspect a failed node.
class CtrlClient {
public:
    CtrlClient() = default;
    CtrlClient(const CtrlClient&) = delete;
    CtrlClient& operator=(const CtrlClient&) = delete;

    std::expected<void, std::string> connect(const net::Address& addr, Millis timeout);
    std::expected<std::vector<std::byte>, std::string> call(std::span<const std::byte> request);
    void close();

private:
    std::mutex mu_;
    net::Socket sock_;
};

}  // namespace pb
