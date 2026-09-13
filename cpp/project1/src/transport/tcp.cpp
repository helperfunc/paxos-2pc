#include "transport/tcp.hpp"

#include <chrono>
#include <utility>

#include "common/codec.hpp"

namespace pb {
namespace {

// Bounded per-destination queue. When a peer is unreachable the oldest frames
// are dropped rather than blocking the state machine, exactly as a congested
// network would.
constexpr std::size_t kQueueCap = 8192;

std::vector<std::byte> frame_for(FrameKind kind, const msg::Envelope& e) {
    Writer w;
    w.u8(static_cast<std::uint8_t>(kind));
    e.encode(w);
    return w.take();
}

}  // namespace

TcpTransport::TcpTransport(std::string self, std::map<std::string, std::string> addrs)
    : self_(std::move(self)), addrs_(std::move(addrs)) {
    net::startup();
}

TcpTransport::~TcpTransport() { close(); }

void TcpTransport::send(const std::string& to, const msg::Envelope& e) {
    if (to == self_) return;
    Peer* peer = nullptr;
    {
        std::lock_guard lk(mu_);
        if (closed_) return;
        auto addr = addrs_.find(to);
        if (addr == addrs_.end()) return;
        auto it = peers_.find(to);
        if (it == peers_.end()) {
            auto p = std::make_unique<Peer>();
            p->addr = addr->second;
            peer = p.get();
            peers_.emplace(to, std::move(p));
            peer->thread = std::thread([this, peer] { writer(peer); });
        } else {
            peer = it->second.get();
        }
    }
    auto payload = frame_for(FrameKind::Envelope, e);
    {
        std::lock_guard lk(peer->mu);
        if (peer->stop) return;
        if (peer->queue.size() >= kQueueCap) peer->queue.pop_front();
        peer->queue.push_back(std::move(payload));
    }
    peer->cv.notify_one();
}

void TcpTransport::writer(Peer* p) {
    auto addr = net::parse_address(p->addr);
    net::Socket conn;
    for (;;) {
        std::vector<std::byte> payload;
        {
            std::unique_lock lk(p->mu);
            p->cv.wait(lk, [p] { return p->stop || !p->queue.empty(); });
            if (p->stop) return;
            payload = std::move(p->queue.front());
            p->queue.pop_front();
        }
        if (!addr) continue;
        if (!conn.valid()) {
            auto s = net::dial_tcp(*addr, Millis(500));
            if (!s) continue;  // drop this message; retry on the next one
            conn = std::move(*s);
        }
        if (!net::write_frame(conn, payload)) conn.close();
    }
}

void TcpTransport::close() {
    std::map<std::string, std::unique_ptr<Peer>> peers;
    {
        std::lock_guard lk(mu_);
        if (closed_) return;
        closed_ = true;
        peers = std::move(peers_);
        peers_.clear();
    }
    for (auto& [id, p] : peers) {
        {
            std::lock_guard lk(p->mu);
            p->stop = true;
        }
        p->cv.notify_all();
        if (p->thread.joinable()) p->thread.join();
    }
}

TcpServer::~TcpServer() { stop(); }

std::expected<void, std::string> TcpServer::start(const net::Address& addr,
                                                  std::shared_ptr<Inbox> inbox, CtrlHandler ctrl) {
    net::startup();
    auto ln = net::listen_tcp(addr);
    if (!ln) return std::unexpected(ln.error());
    listener_ = std::move(*ln);
    inbox_ = std::move(inbox);
    ctrl_ = std::move(ctrl);
    acceptor_ = std::thread([this] { accept_loop(); });
    return {};
}

void TcpServer::accept_loop() {
    for (;;) {
        auto conn = net::accept(listener_);
        if (!conn) return;
        if (stopping_.load()) return;
        auto shared = std::make_shared<net::Socket>(std::move(*conn));
        std::lock_guard lk(mu_);
        conns_.push_back(shared);
        readers_.emplace_back([this, shared] { read_loop(shared); });
    }
}

void TcpServer::read_loop(std::shared_ptr<net::Socket> conn) {
    for (;;) {
        auto frame = net::read_frame(*conn);
        if (!frame) return;
        if (frame->empty()) continue;
        const auto kind = static_cast<FrameKind>(static_cast<std::uint8_t>((*frame)[0]));
        std::span<const std::byte> body(frame->data() + 1, frame->size() - 1);
        if (kind == FrameKind::Envelope) {
            Reader r(body);
            auto e = msg::Envelope::decode(r);
            if (r.ok() && inbox_) inbox_->deliver(e);
        } else if (kind == FrameKind::CtrlRequest && ctrl_) {
            auto reply = ctrl_(body);
            std::vector<std::byte> out;
            out.reserve(reply.size() + 1);
            out.push_back(static_cast<std::byte>(FrameKind::CtrlReply));
            out.insert(out.end(), reply.begin(), reply.end());
            if (!net::write_frame(*conn, out)) return;
        }
    }
}

void TcpServer::stop() {
    if (stopping_.exchange(true)) return;
    listener_.shutdown_both();
    listener_.close();
    std::vector<std::thread> readers;
    {
        std::lock_guard lk(mu_);
        for (auto& c : conns_) c->shutdown_both();
        readers = std::move(readers_);
        readers_.clear();
    }
    if (acceptor_.joinable()) acceptor_.join();
    for (auto& t : readers) {
        if (t.joinable()) t.join();
    }
    std::lock_guard lk(mu_);
    conns_.clear();
}

std::expected<void, std::string> CtrlClient::connect(const net::Address& addr, Millis timeout) {
    net::startup();
    const auto deadline = Clock::now() + timeout;
    std::string last = "not attempted";
    while (Clock::now() < deadline) {
        auto s = net::dial_tcp(addr, Millis(500));
        if (s) {
            std::lock_guard lk(mu_);
            sock_ = std::move(*s);
            return {};
        }
        last = s.error();
        std::this_thread::sleep_for(Millis(50));
    }
    return std::unexpected(last);
}

std::expected<std::vector<std::byte>, std::string> CtrlClient::call(
    std::span<const std::byte> request) {
    std::lock_guard lk(mu_);
    if (!sock_.valid()) return std::unexpected("control connection is closed");
    std::vector<std::byte> out;
    out.reserve(request.size() + 1);
    out.push_back(static_cast<std::byte>(FrameKind::CtrlRequest));
    out.insert(out.end(), request.begin(), request.end());
    if (!net::write_frame(sock_, out)) {
        sock_.close();
        return std::unexpected("control write failed");
    }
    auto frame = net::read_frame(sock_);
    if (!frame) {
        sock_.close();
        return std::unexpected(frame.error());
    }
    if (frame->empty() ||
        static_cast<FrameKind>(static_cast<std::uint8_t>((*frame)[0])) != FrameKind::CtrlReply) {
        return std::unexpected("bad control reply");
    }
    return std::vector<std::byte>(frame->begin() + 1, frame->end());
}

void CtrlClient::close() {
    std::lock_guard lk(mu_);
    sock_.shutdown_both();
    sock_.close();
}

}  // namespace pb
