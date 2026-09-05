#include "transport/transport.hpp"

#include <chrono>
#include <utility>

#include "common/net.hpp"

namespace transport {
namespace {
constexpr std::size_t kSendQueue = 4096;
constexpr std::size_t kMaxFrame = 64u << 20;
} // namespace

// SocketBox wraps one socket so a reader thread and close() can share it.
class SocketBox {
public:
    explicit SocketBox(common::net::Socket s) : sock(std::move(s)) {}
    common::net::Socket sock;
};

// ------------------------------------------------------------------ Mem -----

void MemNet::set_drop(const std::string& id, bool drop)
{
    std::lock_guard<std::mutex> lock(mu_);
    if (drop) {
        drops_.insert(id);
    } else {
        drops_.erase(id);
    }
}

void MemNet::set_filter(Filter f)
{
    std::lock_guard<std::mutex> lock(mu_);
    filter_ = std::move(f);
}

bool MemNet::allow(const std::string& to, const msg::Message& m) const
{
    Filter f;
    {
        std::lock_guard<std::mutex> lock(mu_);
        f = filter_;
    }
    return !f || f(to, m);
}

// push is the last step of every delivery.  The delivery lock guarantees that
// no handler is still running once the destination endpoint has been closed,
// so a node can be destroyed right after its transport is.
void MemNet::push(const std::shared_ptr<Endpoint>& ep, msg::Message&& m)
{
    std::lock_guard<std::mutex> lock(ep->deliver_mu);
    if (ep->closed) {
        return;
    }
    ep->handler(std::move(m));
}

void MemNet::deliver(const std::string& to, msg::Message m)
{
    std::shared_ptr<Endpoint> ep;
    {
        std::lock_guard<std::mutex> lock(mu_);
        if (auto it = ends_.find(to); it != ends_.end()) {
            ep = it->second;
        }
    }
    if (ep) {
        push(ep, std::move(m));
    }
}

std::shared_ptr<MemNet::Endpoint> MemNet::lookup(const std::string& id, const std::string& from) const
{
    std::lock_guard<std::mutex> lock(mu_);
    if (drops_.contains(id) || drops_.contains(from)) {
        return nullptr;
    }
    if (auto it = ends_.find(id); it != ends_.end()) {
        return it->second;
    }
    return nullptr;
}

std::expected<std::unique_ptr<Mem>, std::string> Mem::create(MemNet& net, std::string id, Handler h)
{
    auto ep = std::make_shared<MemNet::Endpoint>();
    ep->id = id;
    ep->handler = std::move(h);
    {
        std::lock_guard<std::mutex> lock(net.mu_);
        if (net.ends_.contains(id)) {
            return std::unexpected("transport: duplicate endpoint " + id);
        }
        net.ends_[id] = ep;
    }
    std::unique_ptr<Mem> m(new Mem(net, std::move(id)));
    m->self_ = std::move(ep);
    return m;
}

void Mem::send(const std::string& to, msg::Message m)
{
    auto ep = net_.lookup(to, id_);
    if (!ep) {
        return;
    }
    if (!net_.allow(to, m)) {
        return; // held back by a test filter
    }
    MemNet::push(ep, std::move(m));
}

void Mem::close()
{
    if (closed_) {
        return;
    }
    closed_ = true;
    {
        std::lock_guard<std::mutex> lock(net_.mu_);
        net_.ends_.erase(id_);
    }
    if (self_) {
        std::lock_guard<std::mutex> lock(self_->deliver_mu);
        self_->closed = true;
    }
}

// ------------------------------------------------------------------ Tcp -----

std::expected<std::unique_ptr<Tcp>, std::string> Tcp::create(
    std::string id, const std::string& listen_addr, std::map<std::string, std::string> addrs, Handler h)
{
    common::net::startup();
    auto ln = common::net::listen_on(listen_addr);
    if (!ln) {
        return std::unexpected(ln.error());
    }
    std::unique_ptr<Tcp> t(new Tcp());
    t->id_ = std::move(id);
    t->addrs_ = std::move(addrs);
    t->handler_ = std::move(h);
    t->addr_ = common::net::local_addr(*ln);
    t->listener_ = std::make_shared<SocketBox>(std::move(*ln));
    Tcp* raw = t.get();
    t->acceptor_ = std::thread([raw] { raw->accept_loop(); });
    return t;
}

void Tcp::accept_loop()
{
    for (;;) {
        auto conn = common::net::accept_one(listener_->sock);
        if (!conn) {
            return;
        }
        common::net::no_delay(*conn);
        auto box = std::make_shared<SocketBox>(std::move(*conn));
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (closed_) {
                return;
            }
            conns_.push_back(box);
            readers_.emplace_back([this, box] { reader_loop(box); });
        }
    }
}

void Tcp::reader_loop(std::shared_ptr<SocketBox> box)
{
    std::vector<std::byte> buf;
    for (;;) {
        std::byte header[4];
        if (!common::net::recv_exact(box->sock, header, 4)) {
            return;
        }
        std::uint32_t len = 0;
        for (int i = 0; i < 4; ++i) {
            len |= static_cast<std::uint32_t>(static_cast<std::uint8_t>(header[i])) << (8 * i);
        }
        if (len == 0 || len > kMaxFrame) {
            return;
        }
        buf.resize(len);
        if (!common::net::recv_exact(box->sock, buf.data(), len)) {
            return;
        }
        auto m = msg::Message::decode(buf);
        if (!m) {
            return; // a corrupt frame desynchronises the stream: drop the peer
        }
        handler_(std::move(*m));
    }
}

void Tcp::send(const std::string& to, msg::Message m)
{
    common::Writer w;
    w.u32(0); // placeholder for the length prefix
    m.encode(w);
    std::vector<std::byte> frame = w.take();
    const auto len = static_cast<std::uint32_t>(frame.size() - 4);
    for (int i = 0; i < 4; ++i) {
        frame[static_cast<std::size_t>(i)] = static_cast<std::byte>((len >> (8 * i)) & 0xffu);
    }

    std::shared_ptr<Peer> peer;
    {
        std::lock_guard<std::mutex> lock(mu_);
        if (closed_) {
            return;
        }
        auto it = peers_.find(to);
        if (it == peers_.end()) {
            auto addr = addrs_.find(to);
            if (addr == addrs_.end()) {
                return; // unknown endpoint
            }
            peer = std::make_shared<Peer>();
            peer->addr = addr->second;
            peers_[to] = peer;
            peer->thread = std::thread([this, peer] { writer_loop(peer); });
        } else {
            peer = it->second;
        }
    }
    {
        std::lock_guard<std::mutex> lock(peer->mu);
        if (peer->done || peer->queue.size() >= kSendQueue) {
            return; // drop, exactly as a congested network would
        }
        peer->queue.push_back(std::move(frame));
    }
    peer->cv.notify_one();
}

void Tcp::writer_loop(const std::shared_ptr<Peer>& peer)
{
    common::net::Socket conn;
    std::vector<std::byte> batch;
    for (;;) {
        std::deque<std::vector<std::byte>> pending;
        {
            std::unique_lock<std::mutex> lock(peer->mu);
            peer->cv.wait(lock, [&] { return peer->done || !peer->queue.empty(); });
            if (peer->done) {
                return;
            }
            pending.swap(peer->queue);
        }
        while (!conn.valid()) {
            conn = common::net::dial(peer->addr, 500);
            if (conn.valid()) {
                break;
            }
            std::unique_lock<std::mutex> lock(peer->mu);
            if (peer->cv.wait_for(lock, std::chrono::milliseconds(50), [&] { return peer->done; })) {
                return;
            }
        }
        // Coalesce everything that was queued into one write.
        batch.clear();
        for (const auto& frame : pending) {
            batch.insert(batch.end(), frame.begin(), frame.end());
        }
        if (!common::net::send_all(conn, batch.data(), batch.size())) {
            conn.close();
        }
    }
}

void Tcp::close()
{
    std::vector<std::shared_ptr<Peer>> peers;
    std::vector<std::shared_ptr<SocketBox>> conns;
    std::vector<std::thread> readers;
    {
        std::lock_guard<std::mutex> lock(mu_);
        if (closed_) {
            return;
        }
        closed_ = true;
        for (auto& [name, p] : peers_) {
            (void)name;
            peers.push_back(p);
        }
        conns = conns_;
        readers.swap(readers_);
    }
    for (auto& p : peers) {
        {
            std::lock_guard<std::mutex> lock(p->mu);
            p->done = true;
        }
        p->cv.notify_all();
    }
    if (listener_) {
        listener_->sock.close(); // unblocks accept()
    }
    for (auto& c : conns) {
        // shutdown wakes a POSIX reader, close is what wakes a Windows one.
        c->sock.shutdown_both();
        c->sock.close();
    }
    if (acceptor_.joinable()) {
        acceptor_.join();
    }
    for (auto& r : readers) {
        if (r.joinable()) {
            r.join();
        }
    }
    for (auto& p : peers) {
        if (p->thread.joinable()) {
            p->thread.join();
        }
    }
    {
        std::lock_guard<std::mutex> lock(mu_);
        peers_.clear();
        conns_.clear();
    }
}

} // namespace transport
