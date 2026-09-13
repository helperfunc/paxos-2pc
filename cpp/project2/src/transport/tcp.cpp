#include "transport/tcp.hpp"

#include <format>
#include <utility>

namespace transport {

TcpTransport::TcpTransport(std::string id, std::string addr, std::map<std::string, std::string> peers,
                           ControlFunc control)
    : id_(std::move(id)), addr_(std::move(addr)), peers_(std::move(peers)), control_(std::move(control)) {}

std::expected<std::shared_ptr<TcpTransport>, std::string> TcpTransport::create(
    std::string id, const std::string& addr, std::map<std::string, std::string> peers, ControlFunc control) {
  auto ln = common::listen_on(addr);
  if (!ln) return std::unexpected(ln.error());
  auto t = std::shared_ptr<TcpTransport>(new TcpTransport(std::move(id), addr, std::move(peers), std::move(control)));
  t->listener_ = std::move(*ln);
  // The accept thread holds no reference to the shared_ptr: close() joins it,
  // and close() runs from the destructor, so the object always outlives it.
  t->accept_thread_ = std::thread([raw = t.get()] { raw->accept_loop(); });
  return t;
}

TcpTransport::~TcpTransport() { close(); }

void TcpTransport::set_sink(Sink s) {
  std::lock_guard<std::mutex> lk(sink_mu_);
  sink_ = std::move(s);
}

void TcpTransport::accept_loop() {
  for (;;) {
    common::SocketHandle lh;
    {
      std::lock_guard<std::mutex> lk(conn_mu_);
      lh = listener_.get();
    }
    if (stopping_.load() || lh == common::kInvalidSocket) return;
    const common::SocketHandle h = ::accept(lh, nullptr, nullptr);
    if (h == common::kInvalidSocket) {
      if (stopping_.load()) return;
      continue;
    }
    auto conn = std::make_shared<common::Socket>(h);
    int one = 1;
    ::setsockopt(conn->get(), IPPROTO_TCP, TCP_NODELAY, reinterpret_cast<const char*>(&one), sizeof(one));
#ifdef _WIN32
    SetHandleInformation(reinterpret_cast<HANDLE>(conn->get()), HANDLE_FLAG_INHERIT, 0);
#endif
    std::lock_guard<std::mutex> lk(conn_mu_);
    if (stopping_.load()) return;
    conns_.push_back(conn);
    conn_threads_.emplace_back([this, conn] { serve(conn); });
  }
}

void TcpTransport::serve(std::shared_ptr<common::Socket> conn) {
  for (;;) {
    auto frame = common::read_frame(*conn);
    if (!frame) return;
    if (frame->empty()) continue;
    const std::uint8_t tag = (*frame)[0];
    common::Reader r(std::span<const std::uint8_t>(frame->data() + 1, frame->size() - 1));
    if (tag == kFrameEnvelope) {
      auto env = msg::decode_envelope(r);
      if (!env) continue;
      Sink s;
      {
        std::lock_guard<std::mutex> lk(sink_mu_);
        s = sink_;
      }
      if (s) s(std::make_shared<const msg::Envelope>(std::move(*env)));
      continue;
    }
    if (tag == kFrameControlReq) {
      auto req = msg::decode_control_req(r);
      if (!req) continue;
      msg::ControlResp resp;
      if (control_) resp = control_(*req);
      common::Writer w;
      w.u8(kFrameControlResp);
      msg::encode(w, resp);
      if (!common::write_frame(*conn, w.data())) return;
      continue;
    }
  }
}

void TcpTransport::send(const std::string& to, msg::EnvelopePtr env) {
  if (stopping_.load() || !env) return;
  const auto it = peers_.find(to);
  if (it == peers_.end()) return;

  common::Writer w;
  w.u8(kFrameEnvelope);
  msg::encode(w, *env);
  auto payload = w.take();

  Sender* s = nullptr;
  {
    std::lock_guard<std::mutex> lk(out_mu_);
    if (stopping_.load()) return;
    auto found = out_.find(to);
    if (found == out_.end()) {
      auto sender = std::make_unique<Sender>();
      sender->addr = it->second;
      s = sender.get();
      out_.emplace(to, std::move(sender));
      s->thread = std::thread([this, s] { sender_loop(s); });
    } else {
      s = found->second.get();
    }
  }
  {
    std::lock_guard<std::mutex> lk(s->mu);
    if (s->stopping) return;
    if (s->queue.size() >= kSendQueueCap) s->queue.pop_front();
    s->queue.push_back(std::move(payload));
  }
  s->cv.notify_one();
}

void TcpTransport::sender_loop(Sender* s) {
  common::Socket conn;
  for (;;) {
    std::vector<std::uint8_t> payload;
    {
      std::unique_lock<std::mutex> lk(s->mu);
      s->cv.wait(lk, [s] { return s->stopping || !s->queue.empty(); });
      if (s->stopping) return;
      payload = std::move(s->queue.front());
      s->queue.pop_front();
    }
    for (int attempt = 0; attempt < 2; ++attempt) {
      if (!conn.valid()) {
        auto c = common::dial(s->addr, 500);
        if (!c) {
          std::unique_lock<std::mutex> lk(s->mu);
          if (s->cv.wait_for(lk, std::chrono::milliseconds(20), [s] { return s->stopping; })) return;
          continue;
        }
        conn = std::move(*c);
      }
      if (common::write_frame(conn, payload)) break;
      conn.close();
    }
  }
}

void TcpTransport::close() {
  std::call_once(closed_, [this] {
    stopping_.store(true);
    {
      std::lock_guard<std::mutex> lk(conn_mu_);
      listener_.close();
      for (auto& c : conns_) c->shutdown_both();
    }
    // Unblock accept(): on Windows closing the listening socket is enough, but
    // a connect to our own address is the portable way to wake it.
    {
      auto poke = common::dial(addr_, 200);
      (void)poke;
    }
    if (accept_thread_.joinable()) accept_thread_.join();

    std::vector<std::unique_ptr<Sender>> senders;
    {
      std::lock_guard<std::mutex> lk(out_mu_);
      for (auto& kv : out_) senders.push_back(std::move(kv.second));
      out_.clear();
    }
    for (auto& s : senders) {
      {
        std::lock_guard<std::mutex> lk(s->mu);
        s->stopping = true;
      }
      s->cv.notify_all();
      if (s->thread.joinable()) s->thread.join();
    }

    std::vector<std::thread> threads;
    std::vector<std::shared_ptr<common::Socket>> conns;
    {
      std::lock_guard<std::mutex> lk(conn_mu_);
      threads.swap(conn_threads_);
      conns.swap(conns_);
    }
    for (auto& c : conns) c->close();
    for (auto& t : threads)
      if (t.joinable()) t.join();
    {
      std::lock_guard<std::mutex> lk(sink_mu_);
      sink_ = nullptr;
    }
  });
}

std::expected<msg::ControlResp, std::string> ControlClient::call(const msg::ControlReq& req, int timeout_ms) {
  common::Writer w;
  w.u8(kFrameControlReq);
  msg::encode(w, req);
  const auto payload = w.take();

  for (int attempt = 0; attempt < 2; ++attempt) {
    if (!conn_.valid()) {
      auto c = common::dial(addr_, timeout_ms);
      if (!c) return std::unexpected(std::format("{}: {}", req.op, c.error()));
      conn_ = std::move(*c);
    }
    if (!common::write_frame(conn_, payload)) {
      conn_.close();
      continue;
    }
    auto frame = common::read_frame(conn_);
    if (!frame) {
      conn_.close();
      continue;
    }
    if (frame->empty() || (*frame)[0] != kFrameControlResp)
      return std::unexpected(std::format("{}: unexpected reply frame", req.op));
    common::Reader r(std::span<const std::uint8_t>(frame->data() + 1, frame->size() - 1));
    auto resp = msg::decode_control_resp(r);
    if (!resp) return std::unexpected(std::format("{}: {}", req.op, resp.error().what));
    return std::move(*resp);
  }
  return std::unexpected(std::format("{}: connection is shut down", req.op));
}

void ControlClient::close() { conn_.close(); }

}  // namespace transport
