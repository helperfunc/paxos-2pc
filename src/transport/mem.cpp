#include "transport/mem.hpp"

namespace transport {

void MemTransport::set_sink(Sink s) {
  std::lock_guard<std::mutex> lk(mu_);
  sink_ = std::move(s);
}

void MemTransport::deliver(msg::EnvelopePtr env) {
  Sink s;
  {
    std::lock_guard<std::mutex> lk(mu_);
    if (closed_) return;
    s = sink_;
  }
  if (s) s(std::move(env));
}

void MemTransport::send(const std::string& to, msg::EnvelopePtr env) {
  auto dst = net_->lookup(to);
  if (!dst) return;
  dst->deliver(std::move(env));
}

void MemTransport::close() {
  std::lock_guard<std::mutex> lk(mu_);
  closed_ = true;
  sink_ = nullptr;
}

std::shared_ptr<MemTransport> MemNetwork::endpoint(const std::string& id) {
  std::lock_guard<std::mutex> lk(mu_);
  auto it = endpoints_.find(id);
  if (it != endpoints_.end()) return it->second;
  auto t = std::make_shared<MemTransport>(id, this);
  endpoints_.emplace(id, t);
  return t;
}

std::shared_ptr<MemTransport> MemNetwork::lookup(const std::string& id) const {
  std::lock_guard<std::mutex> lk(mu_);
  const auto it = endpoints_.find(id);
  return it == endpoints_.end() ? nullptr : it->second;
}

void MemNetwork::close() {
  std::map<std::string, std::shared_ptr<MemTransport>> eps;
  {
    std::lock_guard<std::mutex> lk(mu_);
    eps.swap(endpoints_);
  }
  for (auto& [id, t] : eps) t->close();
}

}  // namespace transport
