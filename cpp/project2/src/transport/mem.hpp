// An in-process message bus, so a whole test set can be replayed without
// spawning processes. Delivery calls the target endpoint's sink directly; the
// sink posts into the target's event loop, so the sender never runs the
// receiver's protocol code and there is no re-entrancy.
#pragma once

#include <map>
#include <memory>
#include <mutex>
#include <string>

#include "transport/transport.hpp"

namespace transport {

class MemNetwork;

class MemTransport final : public Transport {
 public:
  MemTransport(std::string id, MemNetwork* net) : id_(std::move(id)), net_(net) {}

  const std::string& id() const override { return id_; }
  void set_sink(Sink s) override;
  void send(const std::string& to, msg::EnvelopePtr env) override;
  void close() override;

  // deliver hands an envelope to this endpoint's sink.
  void deliver(msg::EnvelopePtr env);

 private:
  std::string id_;
  MemNetwork* net_;
  mutable std::mutex mu_;
  Sink sink_;
  bool closed_ = false;
};

class MemNetwork {
 public:
  // endpoint registers and returns the endpoint named id.
  std::shared_ptr<MemTransport> endpoint(const std::string& id);
  std::shared_ptr<MemTransport> lookup(const std::string& id) const;
  void close();

 private:
  mutable std::mutex mu_;
  std::map<std::string, std::shared_ptr<MemTransport>> endpoints_;
};

}  // namespace transport
