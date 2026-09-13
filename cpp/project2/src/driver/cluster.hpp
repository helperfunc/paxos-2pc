// The set of seven replicas the driver talks to, in either of two deployments:
// seven operating system processes over TCP (what the assignment asks for) or
// seven event loops in one process (what the integration tests drive). Both run
// exactly the same replica code.
#pragma once

#include <expected>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "common/proc.hpp"
#include "msg/control.hpp"
#include "node/node.hpp"
#include "transport/mem.hpp"
#include "transport/tcp.hpp"

namespace driver {

using ControlResult = std::expected<msg::ControlResp, std::string>;

class Cluster {
 public:
  virtual ~Cluster() = default;
  // control sends one administrative request to a replica.
  virtual ControlResult control(const std::string& id, const msg::ControlReq& req) = 0;
  // client_transport is the endpoint the client hub uses.
  virtual transport::TransportPtr client_transport() = 0;
  virtual void close() = 0;
};

// The loopback addresses of the seven replicas, 9401..9407, and of the driver.
// They are distinct from the Go binaries' 9100..9107 so both can run at once.
std::map<std::string, std::string> default_addrs();
inline constexpr const char* kClientAddr = "127.0.0.1:9400";

// every_addr returns the driver address plus all seven replica addresses.
std::vector<std::string> every_addr();

// ---------------------------------------------------------------------------

class MemCluster final : public Cluster {
 public:
  explicit MemCluster(bool verbose);
  ~MemCluster() override;

  ControlResult control(const std::string& id, const msg::ControlReq& req) override;
  transport::TransportPtr client_transport() override { return client_; }
  void close() override;

  // node_for exposes a replica so the unit tests can inspect it.
  node::Node* node_for(const std::string& id);

  // network exposes the bus so a test can hold a message back and deliver it
  // by hand, which is how the flush-epoch tests replay a previous set.
  transport::MemNetwork* network() { return &net_; }

 private:
  transport::MemNetwork net_;
  std::map<std::string, std::unique_ptr<node::Node>> nodes_;
  transport::TransportPtr client_;
  bool closed_ = false;
};

// ---------------------------------------------------------------------------

class ProcCluster final : public Cluster {
 public:
  // start spawns the seven replica processes and waits until each of them
  // answers on its control port.
  static std::expected<std::unique_ptr<ProcCluster>, std::string> start(const std::string& exe, bool verbose);
  ~ProcCluster() override;

  ControlResult control(const std::string& id, const msg::ControlReq& req) override;
  transport::TransportPtr client_transport() override { return client_; }
  void close() override;

  // release_parent_pipes drops the pipes the way a dying driver does, without
  // killing anybody. The shutdown test uses it.
  void release_parent_pipes() { procs_.release_parent_pipes(); }

 private:
  ProcCluster() = default;

  common::ProcessGroup procs_;
  std::map<std::string, std::unique_ptr<transport::ControlClient>> ctrl_;
  std::shared_ptr<transport::TcpTransport> client_;
  bool closed_ = false;
};

}  // namespace driver
