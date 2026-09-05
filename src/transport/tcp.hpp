// The real deployment's transport: one TCP endpoint per process.
//
//   * one listener thread accepts connections and gives each its own reader
//     thread, which decodes frames and hands envelopes to the sink;
//   * one writer thread per directed peer pair owns a persistent connection,
//     reconnects with a short backoff, and drops the oldest queued message when
//     a peer is unreachable, so the state machine is never blocked by the
//     network;
//   * administrative requests share the same framing with their own tag and are
//     answered on the connection they arrived on.
#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "common/net.hpp"
#include "transport/transport.hpp"

namespace transport {

// Frame tags.
inline constexpr std::uint8_t kFrameEnvelope = 1;
inline constexpr std::uint8_t kFrameControlReq = 2;
inline constexpr std::uint8_t kFrameControlResp = 3;

// The queue towards an unreachable peer is bounded; the oldest message is
// dropped when it overflows, which is what an unreliable network does anyway.
inline constexpr std::size_t kSendQueueCap = 8192;

class TcpTransport final : public Transport {
 public:
  // create binds addr and starts serving. peers maps peer identities to their
  // addresses. control may be empty on an endpoint that takes no
  // administrative requests (the client hub).
  static std::expected<std::shared_ptr<TcpTransport>, std::string> create(
      std::string id, const std::string& addr, std::map<std::string, std::string> peers, ControlFunc control);

  ~TcpTransport() override;

  const std::string& id() const override { return id_; }
  void set_sink(Sink s) override;
  void send(const std::string& to, msg::EnvelopePtr env) override;
  void close() override;

  const std::string& addr() const { return addr_; }

 private:
  struct Sender {
    std::string addr;
    std::mutex mu;
    std::condition_variable cv;
    std::deque<std::vector<std::uint8_t>> queue;
    bool stopping = false;
    std::thread thread;
  };

  TcpTransport(std::string id, std::string addr, std::map<std::string, std::string> peers, ControlFunc control);

  void accept_loop();
  void serve(std::shared_ptr<common::Socket> conn);
  void sender_loop(Sender* s);

  std::string id_;
  std::string addr_;
  std::map<std::string, std::string> peers_;
  ControlFunc control_;

  std::mutex sink_mu_;
  Sink sink_;

  std::atomic<bool> stopping_{false};
  common::Socket listener_;
  std::thread accept_thread_;

  std::mutex out_mu_;
  std::map<std::string, std::unique_ptr<Sender>> out_;

  std::mutex conn_mu_;
  std::vector<std::shared_ptr<common::Socket>> conns_;
  std::vector<std::thread> conn_threads_;

  std::once_flag closed_;
};

// ControlClient is the driver's synchronous request/response channel to one
// replica. It reconnects on demand, so a replica that comes back is reachable
// again without restarting the driver.
class ControlClient {
 public:
  explicit ControlClient(std::string addr) : addr_(std::move(addr)) {}
  std::expected<msg::ControlResp, std::string> call(const msg::ControlReq& req, int timeout_ms = 5000);
  void close();

 private:
  std::string addr_;
  common::Socket conn_;
};

}  // namespace transport
