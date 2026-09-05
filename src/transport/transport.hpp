// Transport moves envelopes between endpoints.
//
// Two implementations exist: MemTransport (in-process, used by the integration
// tests so that seven replicas and the client hub can be driven inside one
// process) and TcpTransport (the real seven-process deployment). A transport
// never runs protocol code itself: it hands an inbound envelope to the sink,
// which posts it into the owning state machine's event loop.
#pragma once

#include <functional>
#include <memory>
#include <string>

#include "msg/control.hpp"
#include "msg/msg.hpp"

namespace transport {

// Sink consumes one delivered envelope.
using Sink = std::function<void(msg::EnvelopePtr)>;

// ControlFunc answers one administrative request.
using ControlFunc = std::function<msg::ControlResp(const msg::ControlReq&)>;

class Transport {
 public:
  virtual ~Transport() = default;

  virtual const std::string& id() const = 0;

  // set_sink installs the callback invoked for each inbound envelope.
  virtual void set_sink(Sink s) = 0;

  // send delivers env to the named endpoint. It never blocks and never fails
  // visibly: an unreachable peer simply drops the message, which is the
  // behaviour of the unreliable network the protocol assumes.
  virtual void send(const std::string& to, msg::EnvelopePtr env) = 0;

  virtual void close() = 0;
};

using TransportPtr = std::shared_ptr<Transport>;

}  // namespace transport
