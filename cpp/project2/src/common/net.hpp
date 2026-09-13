// A thin RAII wrapper over Winsock2 / BSD sockets, plus the length-prefixed
// framing every connection speaks.
//
// Everything binds to 127.0.0.1 only, so no run ever triggers a firewall
// prompt. Sockets are created non-inheritable so that the replica processes the
// driver spawns cannot accidentally hold the driver's listening port open.
#pragma once

#include <cstdint>
#include <expected>
#include <span>
#include <string>
#include <vector>

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

namespace common {

#ifdef _WIN32
using SocketHandle = SOCKET;
inline constexpr SocketHandle kInvalidSocket = INVALID_SOCKET;
#else
using SocketHandle = int;
inline constexpr SocketHandle kInvalidSocket = -1;
#endif

// The largest frame the reader will accept. Certificates and new-view messages
// are the biggest things on the wire and stay far below this; the cap is what
// stops a corrupt length prefix from turning into a huge allocation.
inline constexpr std::uint32_t kMaxFrame = 16u * 1024u * 1024u;

// net_startup initialises Winsock exactly once. Every entry point calls it.
void net_startup();

// last_net_error renders the platform's last socket error.
std::string last_net_error();

// Socket owns a socket handle.
class Socket {
 public:
  Socket() = default;
  explicit Socket(SocketHandle h) : h_(h) {}
  ~Socket() { close(); }
  Socket(const Socket&) = delete;
  Socket& operator=(const Socket&) = delete;
  Socket(Socket&& o) noexcept : h_(o.h_) { o.h_ = kInvalidSocket; }
  Socket& operator=(Socket&& o) noexcept;

  bool valid() const { return h_ != kInvalidSocket; }
  SocketHandle get() const { return h_; }
  SocketHandle release() {
    SocketHandle h = h_;
    h_ = kInvalidSocket;
    return h;
  }
  void close();
  // shutdown_both unblocks a reader parked in recv.
  void shutdown_both();

 private:
  SocketHandle h_ = kInvalidSocket;
};

// listen_on binds addr ("127.0.0.1:9401") and starts listening.
std::expected<Socket, std::string> listen_on(const std::string& addr);

// accept_one blocks until a connection arrives.
std::expected<Socket, std::string> accept_one(const Socket& listener);

// dial connects to addr with a timeout in milliseconds.
std::expected<Socket, std::string> dial(const std::string& addr, int timeout_ms);

// port_free reports whether addr can be bound right now. The process smoke
// tests use it to skip cleanly when another run holds the ports.
bool port_free(const std::string& addr);

// write_frame writes a uint32 little-endian length followed by the payload.
bool write_frame(const Socket& s, std::span<const std::uint8_t> payload);

// read_frame reads one frame. It returns an empty optional-like error string on
// a clean end of stream.
std::expected<std::vector<std::uint8_t>, std::string> read_frame(const Socket& s);

}  // namespace common
