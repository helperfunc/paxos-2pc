#include "common/net.hpp"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <format>
#include <mutex>
#include <utility>

#ifndef _WIN32
#include <fcntl.h>
#endif

namespace common {
namespace {

std::pair<std::string, std::uint16_t> split_addr(const std::string& addr) {
  const auto colon = addr.rfind(':');
  if (colon == std::string::npos) return {addr, 0};
  const std::string host = addr.substr(0, colon);
  const std::string port = addr.substr(colon + 1);
  return {host, static_cast<std::uint16_t>(std::stoi(port))};
}

bool fill_sockaddr(const std::string& addr, sockaddr_in& sa) {
  const auto [host, port] = split_addr(addr);
  std::memset(&sa, 0, sizeof(sa));
  sa.sin_family = AF_INET;
  sa.sin_port = htons(port);
  const std::string h = host.empty() ? std::string("127.0.0.1") : host;
  return inet_pton(AF_INET, h.c_str(), &sa.sin_addr) == 1;
}

Socket make_tcp_socket() {
#ifdef _WIN32
  const SocketHandle h = WSASocketW(AF_INET, SOCK_STREAM, IPPROTO_TCP, nullptr, 0,
                                    WSA_FLAG_OVERLAPPED | WSA_FLAG_NO_HANDLE_INHERIT);
#else
  const SocketHandle h = ::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
#endif
  Socket s(h);
  if (s.valid()) {
    int one = 1;
    ::setsockopt(s.get(), IPPROTO_TCP, TCP_NODELAY, reinterpret_cast<const char*>(&one), sizeof(one));
  }
  return s;
}

bool send_all(const Socket& s, const std::uint8_t* p, std::size_t n) {
  std::size_t sent = 0;
  while (sent < n) {
    const auto want = static_cast<int>(std::min<std::size_t>(n - sent, 1u << 20));
    const int got = ::send(s.get(), reinterpret_cast<const char*>(p + sent), want, 0);
    if (got <= 0) return false;
    sent += static_cast<std::size_t>(got);
  }
  return true;
}

bool recv_all(const Socket& s, std::uint8_t* p, std::size_t n) {
  std::size_t got = 0;
  while (got < n) {
    const auto want = static_cast<int>(std::min<std::size_t>(n - got, 1u << 20));
    const int r = ::recv(s.get(), reinterpret_cast<char*>(p + got), want, 0);
    if (r <= 0) return false;
    got += static_cast<std::size_t>(r);
  }
  return true;
}

}  // namespace

void net_startup() {
#ifdef _WIN32
  static std::once_flag once;
  std::call_once(once, [] {
    WSADATA data{};
    WSAStartup(MAKEWORD(2, 2), &data);
  });
#endif
}

std::string last_net_error() {
#ifdef _WIN32
  return std::format("winsock error {}", WSAGetLastError());
#else
  return std::string(std::strerror(errno));
#endif
}

Socket& Socket::operator=(Socket&& o) noexcept {
  if (this != &o) {
    close();
    h_ = o.h_;
    o.h_ = kInvalidSocket;
  }
  return *this;
}

void Socket::close() {
  if (h_ == kInvalidSocket) return;
#ifdef _WIN32
  ::closesocket(h_);
#else
  ::close(h_);
#endif
  h_ = kInvalidSocket;
}

void Socket::shutdown_both() {
  if (h_ == kInvalidSocket) return;
#ifdef _WIN32
  ::shutdown(h_, SD_BOTH);
#else
  ::shutdown(h_, SHUT_RDWR);
#endif
}

std::expected<Socket, std::string> listen_on(const std::string& addr) {
  net_startup();
  sockaddr_in sa{};
  if (!fill_sockaddr(addr, sa)) return std::unexpected(std::format("cannot parse address {}", addr));
  Socket s = make_tcp_socket();
  if (!s.valid()) return std::unexpected(last_net_error());
  int one = 1;
  ::setsockopt(s.get(), SOL_SOCKET, SO_REUSEADDR, reinterpret_cast<const char*>(&one), sizeof(one));
  if (::bind(s.get(), reinterpret_cast<sockaddr*>(&sa), sizeof(sa)) != 0)
    return std::unexpected(std::format("binding {}: {}", addr, last_net_error()));
  if (::listen(s.get(), 64) != 0) return std::unexpected(std::format("listening on {}: {}", addr, last_net_error()));
  return s;
}

std::expected<Socket, std::string> accept_one(const Socket& listener) {
  const SocketHandle h = ::accept(listener.get(), nullptr, nullptr);
  Socket s(h);
  if (!s.valid()) return std::unexpected(last_net_error());
  int one = 1;
  ::setsockopt(s.get(), IPPROTO_TCP, TCP_NODELAY, reinterpret_cast<const char*>(&one), sizeof(one));
#ifdef _WIN32
  SetHandleInformation(reinterpret_cast<HANDLE>(s.get()), HANDLE_FLAG_INHERIT, 0);
#endif
  return s;
}

std::expected<Socket, std::string> dial(const std::string& addr, int timeout_ms) {
  net_startup();
  sockaddr_in sa{};
  if (!fill_sockaddr(addr, sa)) return std::unexpected(std::format("cannot parse address {}", addr));
  Socket s = make_tcp_socket();
  if (!s.valid()) return std::unexpected(last_net_error());

  // Connect with a timeout: switch to non-blocking, connect, select, switch
  // back. Loopback connects are instant when the peer is up, so this only ever
  // matters while the replicas are still starting.
#ifdef _WIN32
  u_long nb = 1;
  ::ioctlsocket(s.get(), static_cast<long>(FIONBIO), &nb);
#else
  const int flags = ::fcntl(s.get(), F_GETFL, 0);
  ::fcntl(s.get(), F_SETFL, flags | O_NONBLOCK);
#endif
  const int rc = ::connect(s.get(), reinterpret_cast<sockaddr*>(&sa), sizeof(sa));
  bool connected = rc == 0;
  if (!connected) {
    fd_set wf;
    FD_ZERO(&wf);
    FD_SET(s.get(), &wf);
    timeval tv{};
    tv.tv_sec = timeout_ms / 1000;
    tv.tv_usec = (timeout_ms % 1000) * 1000;
    const int sel = ::select(static_cast<int>(s.get()) + 1, nullptr, &wf, nullptr, &tv);
    if (sel > 0) {
      int err = 0;
      auto len = static_cast<socklen_t>(sizeof(err));
      ::getsockopt(s.get(), SOL_SOCKET, SO_ERROR, reinterpret_cast<char*>(&err), &len);
      connected = err == 0;
    }
  }
#ifdef _WIN32
  nb = 0;
  ::ioctlsocket(s.get(), static_cast<long>(FIONBIO), &nb);
#else
  ::fcntl(s.get(), F_SETFL, flags);
#endif
  if (!connected) return std::unexpected(std::format("connecting to {}: {}", addr, last_net_error()));
  return s;
}

bool port_free(const std::string& addr) {
  auto s = listen_on(addr);
  return s.has_value();
}

bool write_frame(const Socket& s, std::span<const std::uint8_t> payload) {
  const auto n = static_cast<std::uint32_t>(payload.size());
  std::uint8_t hdr[4];
  for (int k = 0; k < 4; ++k) hdr[k] = static_cast<std::uint8_t>((n >> (8 * k)) & 0xFFu);
  if (!send_all(s, hdr, sizeof(hdr))) return false;
  if (payload.empty()) return true;
  return send_all(s, payload.data(), payload.size());
}

std::expected<std::vector<std::uint8_t>, std::string> read_frame(const Socket& s) {
  std::uint8_t hdr[4];
  if (!recv_all(s, hdr, sizeof(hdr))) return std::unexpected(std::string("end of stream"));
  std::uint32_t n = 0;
  for (int k = 0; k < 4; ++k) n |= static_cast<std::uint32_t>(hdr[k]) << (8 * k);
  if (n > kMaxFrame) return std::unexpected(std::format("frame of {} bytes is too large", n));
  std::vector<std::uint8_t> out(n);
  if (n > 0 && !recv_all(s, out.data(), out.size())) return std::unexpected(std::string("end of stream"));
  return out;
}

}  // namespace common
