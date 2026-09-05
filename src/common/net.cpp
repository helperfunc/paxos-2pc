#include "common/net.hpp"

#include <cstring>
#include <format>
#include <mutex>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

namespace pb::net {
namespace {

#ifdef _WIN32
using SockLen = int;
int last_error() { return WSAGetLastError(); }
void close_raw(RawSocket s) { ::closesocket(static_cast<SOCKET>(s)); }
SOCKET native(RawSocket s) { return static_cast<SOCKET>(s); }
#else
using SockLen = socklen_t;
int last_error() { return errno; }
void close_raw(RawSocket s) { ::close(s); }
int native(RawSocket s) { return s; }
#endif

std::string err_text(const char* what) { return std::format("{}: error {}", what, last_error()); }

void set_nodelay(RawSocket s) {
    int one = 1;
    ::setsockopt(native(s), IPPROTO_TCP, TCP_NODELAY, reinterpret_cast<const char*>(&one),
                 static_cast<SockLen>(sizeof(one)));
}

bool set_blocking(RawSocket s, bool blocking) {
#ifdef _WIN32
    u_long mode = blocking ? 0u : 1u;
    return ::ioctlsocket(native(s), static_cast<long>(FIONBIO), &mode) == 0;
#else
    int flags = ::fcntl(s, F_GETFL, 0);
    if (flags < 0) return false;
    flags = blocking ? (flags & ~O_NONBLOCK) : (flags | O_NONBLOCK);
    return ::fcntl(s, F_SETFL, flags) == 0;
#endif
}

}  // namespace

void startup() {
#ifdef _WIN32
    static std::once_flag once;
    std::call_once(once, [] {
        WSADATA data{};
        ::WSAStartup(MAKEWORD(2, 2), &data);
    });
#endif
}

Socket& Socket::operator=(Socket&& o) noexcept {
    if (this != &o) {
        close();
        fd_ = o.fd_;
        o.fd_ = kInvalidSocket;
    }
    return *this;
}

Socket::~Socket() { close(); }

RawSocket Socket::release() {
    RawSocket s = fd_;
    fd_ = kInvalidSocket;
    return s;
}

void Socket::close() {
    if (fd_ != kInvalidSocket) {
        close_raw(fd_);
        fd_ = kInvalidSocket;
    }
}

void Socket::shutdown_both() {
    if (fd_ == kInvalidSocket) return;
#ifdef _WIN32
    ::shutdown(native(fd_), SD_BOTH);
#else
    ::shutdown(fd_, SHUT_RDWR);
#endif
}

std::string Address::str() const { return std::format("{}:{}", host, port); }

std::expected<Address, std::string> parse_address(const std::string& hostport) {
    const auto colon = hostport.rfind(':');
    if (colon == std::string::npos || colon + 1 >= hostport.size()) {
        return std::unexpected(std::format("bad address {:?}, want host:port", hostport));
    }
    Address a;
    a.host = hostport.substr(0, colon);
    if (a.host.empty()) a.host = "127.0.0.1";
    const std::string port = hostport.substr(colon + 1);
    unsigned long v = 0;
    try {
        v = std::stoul(port);
    } catch (...) {
        return std::unexpected(std::format("bad port {:?}", port));
    }
    if (v == 0 || v > 65535) return std::unexpected(std::format("bad port {:?}", port));
    a.port = static_cast<std::uint16_t>(v);
    return a;
}

namespace {

std::expected<sockaddr_in, std::string> sockaddr_for(const Address& a) {
    sockaddr_in sa{};
    sa.sin_family = AF_INET;
    sa.sin_port = ::htons(a.port);
    if (::inet_pton(AF_INET, a.host.c_str(), &sa.sin_addr) != 1) {
        return std::unexpected(std::format("bad host {:?}", a.host));
    }
    return sa;
}

}  // namespace

std::expected<Socket, std::string> listen_tcp(const Address& addr) {
    startup();
    auto sa = sockaddr_for(addr);
    if (!sa) return std::unexpected(sa.error());
    RawSocket s = static_cast<RawSocket>(::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP));
    if (s == kInvalidSocket) return std::unexpected(err_text("socket"));
    Socket sock(s);
    int one = 1;
    ::setsockopt(native(s), SOL_SOCKET, SO_REUSEADDR, reinterpret_cast<const char*>(&one),
                 static_cast<SockLen>(sizeof(one)));
    if (::bind(native(s), reinterpret_cast<const sockaddr*>(&*sa), static_cast<SockLen>(sizeof(*sa))) != 0) {
        return std::unexpected(err_text("bind"));
    }
    if (::listen(native(s), 64) != 0) return std::unexpected(err_text("listen"));
    return sock;
}

std::expected<Socket, std::string> accept(const Socket& listener) {
    RawSocket s = static_cast<RawSocket>(::accept(native(listener.get()), nullptr, nullptr));
    if (s == kInvalidSocket) return std::unexpected(err_text("accept"));
    set_nodelay(s);
    return Socket(s);
}

std::expected<Socket, std::string> dial_tcp(const Address& addr, std::chrono::milliseconds timeout) {
    startup();
    auto sa = sockaddr_for(addr);
    if (!sa) return std::unexpected(sa.error());
    RawSocket s = static_cast<RawSocket>(::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP));
    if (s == kInvalidSocket) return std::unexpected(err_text("socket"));
    Socket sock(s);
    if (!set_blocking(s, false)) return std::unexpected(err_text("nonblocking"));
    const int rc =
        ::connect(native(s), reinterpret_cast<const sockaddr*>(&*sa), static_cast<SockLen>(sizeof(*sa)));
    if (rc != 0) {
#ifdef _WIN32
        const bool pending = last_error() == WSAEWOULDBLOCK;
#else
        const bool pending = last_error() == EINPROGRESS;
#endif
        if (!pending) return std::unexpected(err_text("connect"));
        fd_set wr;
        FD_ZERO(&wr);
        FD_SET(native(s), &wr);
        timeval tv{};
        tv.tv_sec = static_cast<decltype(tv.tv_sec)>(timeout.count() / 1000);
        tv.tv_usec = static_cast<decltype(tv.tv_usec)>((timeout.count() % 1000) * 1000);
        const int n = ::select(static_cast<int>(native(s)) + 1, nullptr, &wr, nullptr, &tv);
        if (n <= 0) return std::unexpected("connect: timed out");
        int err = 0;
        SockLen len = static_cast<SockLen>(sizeof(err));
        ::getsockopt(native(s), SOL_SOCKET, SO_ERROR, reinterpret_cast<char*>(&err), &len);
        if (err != 0) return std::unexpected(std::format("connect: error {}", err));
    }
    if (!set_blocking(s, true)) return std::unexpected(err_text("blocking"));
    set_nodelay(s);
    return sock;
}

bool port_free(std::uint16_t port) {
    auto ln = listen_tcp(Address{"127.0.0.1", port});
    return ln.has_value();
}

bool write_all(const Socket& s, std::span<const std::byte> data) {
    std::size_t off = 0;
    while (off < data.size()) {
        const auto want = static_cast<int>(std::min<std::size_t>(data.size() - off, 1u << 20));
        const int n = ::send(native(s.get()), reinterpret_cast<const char*>(data.data() + off), want, 0);
        if (n <= 0) return false;
        off += static_cast<std::size_t>(n);
    }
    return true;
}

bool read_all(const Socket& s, std::span<std::byte> out) {
    std::size_t off = 0;
    while (off < out.size()) {
        const auto want = static_cast<int>(std::min<std::size_t>(out.size() - off, 1u << 20));
        const int n = ::recv(native(s.get()), reinterpret_cast<char*>(out.data() + off), want, 0);
        if (n <= 0) return false;
        off += static_cast<std::size_t>(n);
    }
    return true;
}

bool write_frame(const Socket& s, std::span<const std::byte> payload) {
    std::byte hdr[4];
    const auto n = static_cast<std::uint32_t>(payload.size());
    for (int i = 0; i < 4; ++i) hdr[i] = static_cast<std::byte>((n >> (8 * i)) & 0xFFu);
    std::vector<std::byte> frame;
    frame.reserve(payload.size() + 4);
    frame.insert(frame.end(), hdr, hdr + 4);
    frame.insert(frame.end(), payload.begin(), payload.end());
    return write_all(s, frame);
}

std::expected<std::vector<std::byte>, std::string> read_frame(const Socket& s) {
    std::byte hdr[4];
    if (!read_all(s, std::span<std::byte>(hdr, 4))) return std::unexpected("closed");
    std::uint32_t n = 0;
    for (int i = 0; i < 4; ++i) {
        n |= static_cast<std::uint32_t>(static_cast<std::uint8_t>(hdr[i])) << (8 * i);
    }
    if (n > kMaxFrame) return std::unexpected("frame too large");
    std::vector<std::byte> payload(n);
    if (n > 0 && !read_all(s, payload)) return std::unexpected("closed");
    return payload;
}

}  // namespace pb::net
