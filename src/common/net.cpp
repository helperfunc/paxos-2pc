#include "common/net.hpp"

#include <cstring>
#include <mutex>

namespace common::net {
namespace {

std::pair<std::string, std::uint16_t> split_addr(const std::string& addr)
{
    const auto colon = addr.rfind(':');
    if (colon == std::string::npos) {
        return {addr, 0};
    }
    const std::string host = addr.substr(0, colon);
    const std::string port = addr.substr(colon + 1);
    std::uint16_t p = 0;
    for (char c : port) {
        if (c < '0' || c > '9') {
            return {host, 0};
        }
        p = static_cast<std::uint16_t>(p * 10 + (c - '0'));
    }
    return {host, p};
}

sockaddr_in make_sockaddr(const std::string& host, std::uint16_t port)
{
    sockaddr_in sa{};
    sa.sin_family = AF_INET;
    sa.sin_port = htons(port);
    const std::string h = host.empty() ? std::string("127.0.0.1") : host;
    if (inet_pton(AF_INET, h.c_str(), &sa.sin_addr) != 1) {
        sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    }
    return sa;
}

int last_error()
{
#ifdef _WIN32
    return WSAGetLastError();
#else
    return errno;
#endif
}

} // namespace

void startup()
{
#ifdef _WIN32
    static std::once_flag once;
    std::call_once(once, [] {
        WSADATA data{};
        WSAStartup(MAKEWORD(2, 2), &data);
    });
#endif
}

void Socket::close()
{
    const socket_t fd = fd_.exchange(kInvalidSocket);
    if (fd == kInvalidSocket) {
        return;
    }
#ifdef _WIN32
    ::closesocket(fd);
#else
    ::close(fd);
#endif
}

void Socket::shutdown_both()
{
    const socket_t fd = fd_.load();
    if (fd == kInvalidSocket) {
        return;
    }
#ifdef _WIN32
    ::shutdown(fd, SD_BOTH);
#else
    ::shutdown(fd, SHUT_RDWR);
#endif
}

std::expected<Socket, std::string> listen_on(const std::string& addr)
{
    startup();
    const auto [host, port] = split_addr(addr);
    Socket s(::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP));
    if (!s.valid()) {
        return std::unexpected("net: socket() failed (" + std::to_string(last_error()) + ")");
    }
    int on = 1;
    ::setsockopt(s.get(), SOL_SOCKET, SO_REUSEADDR, reinterpret_cast<const char*>(&on), sizeof(on));
    sockaddr_in sa = make_sockaddr(host, port);
    if (::bind(s.get(), reinterpret_cast<sockaddr*>(&sa), sizeof(sa)) != 0) {
        return std::unexpected("net: bind " + addr + " failed (" + std::to_string(last_error()) + ")");
    }
    if (::listen(s.get(), 64) != 0) {
        return std::unexpected("net: listen " + addr + " failed (" + std::to_string(last_error()) + ")");
    }
    return s;
}

std::expected<Socket, std::string> accept_one(const Socket& listener)
{
    socket_t c = ::accept(listener.get(), nullptr, nullptr);
    if (c == kInvalidSocket) {
        return std::unexpected("net: accept failed");
    }
    return Socket(c);
}

Socket dial(const std::string& addr, int timeout_ms)
{
    startup();
    const auto [host, port] = split_addr(addr);
    Socket s(::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP));
    if (!s.valid()) {
        return {};
    }
    sockaddr_in sa = make_sockaddr(host, port);

    // Non-blocking connect with a select() timeout, then back to blocking.
#ifdef _WIN32
    u_long nb = 1;
    ::ioctlsocket(s.get(), static_cast<long>(FIONBIO), &nb);
#else
    const int flags = ::fcntl(s.get(), F_GETFL, 0);
    ::fcntl(s.get(), F_SETFL, flags | O_NONBLOCK);
#endif
    const int rc = ::connect(s.get(), reinterpret_cast<sockaddr*>(&sa), sizeof(sa));
    if (rc != 0) {
        fd_set wr;
        FD_ZERO(&wr);
        FD_SET(s.get(), &wr);
        timeval tv{};
        tv.tv_sec = timeout_ms / 1000;
        tv.tv_usec = (timeout_ms % 1000) * 1000;
        const int n = ::select(static_cast<int>(s.get()) + 1, nullptr, &wr, nullptr, &tv);
        if (n <= 0) {
            return {};
        }
        int err = 0;
        socklen_t len = sizeof(err);
        ::getsockopt(s.get(), SOL_SOCKET, SO_ERROR, reinterpret_cast<char*>(&err), &len);
        if (err != 0) {
            return {};
        }
    }
#ifdef _WIN32
    nb = 0;
    ::ioctlsocket(s.get(), static_cast<long>(FIONBIO), &nb);
#else
    ::fcntl(s.get(), F_SETFL, flags);
#endif
    no_delay(s);
    return s;
}

std::string local_addr(const Socket& s)
{
    sockaddr_in sa{};
    socklen_t len = sizeof(sa);
    if (::getsockname(s.get(), reinterpret_cast<sockaddr*>(&sa), &len) != 0) {
        return {};
    }
    char buf[INET_ADDRSTRLEN] = {};
    inet_ntop(AF_INET, &sa.sin_addr, buf, sizeof(buf));
    return std::string(buf) + ":" + std::to_string(ntohs(sa.sin_port));
}

void no_delay(const Socket& s)
{
    int on = 1;
    ::setsockopt(s.get(), IPPROTO_TCP, TCP_NODELAY, reinterpret_cast<const char*>(&on), sizeof(on));
}

bool send_all(const Socket& s, const std::byte* data, std::size_t n)
{
    std::size_t sent = 0;
    while (sent < n) {
        const auto chunk = static_cast<int>(n - sent > 1 << 20 ? 1 << 20 : n - sent);
        const int w = ::send(s.get(), reinterpret_cast<const char*>(data + sent), chunk, 0);
        if (w <= 0) {
            return false;
        }
        sent += static_cast<std::size_t>(w);
    }
    return true;
}

bool recv_exact(const Socket& s, std::byte* data, std::size_t n)
{
    std::size_t got = 0;
    while (got < n) {
        const auto chunk = static_cast<int>(n - got > 1 << 20 ? 1 << 20 : n - got);
        const int r = ::recv(s.get(), reinterpret_cast<char*>(data + got), chunk, 0);
        if (r <= 0) {
            return false;
        }
        got += static_cast<std::size_t>(r);
    }
    return true;
}

bool port_free(const std::string& addr)
{
    auto s = listen_on(addr);
    return s.has_value();
}

} // namespace common::net
