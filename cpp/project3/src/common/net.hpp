// A thin RAII wrapper over Winsock2 / BSD sockets.  Only what the transport
// needs: a loopback listener, a blocking connect with a timeout, and
// send-all / receive-exactly helpers.  Everything binds to 127.0.0.1 so the
// Windows firewall never prompts.
#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <string>

#ifdef _WIN32
#    include <winsock2.h>
#    include <ws2tcpip.h>
using socket_t = SOCKET;
inline constexpr socket_t kInvalidSocket = INVALID_SOCKET;
#else
#    include <arpa/inet.h>
#    include <cerrno>
#    include <fcntl.h>
#    include <netinet/in.h>
#    include <netinet/tcp.h>
#    include <sys/socket.h>
#    include <unistd.h>
using socket_t = int;
inline constexpr socket_t kInvalidSocket = -1;
#endif

namespace common::net {

// startup initialises the socket library once per process.
void startup();

// Socket owns a descriptor and closes it exactly once.
//
// The descriptor is atomic because one thread may be parked in recv on it
// while another closes the transport: on Windows a blocking recv is woken by
// closesocket, not by shutdown, so close() really has to run concurrently.
// The reader then sees either the closed handle (recv fails) or the invalid
// one (recv fails immediately), and gives up either way.
class Socket {
public:
    Socket() = default;
    explicit Socket(socket_t fd) : fd_(fd) {}
    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;
    Socket(Socket&& o) noexcept : fd_(o.fd_.exchange(kInvalidSocket)) {}
    Socket& operator=(Socket&& o) noexcept
    {
        if (this != &o) {
            close();
            fd_.store(o.fd_.exchange(kInvalidSocket));
        }
        return *this;
    }
    ~Socket() { close(); }

    bool valid() const { return fd_.load() != kInvalidSocket; }
    socket_t get() const { return fd_.load(); }
    socket_t release() { return fd_.exchange(kInvalidSocket); }
    void close();
    // shutdown_both wakes a peer parked in recv on a POSIX system; on Windows
    // close() is what actually unblocks it, so the transport does both.
    void shutdown_both();

private:
    std::atomic<socket_t> fd_{kInvalidSocket};
};

// listen_on binds a loopback listener; addr is "host:port".
std::expected<Socket, std::string> listen_on(const std::string& addr);

// accept_one blocks until a connection arrives or the listener is closed.
std::expected<Socket, std::string> accept_one(const Socket& listener);

// dial connects to "host:port"; it blocks for at most timeout_ms and returns
// an invalid Socket when the connection could not be made.  (It deliberately
// does not return std::expected: a failed dial is the normal case while a
// peer is down, and there is nothing useful to say about it.)
Socket dial(const std::string& addr, int timeout_ms);

// local_addr reports the address a socket is bound to.
std::string local_addr(const Socket& s);

// no_delay disables Nagle's algorithm; the protocol sends many small frames.
void no_delay(const Socket& s);

// send_all / recv_exact loop over partial transfers.
bool send_all(const Socket& s, const std::byte* data, std::size_t n);
bool recv_exact(const Socket& s, std::byte* data, std::size_t n);

// port_free reports whether a listener can be bound at addr right now.  The
// process smoke test uses it to skip cleanly when the ports are busy.
bool port_free(const std::string& addr);

} // namespace common::net
