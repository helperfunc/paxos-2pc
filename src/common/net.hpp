// A thin RAII wrapper over Winsock2 / BSD sockets, plus the length-prefixed
// framing every connection in this project speaks:
//
//     uint32 little-endian length | payload
//
// Only loopback addresses are ever bound, so running the project never raises
// a Windows firewall prompt.
#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <span>
#include <string>
#include <vector>

namespace pb::net {

#ifdef _WIN32
using RawSocket = std::uintptr_t;
inline constexpr RawSocket kInvalidSocket = static_cast<RawSocket>(~0ull);
#else
using RawSocket = int;
inline constexpr RawSocket kInvalidSocket = -1;
#endif

// startup initialises Winsock once per process. It is a no-op elsewhere.
void startup();

// Socket owns a file descriptor and closes it on destruction.
class Socket {
public:
    Socket() = default;
    explicit Socket(RawSocket s) : fd_(s) {}
    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;
    Socket(Socket&& o) noexcept : fd_(o.fd_) { o.fd_ = kInvalidSocket; }
    Socket& operator=(Socket&& o) noexcept;
    ~Socket();

    [[nodiscard]] bool valid() const { return fd_ != kInvalidSocket; }
    [[nodiscard]] RawSocket get() const { return fd_; }
    RawSocket release();
    void close();
    // shutdown_both unblocks a peer thread parked in recv().
    void shutdown_both();

private:
    RawSocket fd_ = kInvalidSocket;
};

// Address is a parsed "host:port" pair.
struct Address {
    std::string host;
    std::uint16_t port = 0;
    [[nodiscard]] std::string str() const;
};

std::expected<Address, std::string> parse_address(const std::string& hostport);

std::expected<Socket, std::string> listen_tcp(const Address& addr);
std::expected<Socket, std::string> accept(const Socket& listener);
std::expected<Socket, std::string> dial_tcp(const Address& addr, std::chrono::milliseconds timeout);

// port_free reports whether a TCP port on 127.0.0.1 can be bound right now.
bool port_free(std::uint16_t port);

bool write_all(const Socket& s, std::span<const std::byte> data);
bool read_all(const Socket& s, std::span<std::byte> out);

bool write_frame(const Socket& s, std::span<const std::byte> payload);
// read_frame returns an empty optional-like error string on a clean close.
std::expected<std::vector<std::byte>, std::string> read_frame(const Socket& s);

// Largest frame accepted, so a corrupt length cannot trigger a huge allocation.
inline constexpr std::uint32_t kMaxFrame = 16u * 1024u * 1024u;

}  // namespace pb::net
