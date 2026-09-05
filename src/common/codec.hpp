// Hand-written binary codec: fixed-width little-endian integers,
// length-prefixed strings and vectors. Every message type in msg/ has an
// encode(Writer&) and a decode(Reader&); decoding is bounds-checked.
//
// Reader never throws and never reads out of bounds: a failed read sets the
// sticky failure flag and returns a zero value, so a decode function can be
// written as straight-line code and checked once at the end with ok().
#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace pb {

// Writer appends values to a byte buffer.
class Writer {
public:
    void u8(std::uint8_t v);
    void u32(std::uint32_t v);
    void u64(std::uint64_t v);
    void i32(std::int32_t v);
    void i64(std::int64_t v);
    void boolean(bool v);
    void str(std::string_view s);
    // Vector/array length prefix. Elements follow, written by the caller.
    void count(std::size_t n);

    [[nodiscard]] const std::vector<std::byte>& bytes() const { return buf_; }
    [[nodiscard]] std::vector<std::byte> take() { return std::move(buf_); }
    [[nodiscard]] std::size_t size() const { return buf_.size(); }

private:
    std::vector<std::byte> buf_;
};

// Reader consumes values from a byte span.
class Reader {
public:
    explicit Reader(std::span<const std::byte> b) : buf_(b) {}

    std::uint8_t u8();
    std::uint32_t u32();
    std::uint64_t u64();
    std::int32_t i32();
    std::int64_t i64();
    bool boolean();
    std::string str();
    // count() refuses absurd lengths so a corrupt frame cannot make the
    // decoder allocate gigabytes before it notices.
    std::size_t count();

    [[nodiscard]] bool ok() const { return ok_; }
    [[nodiscard]] std::size_t left() const { return buf_.size() - pos_; }
    void fail() { ok_ = false; }

private:
    bool need(std::size_t n);

    std::span<const std::byte> buf_;
    std::size_t pos_ = 0;
    bool ok_ = true;
};

// Largest length a length prefix may name. Frames are far smaller than this.
inline constexpr std::size_t kMaxCount = 1u << 24;

}  // namespace pb
