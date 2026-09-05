// Hand-written binary codec: fixed-width little-endian integers,
// length-prefixed strings and containers.  Every message struct encodes
// through Writer and decodes through Reader; decoding is bounds-checked and a
// truncated or malformed frame makes the Reader fail instead of reading past
// the end of the buffer.
#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace common {

class Writer {
public:
    void u8(std::uint8_t v) { buf_.push_back(static_cast<std::byte>(v)); }
    void boolean(bool v) { u8(v ? 1u : 0u); }

    void u32(std::uint32_t v)
    {
        for (int i = 0; i < 4; ++i) {
            u8(static_cast<std::uint8_t>((v >> (8 * i)) & 0xffu));
        }
    }

    void u64(std::uint64_t v)
    {
        for (int i = 0; i < 8; ++i) {
            u8(static_cast<std::uint8_t>((v >> (8 * i)) & 0xffu));
        }
    }

    void i32(std::int32_t v) { u32(static_cast<std::uint32_t>(v)); }
    void i64(std::int64_t v) { u64(static_cast<std::uint64_t>(v)); }
    void integer(int v) { i32(static_cast<std::int32_t>(v)); }

    void str(std::string_view s)
    {
        u32(static_cast<std::uint32_t>(s.size()));
        for (char c : s) {
            u8(static_cast<std::uint8_t>(c));
        }
    }

    const std::vector<std::byte>& bytes() const { return buf_; }
    std::vector<std::byte> take() { return std::move(buf_); }
    std::size_t size() const { return buf_.size(); }

private:
    std::vector<std::byte> buf_;
};

class Reader {
public:
    explicit Reader(std::span<const std::byte> data) : data_(data) {}

    bool ok() const { return ok_; }
    std::size_t left() const { return ok_ ? data_.size() - pos_ : 0; }

    std::uint8_t u8()
    {
        if (!have(1)) {
            return 0;
        }
        return static_cast<std::uint8_t>(data_[pos_++]);
    }

    bool boolean() { return u8() != 0; }

    std::uint32_t u32()
    {
        std::uint32_t v = 0;
        for (int i = 0; i < 4; ++i) {
            v |= static_cast<std::uint32_t>(u8()) << (8 * i);
        }
        return v;
    }

    std::uint64_t u64()
    {
        std::uint64_t v = 0;
        for (int i = 0; i < 8; ++i) {
            v |= static_cast<std::uint64_t>(u8()) << (8 * i);
        }
        return v;
    }

    std::int32_t i32() { return static_cast<std::int32_t>(u32()); }
    std::int64_t i64() { return static_cast<std::int64_t>(u64()); }
    int integer() { return static_cast<int>(i32()); }

    std::string str()
    {
        const std::uint32_t n = u32();
        if (!ok_ || !have(n)) {
            return {};
        }
        std::string out(n, '\0');
        for (std::uint32_t i = 0; i < n; ++i) {
            out[i] = static_cast<char>(static_cast<std::uint8_t>(data_[pos_ + i]));
        }
        pos_ += n;
        return out;
    }

    // count reads a container length and rejects absurd values early so a
    // corrupt frame cannot make the decoder allocate gigabytes.
    std::uint32_t count(std::uint32_t limit = 1u << 22)
    {
        const std::uint32_t n = u32();
        if (n > limit) {
            ok_ = false;
            return 0;
        }
        return n;
    }

    void fail() { ok_ = false; }

private:
    bool have(std::size_t n)
    {
        if (!ok_ || pos_ + n > data_.size()) {
            ok_ = false;
            return false;
        }
        return true;
    }

    std::span<const std::byte> data_;
    std::size_t pos_ = 0;
    bool ok_ = true;
};

} // namespace common
