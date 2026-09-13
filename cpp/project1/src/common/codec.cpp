#include "common/codec.hpp"

#include <cstring>

namespace pb {

void Writer::u8(std::uint8_t v) { buf_.push_back(static_cast<std::byte>(v)); }

void Writer::u32(std::uint32_t v) {
    for (int i = 0; i < 4; ++i) {
        buf_.push_back(static_cast<std::byte>((v >> (8 * i)) & 0xFFu));
    }
}

void Writer::u64(std::uint64_t v) {
    for (int i = 0; i < 8; ++i) {
        buf_.push_back(static_cast<std::byte>((v >> (8 * i)) & 0xFFu));
    }
}

void Writer::i32(std::int32_t v) { u32(static_cast<std::uint32_t>(v)); }

void Writer::i64(std::int64_t v) { u64(static_cast<std::uint64_t>(v)); }

void Writer::boolean(bool v) { u8(v ? 1u : 0u); }

void Writer::str(std::string_view s) {
    u32(static_cast<std::uint32_t>(s.size()));
    const auto* p = reinterpret_cast<const std::byte*>(s.data());
    buf_.insert(buf_.end(), p, p + s.size());
}

void Writer::count(std::size_t n) { u32(static_cast<std::uint32_t>(n)); }

bool Reader::need(std::size_t n) {
    if (!ok_ || buf_.size() - pos_ < n) {
        ok_ = false;
        return false;
    }
    return true;
}

std::uint8_t Reader::u8() {
    if (!need(1)) return 0;
    return static_cast<std::uint8_t>(buf_[pos_++]);
}

std::uint32_t Reader::u32() {
    if (!need(4)) return 0;
    std::uint32_t v = 0;
    for (int i = 0; i < 4; ++i) {
        v |= static_cast<std::uint32_t>(static_cast<std::uint8_t>(buf_[pos_ + static_cast<std::size_t>(i)]))
             << (8 * i);
    }
    pos_ += 4;
    return v;
}

std::uint64_t Reader::u64() {
    if (!need(8)) return 0;
    std::uint64_t v = 0;
    for (int i = 0; i < 8; ++i) {
        v |= static_cast<std::uint64_t>(static_cast<std::uint8_t>(buf_[pos_ + static_cast<std::size_t>(i)]))
             << (8 * i);
    }
    pos_ += 8;
    return v;
}

std::int32_t Reader::i32() { return static_cast<std::int32_t>(u32()); }

std::int64_t Reader::i64() { return static_cast<std::int64_t>(u64()); }

bool Reader::boolean() { return u8() != 0; }

std::string Reader::str() {
    const std::size_t n = count();
    if (!ok_ || !need(n)) return {};
    std::string s(n, '\0');
    if (n > 0) std::memcpy(s.data(), buf_.data() + pos_, n);
    pos_ += n;
    return s;
}

std::size_t Reader::count() {
    const std::uint32_t n = u32();
    if (!ok_) return 0;
    if (n > kMaxCount) {
        ok_ = false;
        return 0;
    }
    return static_cast<std::size_t>(n);
}

}  // namespace pb
