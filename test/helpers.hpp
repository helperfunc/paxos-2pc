// Shared test helpers: a scratch directory per test and the fast timer set
// the in-process integration tests run with.
#pragma once

#include <atomic>
#include <chrono>
#include <filesystem>
#include <string>

#include "node/node.hpp"

namespace test {

// TempDir creates a unique directory under the system temp directory and
// removes it again when it goes out of scope.
class TempDir {
public:
    TempDir()
    {
        static std::atomic<int> counter{0};
        const auto now = std::chrono::steady_clock::now().time_since_epoch().count();
        path_ = std::filesystem::temp_directory_path()
                / ("shardbank_cpp_" + std::to_string(now) + "_" + std::to_string(++counter));
        std::error_code ec;
        std::filesystem::create_directories(path_, ec);
    }
    TempDir(const TempDir&) = delete;
    TempDir& operator=(const TempDir&) = delete;
    ~TempDir()
    {
        std::error_code ec;
        std::filesystem::remove_all(path_, ec);
    }

    std::string str() const { return path_.string(); }

private:
    std::filesystem::path path_;
};

// fast_timers shortens every protocol timeout so a whole test file can be run
// in a few seconds; the ratios between the timers are the ones the deployment
// uses.
inline node::Timers fast_timers()
{
    node::Timers t;
    t.tick = std::chrono::milliseconds(5);
    t.election = std::chrono::milliseconds(150);
    t.elect_delay = std::chrono::milliseconds(20);
    t.heartbeat = std::chrono::milliseconds(30);
    t.retransmit = std::chrono::milliseconds(100);
    t.prepared = std::chrono::milliseconds(700);
    t.resend = std::chrono::milliseconds(200);
    t.read_wait = std::chrono::milliseconds(300);
    t.inquire_wait = std::chrono::milliseconds(1000);
    return t;
}

// data_file resolves a path inside the repository's tests/ directory.
inline std::string data_file(const std::string& name)
{
    return (std::filesystem::path(SHARDBANK_SOURCE_DIR) / "tests" / name).string();
}

} // namespace test
