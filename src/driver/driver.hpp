// The driver runs test sets against the deployment and implements the
// interactive functions the project requires: PrintBalance, PrintDB,
// PrintView, Performance, PrintReshard and the benchmark.
#pragma once

#include <chrono>
#include <cstdint>
#include <expected>
#include <functional>
#include <map>
#include <memory>
#include <ostream>
#include <string>
#include <vector>

#include "client/client.hpp"
#include "msg/msg.hpp"
#include "reshard/reshard.hpp"
#include "testcase/testcase.hpp"

namespace driver {

// BasePort is the first TCP port used by node n1; node ni listens on
// BasePort + i - 1.  The client listens on ClientPort.  These are distinct
// from the ports of the Go binaries and of the other two C++ ports, so every
// project can run at the same time on this machine.
inline constexpr int kBasePort = 9501;
inline constexpr int kClientPort = 9500;
inline constexpr const char* kHost = "127.0.0.1";

// addrs builds the endpoint directory for a deployment of n nodes.
std::map<std::string, std::string> addrs(int nodes);

struct Options {
    client::Client* cl = nullptr;
    std::ostream* out = nullptr;
    int window = 16; // maximum number of transactions in flight
    bool serial = false;
    bool verbose = false;
};

// SetResult records what happened while a test set ran.
struct SetResult {
    testcase::Set set;
    std::vector<client::Result> results;
    std::vector<std::string> events; // one report line per F/R command, in CSV order
    client::Duration wall{};
    client::Stats stats;
};

struct BenchParams {
    int n = 3000;
    int read_pct = 0;
    int cross_pct = 0;
    double skew = 0;
    int window = 64;
    std::int64_t seed = 0;
};

class Driver {
public:
    explicit Driver(Options o);

    // wait_ready blocks until every node answers an administrative ping.
    std::expected<void, std::string> wait_ready(client::Duration timeout);

    // flush resets the entire system state before every set.
    std::expected<void, std::string> flush(const std::map<std::string, bool>& live);

    // run_set executes one test set: flush, then each segment of transactions
    // in turn, applying the F and R commands between segments.
    std::expected<SetResult, std::string> run_set(const testcase::Set& s);

    void print_balance(int id);
    void print_db();
    void print_view();
    void performance();
    void print_reshard(int last);
    void benchmark(BenchParams p);
    bool verify();
    void status();

    // move carries out the physical relocation of items between clusters.
    std::expected<void, std::string> move(const std::vector<reshard::Move>& moves);

    // interactive runs the prompt loop, or every selected set in auto mode.
    void interactive(const std::vector<testcase::Set>& sets, bool auto_mode, std::istream& in);

    void set_output(std::ostream* out) { out_ = out; }
    std::ostream& out() { return *out_; }

private:
    void print(const std::string& s);
    std::vector<std::string> nodes() const;
    std::vector<client::Result> run_segment(const std::vector<testcase::Cmd>& cmds);
    std::string apply_control(const testcase::Cmd& c);
    void report_set(const SetResult& r);
    void settle(client::Duration timeout);
    std::pair<std::int64_t, std::map<int, std::int64_t>> cluster_totals();
    void warm_leaders();

    client::Client* cl_ = nullptr;
    std::ostream* out_ = nullptr;
    int win_ = 16;
    bool verbose_ = false;
    msg::Config cfg_;
    int epoch_ = 0;
    std::unique_ptr<SetResult> last_;
};

// parse_bench parses the argument list of the interactive `bench` command.
std::expected<BenchParams, std::string> parse_bench(const std::vector<std::string>& args);

} // namespace driver
