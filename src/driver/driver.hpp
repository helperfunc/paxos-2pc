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

    // consistency is the level given to a command whose CSV row names none.
    // Empty means msg::kUnspecified -- the specification's own behaviour,
    // which is what every supplied test file gets.
    std::string consistency;

    // summary shortens the report --auto writes after a set to the outcome of
    // every row, the balances it changed and the invariant check.  It says
    // nothing about the prompt, which prints a section when asked for it.
    bool summary = false;
};

// SetResult records what happened while a test set ran.
struct SetResult {
    testcase::Set set;
    std::vector<client::Result> results;
    std::vector<std::string> events; // one report line per F/R command, in CSV order
    client::Duration wall{};
    client::Stats stats;

    // note is the "locks still held" line the set ended on, without its
    // newline, or empty when every lock was released in time.
    std::string note;

    // final holds, per transaction id, the outcome the leader ended up
    // recording for an eventual-consistency write the client only saw
    // "accepted" for.
    std::map<std::string, std::string> final;
};

// Sections selects the parts of a set's report the driver prints.  Every
// section is on by default, which is what --auto prints after a set and what
// the prompt's `printall` gives back for the last one; the named combinations
// below turn sections off.
struct Sections {
    bool header = true;    // the "=== set N ===" heading and the live-node line
    bool results = true;   // one line per row of the set, and its wall time
    bool db = true;        // PrintDB
    bool view = true;      // PrintView
    bool perf = true;      // Performance
    bool invariant = true; // the invariant check

    // all is the whole report: --auto and `printall`.
    static Sections all() { return Sections{}; }

    // summary is --auto --summary: the outcome of every row, the balances it
    // changed and the invariant check, without the per-node protocol dumps.
    static Sections summary()
    {
        Sections s;
        s.view = false;
        s.perf = false;
        return s;
    }

    // at_prompt is what `next` prints, and only that: the prompt has a
    // command of its own for every other section.
    static Sections at_prompt()
    {
        Sections s;
        s.db = false;
        s.view = false;
        s.perf = false;
        s.invariant = false;
        return s;
    }
};

struct BenchParams {
    int n = 3000;
    int read_pct = 0;
    int cross_pct = 0;
    double skew = 0;
    int window = 64;
    std::int64_t seed = 0;

    // level is the consistency level every generated transaction runs at.
    // Empty falls back to the driver's default.
    std::string level;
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
    // print_all replays the whole report of the most recently completed set --
    // exactly what --auto prints for a set, section for section.
    void print_all();
    void print_reshard(int last);
    void benchmark(BenchParams p);
    bool verify();
    void status();

    // move carries out the physical relocation of items between clusters.
    std::expected<void, std::string> move(const std::vector<reshard::Move>& moves);

    // interactive runs the prompt loop, or every selected set in auto mode.
    void interactive(const std::vector<testcase::Set>& sets, bool auto_mode, std::istream& in);

    // level_of reports the consistency level a command runs at: the one the
    // CSV row named, or the driver's default.
    std::string level_of(const testcase::Cmd& c) const;

    void set_output(std::ostream* out) { out_ = out; }
    std::ostream& out() { return *out_; }

private:
    void print(const std::string& s);
    std::vector<std::string> nodes() const;
    std::vector<client::Result> run_segment(const std::vector<testcase::Cmd>& cmds);
    std::string apply_control(const testcase::Cmd& c);
    void print_header(const testcase::Set& s);
    void report_set(const SetResult& r, Sections sec);
    void report_results(const SetResult& r);
    void print_performance(const SetResult& r);
    std::map<std::string, std::string> final_outcomes(const std::vector<client::Result>& res);
    std::string settle(client::Duration timeout);
    std::pair<std::int64_t, std::map<int, std::int64_t>> cluster_totals();
    void warm_leaders();

    client::Client* cl_ = nullptr;
    std::ostream* out_ = nullptr;
    int win_ = 16;
    bool verbose_ = false;
    bool summary_ = false; // --summary: the short report, in auto mode
    std::string lvl_;      // default consistency level for rows that name none
    msg::Config cfg_;
    int epoch_ = 0;
    Sections sec_ = Sections::at_prompt(); // what run_set reports of a set

    // last_ is the last run of any kind, which is what `performance` reports;
    // last_set_ is the last *test set*, which is what `printall` replays.  A
    // benchmark run moves the first and leaves the second alone.
    std::shared_ptr<SetResult> last_;
    std::shared_ptr<SetResult> last_set_;
};

// parse_bench parses the argument list of the interactive `bench` command.
std::expected<BenchParams, std::string> parse_bench(const std::vector<std::string>& args);

} // namespace driver
