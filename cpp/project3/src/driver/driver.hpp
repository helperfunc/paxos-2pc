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

// Section names one part of the report of a test set.
enum class Section {
    Header,   // the "=== set N ===" heading and the live-node line
    Results,  // one line per row of the set, and its wall time
    DB,       // PrintDB
    View,     // PrintView
    Perf,     // Performance
    Invariant // the invariant check
};

// Part is one rendered section: which section it is, and the exact text that
// goes to the output when it is selected.
struct Part {
    Section id = Section::Header;
    std::string text;
};

// Report is the whole report of one set: every section, rendered once when the
// set completed, in the order they are printed in.  Keeping it as an ordered
// list of parts is what makes both jobs trivial -- printing a selection of it
// (--auto --summary) and replaying all of it verbatim (`printall`).
using Report = std::vector<Part>;

// Sections selects the parts of a set's report the driver prints.  Every
// section is on by default, which is what --auto prints after a set and what
// the prompt's `printall` gives back for the last one; the named combinations
// below turn sections off.
struct Sections {
    bool header = true;
    bool results = true;
    bool db = true;
    bool view = true;
    bool perf = true;
    bool invariant = true;

    bool wants(Section s) const
    {
        switch (s) {
        case Section::Header: return header;
        case Section::Results: return results;
        case Section::DB: return db;
        case Section::View: return view;
        case Section::Perf: return perf;
        case Section::Invariant: return invariant;
        }
        return false;
    }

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
    // print_all replays, verbatim, the report rendered when the last set
    // completed: the very bytes --auto printed for that set.  It asks the
    // deployment nothing, so nothing that happened since -- a benchmark, a
    // reshard, a late reply -- can change it.
    void print_all();
    void print_reshard(int last);
    void benchmark(BenchParams p);
    bool verify();
    void status();

    // move carries out the physical relocation of items between clusters.
    std::expected<void, std::string> move(const std::vector<reshard::Move>& moves);

    // interactive runs the prompt loop, or every selected set in auto mode.
    void interactive(const std::vector<testcase::Set>& sets, bool auto_mode, std::istream& in);
    std::expected<void, std::string> resume_session(bool auto_mode, std::istream& in);

    // level_of reports the consistency level a command runs at: the one the
    // CSV row named, or the driver's default.
    std::string level_of(const testcase::Cmd& c) const;

    void set_output(std::ostream* out) { out_ = out; }
    std::ostream& out() { return *out_; }

private:
    void print(const std::string& s);
    // capture runs f with print() diverted into a string and returns it, so a
    // section is rendered by the very function that prints it at the prompt.
    std::string capture(const std::function<void()>& f);
    std::vector<std::string> nodes() const;
    std::vector<client::Result> run_segment(const std::vector<testcase::Cmd>& cmds);
    std::string apply_control(const testcase::Cmd& c);
    std::string header_text(const testcase::Set& s) const;
    Report render_report(const SetResult& r, const std::string& header);
    void print_report(const Report& rep, Sections sec);
    void report_results(const SetResult& r);
    void print_performance(const SetResult& r);
    std::map<std::string, std::string> final_outcomes(const std::vector<client::Result>& res);
    std::string settle(client::Duration timeout);
    std::expected<std::pair<std::int64_t, std::map<int, std::int64_t>>, std::string> cluster_totals();
    void warm_leaders();

    client::Client* cl_ = nullptr;
    std::ostream* out_ = nullptr;
    std::string* cap_ = nullptr; // where print() goes while a section renders
    int win_ = 16;
    bool verbose_ = false;
    bool summary_ = false; // --summary: the short report, in auto mode
    std::string lvl_;      // default consistency level for rows that name none
    msg::Config cfg_;
    int epoch_ = 0;
    bool resume_mode_ = false;
    Sections sec_ = Sections::at_prompt(); // what run_set prints of a set

    // last_ is the last run of any kind, which is what `performance` reports;
    // last_report_ is the report of the last *test set*, which is what
    // `printall` replays.  A benchmark run moves the first and leaves the
    // second alone.
    std::shared_ptr<SetResult> last_;
    std::shared_ptr<const Report> last_report_;
};

// parse_bench parses the argument list of the interactive `bench` command.
std::expected<BenchParams, std::string> parse_bench(const std::vector<std::string>& args);

} // namespace driver
