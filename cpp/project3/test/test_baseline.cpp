#include "doctest.h"

#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <regex>
#include <sstream>
#include <string>
#include <vector>

#include "driver/inproc.hpp"
#include "helpers.hpp"
#include "testcase/testcase.hpp"

// Compare the explicit legacy retry workload against reviewed transcripts.
// Protocol fixes may change a golden only after the changed outcome is proved;
// read values and whether a read replied always remain visible to this check.
// normalise documents the timing and scheduling details it omits. Full
// NEW-VIEW payload contents are independently checked by the codec/system tests.
//
// Each file is compared twice.  The plain run is the one the project is marked
// on: sixteen transactions in flight, against the report saved from the old
// binary.  Set 4 of testcases.csv and testcases_new.csv is left out of that
// comparison -- its four transfers contend for the same two records, so which
// of them wins the lock and which is left with too little money is decided by
// the order the submissions happen to reach the leader in.  The second
// comparison closes that hole: the whole file with --serial, one transaction
// at a time, where the order is the file's own and nothing is decided by a
// race.
//
// By default the deployment runs inside this process on the in-memory
// transport, with the protocol timers and client budgets of a real run.  Set
// SHARDBANK_BASELINE_EXE to a built shardbank_cpp binary to compare the real
// multi-process deployment instead.
namespace {

struct BaselineFile {
    const char* name;
    const char* csv;    // test file, relative to tests/
    const char* want;   // its report at window 16, relative to tests/baseline/
    const char* serial; // its report with --serial, relative to tests/baseline/
    // skip_set is the contended set the concurrent comparison leaves to the
    // serial one, or 0 when the file has none.
    int skip_set;
};

const std::vector<BaselineFile>& baseline_files()
{
    static const std::vector<BaselineFile> files{
        {"testcases", "testcases.csv", "testcases.txt", "testcases_serial.txt", 4},
        {"demo", "demo.csv", "demo.txt", "demo_serial.txt", 0},
        {"testcases_new", "testcases_new.csv", "testcases_new.txt", "testcases_new_serial.txt", 4},
    };
    return files;
}

// normalise reduces a report to the part that must not change, one line per
// element.  Everything it drops or blanks out is something two runs of the
// same binary disagree about; nothing it keeps is.  skip_set, when non-zero,
// also drops one set's whole part of the report -- its transactions, its
// PrintDB, its PrintView and its performance figures.
std::vector<std::string> normalise(const std::string& text, int skip_set)
{
    // Wall clock, in every shape the report writes it.
    static const std::regex re_latency(R"(\((\d+)ms,)");
    static const std::regex re_set_wall(R"(set wall time [0-9.]+s)");
    static const std::regex re_wall(R"(wall time +: [0-9.]+ s)");
    static const std::regex re_throughput(R"(: [0-9.]+ (committed|completed) txn/s)");
    static const std::regex re_latencies(R"(: [0-9.]+ ms / [0-9.]+ ms)");
    // Whether a transfer had to be re-submitted past a lock, and how often.
    // Even one transaction at a time can meet a lock the last transaction's
    // two-phase decision has not released yet, so neither the count nor the
    // clause itself is stable.
    static const std::regex re_retries(R"(, \d+ retr(y|ies)\))");
    // A ballot number counts the elections a cluster has held, and an election
    // that only lost a race still spends one.
    static const std::regex re_ballot(R"(ballot=\((\d+),)");
    // How much of the log a new leader had to carry forward.  One extra
    // re-submission (above) is one extra pair of entries here.
    static const std::regex re_entries(R"(entries=\d+)");
    // A transfer whose outcome raced the client's retry budget.  The client
    // spends four attempts of one second each, and a cross-shard transfer
    // whose participant cluster has no majority is only resolved by the
    // coordinator's own two-second deadline, after an election the failed
    // leader forced first -- around three seconds in.  Whether that decision
    // beats the budget decides only what the client is told: `aborted` when it
    // arrives in time, `noreply` when it does not.  The system does the same
    // thing either way, and PrintDB, the invariant and the committed count --
    // all still compared -- say so.  Anything answered in under 2.5 s of the
    // 4 s budget is nowhere near the race and keeps its status.
    static const std::regex re_slow(R"(-> (aborted|noreply) \((\d+)ms, ([^)]*)\))");
    // Only a slow transfer already normalized above may account for a varying
    // reply. Subtract the number of those transfers that actually replied;
    // preserve the exact remaining count, including every read response.
    static const std::regex re_replies(R"(^  replies received       : (\d+)$)");
    // Which replica of a cluster answered. Election timing can vary and
    // the replicas that may take it are staggered by a few milliseconds only,
    // so a scheduling hiccup on a shared machine is enough to hand a cluster
    // to its second-lowest node instead of its lowest.  What the answer *is*
    // still has to match; only the name of the replica that gave it is let go.
    static const std::regex re_served(R"(\(<t>ms, n\d+\))");
    // How many views a set installed, for the same reason: an election that
    // only lost a race still installs one, and the list of them below the
    // count moves with it.  PrintView's own format is checked by the system
    // suite instead.
    static const std::regex re_view_count(R"(^PrintView: \d+ new-view)");
    // The start of a set's part of the report, which runs to the next one.
    static const std::regex re_set_heading(R"(^=== set (\d+) ===$)");

    std::vector<std::string> out;
    std::istringstream in(text);
    std::string line;
    bool skipping = false;
    int slow_replies = 0; // actual replies of the specifically normalized slow transfers
    while (std::getline(in, line)) {
        while (!line.empty() && (line.back() == ' ' || line.back() == '\t' || line.back() == '\r')) {
            line.pop_back();
        }
        if (std::smatch m; std::regex_match(line, m, re_set_heading)) {
            skipping = skip_set != 0 && m[1].str() == std::to_string(skip_set);
            slow_replies = 0;
        }
        if (skipping) {
            continue;
        }
        // The deployment banner, which only the real binary prints.
        if (line.starts_with("shardbank: ")) {
            continue;
        }
        // Which locks a set leaves behind depends on how far a stranded
        // two-phase commit got before the set ended.
        if (line.find("note: locks still held") != std::string::npos) {
            continue;
        }
        // The entry-by-entry log a new leader carried forward: it moves with
        // the retries and the sequence numbers they consume.
        if (line.starts_with("      log: ") || line.starts_with("      ACCEPT ballot=")
            || line.starts_with("      commit-upto=")) {
            continue;
        }
        // One NEW-VIEW record per election held, see re_view_count.
        if (line.starts_with("  <NEW-VIEW,")) {
            continue;
        }
        if (std::smatch m; std::regex_search(line, m, re_slow) && std::stoi(m[2].str()) >= 2500) {
            line = m.prefix().str() + "-> <slow> (<t>ms, <n>)" + m.suffix().str();
            slow_replies += m[1].str() == "aborted" ? 1 : 0;
        }
        if (std::smatch m; std::regex_match(line, m, re_replies)) {
            line = "  replies received       : " + std::to_string(std::stoi(m[1].str()) - slow_replies);
        }
        line = std::regex_replace(line, re_latency, "(<t>ms,");
        line = std::regex_replace(line, re_set_wall, "set wall time <t>");
        line = std::regex_replace(line, re_wall, "wall time : <t> s");
        line = std::regex_replace(line, re_throughput, ": <t> $1 txn/s");
        line = std::regex_replace(line, re_latencies, ": <t> ms / <t> ms");
        line = std::regex_replace(line, re_retries, ")");
        line = std::regex_replace(line, re_ballot, "ballot=(<b>,");
        line = std::regex_replace(line, re_entries, "entries=<n>");
        line = std::regex_replace(line, re_served, "(<t>ms, <n>)");
        line = std::regex_replace(line, re_view_count, "PrintView: <n> new-view");
        out.push_back(line);
    }
    while (!out.empty() && out.back().empty()) {
        out.pop_back();
    }
    return out;
}

std::string read_file(const std::string& path)
{
    std::ifstream in(path, std::ios::binary);
    REQUIRE_MESSAGE(in.good(), "cannot read " << path);
    std::ostringstream ss;
    ss << in.rdbuf();
    return ss.str();
}

std::string baseline_path(const std::string& name)
{
    return (std::filesystem::path(SHARDBANK_SOURCE_DIR) / "tests" / "baseline" / name).string();
}

// transcript runs one test file end to end in auto mode and returns everything
// the run printed.
std::string transcript(const std::string& csv, bool serial)
{
    auto sets = testcase::load(test::data_file(csv));
    REQUIRE_MESSAGE(sets.has_value(), csv);

    test::TempDir dir;
    std::ostringstream out;
    driver::InProcOptions o;
    o.clusters = 3;
    o.per_cluster = 3;
    o.items = 9000;
    o.dir = dir.str();
    o.out = &out;
    o.window = 16;
    o.serial = serial;
    // The timers and budgets of a real run, not the test suite's fast ones:
    // the baseline was captured with these, and how long a cluster waits
    // before electing decides which replica ends up answering.  The one
    // exception is the administrative deadline, which a flush spends on nine
    // parallel fsyncs and which has nothing to do with the protocol.
    o.timers = node::Timers{};
    o.retries = 4;
    o.timeout = std::chrono::seconds(1);
    o.retry_locked = 8;
    o.admin_wait = std::chrono::seconds(30);
    auto made = driver::InProc::create(o);
    REQUIRE(made.has_value());
    auto p = std::move(*made);
    REQUIRE_MESSAGE(p->driver->wait_ready(std::chrono::seconds(15)).has_value(), out.str());
    std::istringstream nothing;
    p->driver->interactive(*sets, true, nothing);
    p->close();
    return out.str();
}

// exe_transcript runs the same file through the real nine-process binary.
std::string exe_transcript(const std::string& exe, const std::string& csv, bool serial)
{
    const std::string cmd = "\"\"" + exe + "\" run --tests \"" + test::data_file(csv) + "\" --auto --retry-locked 8"
                            + (serial ? " --serial" : "") + " 2>&1\"";
#ifdef _WIN32
    std::FILE* pipe = _popen(cmd.c_str(), "r");
#else
    std::FILE* pipe = popen(cmd.c_str(), "r");
#endif
    REQUIRE_MESSAGE(pipe != nullptr, cmd);
    std::string out;
    char buf[4096];
    while (std::fgets(buf, sizeof buf, pipe) != nullptr) {
        out += buf;
    }
#ifdef _WIN32
    _pclose(pipe);
#else
    pclose(pipe);
#endif
    return out;
}

std::string line_at(const std::vector<std::string>& lines, std::size_t i)
{
    return i < lines.size() ? lines[i] : "(no line: the report ends here)";
}

// context shows the twenty lines around a mismatch, side by side.  The whole
// report of a test file runs to hundreds of lines, most of them database
// dumps, so printing all of it hides the one line that matters.
std::string context(const std::vector<std::string>& want, const std::vector<std::string>& got,
                    std::size_t at)
{
    static const std::string NL = "\n";
    const std::size_t from = at > 10 ? at - 10 : 0;
    std::string s;
    for (std::size_t i = from; i < at + 10 && (i < want.size() || i < got.size()); ++i) {
        const std::string w = line_at(want, i);
        const std::string g = line_at(got, i);
        s += (w == g ? "    " : "  ! ") + std::to_string(i + 1) + " baseline: " + w + NL;
        if (w != g) {
            s += "  ! " + std::to_string(i + 1) + " this run: " + g + NL;
        }
    }
    return s;
}

// want_baseline runs one transcript and requires it to match a saved report
// line for line, once both have been normalised.
void want_baseline(const std::string& csv, bool serial, const std::string& baseline, int skip_set)
{
    const char* exe = std::getenv("SHARDBANK_BASELINE_EXE");
    const std::string got = exe != nullptr ? exe_transcript(exe, csv, serial) : transcript(csv, serial);
    const auto want_lines = normalise(read_file(baseline_path(baseline)), skip_set);
    const auto got_lines = normalise(got, skip_set);
    for (std::size_t i = 0; i < want_lines.size() || i < got_lines.size(); ++i) {
        const std::string w = line_at(want_lines, i);
        const std::string g = line_at(got_lines, i);
        if (w == g) {
            continue;
        }
        const auto raw_failure = std::filesystem::path(SHARDBANK_BINARY_DIR) / ("baseline_failure_" + baseline);
        std::ofstream saved(raw_failure, std::ios::binary);
        saved << got;
        saved.close();
        FAIL("the report of " << csv << std::string(serial ? " --serial" : "") << " differs from " << baseline
                              << " at line " << i + 1 << ":\n  baseline: " << w << "\n  this run: " << g
                              << "\n  raw transcript: " << raw_failure.string()
                              << "\n\naround it:\n"
                              << context(want_lines, got_lines, i));
        return;
    }
}

// holds requires a normalised report to hold one exact line.
void holds(const std::vector<std::string>& lines, const std::string& want)
{
    bool found = false;
    std::string all;
    for (const auto& l : lines) {
        found = found || l == want;
        all += "\n    " + l;
    }
    REQUIRE_MESSAGE(found, "no line reads \"" << want << "\"; the normalised report is:" << all);
}

} // namespace

TEST_SUITE("baseline")
{
    TEST_CASE("normalise preserves read outcomes and reply counts despite lost or restored majority")
    {
        const std::string report =
            "\n=== set 1 ===\n"
            "live nodes: n1, n2, n4, n5, n7, n8\n"
            "  (1001, 1002, 1)        -> success (5ms, n1)\n"
            "  -- fail n2 --\n"
            "  (6001, 3001, 1)        -> aborted (3000ms, n7)\n"
            "  (1005)                 -> noreply\n"
            "  (3005)                 -> 10\n"
            "  (6005)                 -> 10\n"
            "  replies received       : 4\n";
        const auto lines = normalise(report, 0);
        holds(lines, "  (1005)                 -> noreply");
        holds(lines, "  (3005)                 -> 10");
        holds(lines, "  (6005)                 -> 10");
        holds(lines, "  replies received       : 3"); // exactly one slow aborted reply was removed

        std::string answered = report;
        answered.replace(answered.find("(1005)                 -> noreply"),
                         std::string("(1005)                 -> noreply").size(),
                         "(1005)                 -> 9");
        CHECK(normalise(answered, 0) != lines);
        holds(normalise(answered, 0), "  (1005)                 -> 9");

        std::string count_only = report;
        count_only.replace(count_only.find("replies received       : 4"),
                           std::string("replies received       : 4").size(),
                           "replies received       : 5");
        CHECK(normalise(count_only, 0) != lines);
        holds(normalise(count_only, 0), "  replies received       : 4");

        std::string recovered = report;
        recovered.replace(recovered.find("  -- fail n2 --\n"), std::string("  -- fail n2 --\n").size(),
                          "  -- fail n2 --\n  -- recover n2 --\n");
        holds(normalise(recovered, 0), "  (1005)                 -> noreply");
        std::string recovered_answer = recovered;
        recovered_answer.replace(recovered_answer.find("(1005)                 -> noreply"),
                                 std::string("(1005)                 -> noreply").size(),
                                 "(1005)                 -> 9");
        CHECK(normalise(recovered_answer, 0) != normalise(recovered, 0));
    }

    TEST_CASE("normalise accounts only for the reply of a specifically slow transfer")
    {
        const std::string replied =
            "=== set 1 ===\n"
            "  (1, 3001, 1)           -> aborted (3000ms, n1)\n"
            "  (1005)                 -> noreply\n"
            "  replies received       : 1\n"
            "=== set 2 ===\n"
            "  (1005)                 -> 10\n"
            "  replies received       : 1\n";
        const std::string timed_out =
            "=== set 1 ===\n"
            "  (1, 3001, 1)           -> noreply (4000ms, n2)\n"
            "  (1005)                 -> noreply\n"
            "  replies received       : 0\n"
            "=== set 2 ===\n"
            "  (1005)                 -> 10\n"
            "  replies received       : 1\n";
        CHECK(normalise(replied, 0) == normalise(timed_out, 0));
        holds(normalise(replied, 0), "  replies received       : 0");
        holds(normalise(replied, 0), "  replies received       : 1"); // counter resets at each set

        std::string fast = replied;
        fast.replace(fast.find("3000ms"), std::string("3000ms").size(), "2000ms");
        CHECK(normalise(fast, 0) != normalise(timed_out, 0));
    }

    TEST_CASE("the legacy retry workload matches reviewed semantic transcripts")
    {
        for (const auto& f : baseline_files()) {
            want_baseline(f.csv, false, f.want, f.skip_set);
            want_baseline(f.csv, true, f.serial, 0);
        }
    }
}
