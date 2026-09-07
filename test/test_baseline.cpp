#include "doctest.h"

#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <regex>
#include <set>
#include <sstream>
#include <string>
#include <vector>

#include "driver/inproc.hpp"
#include "helpers.hpp"
#include "testcase/testcase.hpp"

// The bonus features must not change what a plain run prints.  A run with no
// new flags, over a test file whose rows name no consistency level, has to
// produce the report the project produced before the bonus work -- the same
// lines, in the same order, saying the same things.
//
// tests/baseline holds those reports, captured from shardbank_cpp.exe as it
// was before the consistency levels and the blocking termination protocol went
// in.  This test replays the same files through the driver and compares.
//
// What it does *not* compare is the handful of things that legitimately differ
// between two runs of the same code; normalise below lists them one by one and
// says why.  Everything else must match line for line, and that is the point:
// a serving-node suffix on a read, a read left unanswered in a cluster that
// has all of its nodes, an extra line about eventual writes, a renamed
// throughput unit -- each of them fails this test.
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
    // A read addressed to a cluster that lost or regained its majority earlier
    // in the same set.  The clause above only reaches a line that carries a
    // "(Nms, ...)" suffix, and a read has none: it prints
    // "  (6002)                 -> 10" or "  (6002)                 -> noreply"
    // and nothing else.  A read is answered by the leader of its cluster, so a
    // cluster that is left without a majority -- by an F command, or by a
    // live-node column that leaves two of its three replicas out -- can answer
    // one only if it has a leader again by the time the client's budget runs
    // out, which is the race the clause above describes.  For those reads, and
    // only for those, "-> noreply" and "-> <number>" are treated as the same
    // answer; the line itself, and every balance the set produced, is still
    // compared.
    //
    // A majority is what the test is, not merely a missing node: a cluster of
    // three that is down to two elects and answers exactly as one at full
    // strength does, and a read left unanswered *there* is a real regression.
    // Of the eighteen reads in testcases.csv this lets go of three -- the two
    // in set 2, whose clusters are each down to one replica, and the one in
    // set 7 addressed to c3, which starts without n9 and then loses n7.
    static const std::regex re_live(R"(^live nodes: (.*)$)");
    static const std::regex re_event(R"(^  -- (fail|recover) (n\d+) --$)");
    static const std::regex re_read(R"(^  \((\d+)\)( +)-> (?:noreply|\d+)$)");
    // The deployment the baselines were captured on, which is the one
    // transcript() replays them through.  No run compared here reshards, so
    // the mandatory initial range mapping is the mapping throughout.
    constexpr int kClusters = 3;
    constexpr int kPerCluster = 3;
    constexpr int kItems = 9000;
    constexpr int kMajority = kPerCluster / 2 + 1;
    // The same race decides whether the client was answered at all, so a set
    // that holds one of those lines also has a reply count that moves by one.
    // Every other figure of its Performance block -- what was submitted, what
    // committed, the throughput and the invariant below it -- is unaffected and
    // still compared, and so is every set that has no such line.
    static const std::regex re_replies(R"(^  replies received       : \d+$)");
    // Which replica of a cluster answered.  Leadership is demand-driven and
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
    bool raced = false; // this set holds an outcome that raced the retry budget
    std::set<std::string> down;  // the nodes this set has taken out, so far
    std::set<int> lost;          // the clusters left without a majority, so far
    const auto note_majority = [&] {
        for (int cl = 1; cl <= kClusters; ++cl) {
            int up = 0;
            for (const auto& member : msg::nodes_of(cl, kPerCluster)) {
                up += down.contains(member) ? 0 : 1;
            }
            if (up < kMajority) {
                lost.insert(cl); // and it stays in: regaining one is the same race
            }
        }
    };
    while (std::getline(in, line)) {
        while (!line.empty() && (line.back() == ' ' || line.back() == '\t' || line.back() == '\r')) {
            line.pop_back();
        }
        if (std::smatch m; std::regex_match(line, m, re_set_heading)) {
            skipping = skip_set != 0 && m[1].str() == std::to_string(skip_set);
            raced = false;
            down.clear();
            lost.clear();
        }
        if (skipping) {
            continue;
        }
        // Which nodes the set has taken out: the ones its live-node column
        // leaves out, from the heading onwards, and the ones an F command
        // takes out, from that command onwards.  Both are read before the
        // lines below them, so "earlier in the same set" is what lost holds.
        if (std::smatch m; std::regex_match(line, m, re_live)) {
            std::set<std::string> up;
            std::istringstream names(m[1].str());
            std::string n;
            while (std::getline(names, n, ',')) {
                while (!n.empty() && n.front() == ' ') {
                    n.erase(n.begin());
                }
                up.insert(n);
            }
            for (int i = 1; i <= kClusters * kPerCluster; ++i) {
                if (!up.contains(msg::node_id(i))) {
                    down.insert(msg::node_id(i));
                }
            }
            note_majority();
        }
        if (std::smatch m; std::regex_match(line, m, re_event)) {
            if (m[1].str() == "fail") {
                down.insert(m[2].str());
            } else {
                down.erase(m[2].str());
            }
            note_majority();
        }
        if (std::smatch m; std::regex_match(line, m, re_read)) {
            if (lost.contains(msg::range_cluster_of(std::stoi(m[1].str()), kItems, kClusters))) {
                line = "  (" + m[1].str() + ")" + m[2].str() + "-> <raced>";
            }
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
        if (line.starts_with("      log: ")) {
            continue;
        }
        // One NEW-VIEW record per election held, see re_view_count.
        if (line.starts_with("  <NEW-VIEW,")) {
            continue;
        }
        if (std::smatch m; std::regex_search(line, m, re_slow) && std::stoi(m[2].str()) >= 2500) {
            line = m.prefix().str() + "-> <slow> (<t>ms, <n>)" + m.suffix().str();
            raced = true;
        }
        if (raced) {
            line = std::regex_replace(line, re_replies, "  replies received       : <n>");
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
    const std::string cmd = "\"\"" + exe + "\" run --tests \"" + test::data_file(csv) + "\" --auto"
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
        FAIL("the report of " << csv << std::string(serial ? " --serial" : "") << " differs from " << baseline
                              << " at line " << i + 1 << ":\n  baseline: " << w << "\n  this run: " << g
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
    // The exclusion that lets a read go is the narrowest of the lot, and the
    // only one whose reach depends on what the set did earlier, so it is
    // pinned here rather than left to the reports to demonstrate.  c1 loses
    // n3 to the live-node column and then n2 to an F command, which is a
    // majority gone; c2 and c3 are each down one replica of three, which is
    // not, and their reads are compared as strictly as ever.
    TEST_CASE("normalise lets go of a read only where its cluster lost a majority")
    {
        const std::string report =
            "\n=== set 1 ===\n"
            "live nodes: n1, n2, n4, n5, n7, n8\n"
            "  (1001, 1002, 1)        -> success (5ms, n1)\n"
            "  -- fail n2 --\n"
            "  (1005)                 -> noreply\n"
            "  (3005)                 -> 10\n"
            "  (6005)                 -> 10\n"
            "  set wall time 0.100s, 1/1 committed\n";
        const auto lines = normalise(report, 0);
        holds(lines, "  (1005)                 -> <raced>");
        holds(lines, "  (3005)                 -> 10");
        holds(lines, "  (6005)                 -> 10");

        // The same read, answered the other way round: both sides of the
        // comparison come out as the one line, which is what makes the two
        // reports match.
        std::string answered = report;
        answered.replace(answered.find("(1005)                 -> noreply"),
                         std::string("(1005)                 -> noreply").size(),
                         "(1005)                 -> 9");
        holds(normalise(answered, 0), "  (1005)                 -> <raced>");

        // With every node up there is nothing to race, and a read that went
        // unanswered is a regression the suite must still report.
        std::string whole = report;
        whole.replace(whole.find("live nodes: n1, n2, n4, n5, n7, n8"),
                      std::string("live nodes: n1, n2, n4, n5, n7, n8").size(),
                      "live nodes: n1, n2, n3, n4, n5, n6, n7, n8, n9");
        whole.replace(whole.find("  -- fail n2 --\n"), std::string("  -- fail n2 --\n").size(), "");
        holds(normalise(whole, 0), "  (1005)                 -> noreply");

        // And an R that gives the majority back does not close the window:
        // whether the cluster is led again in time is the very thing at stake.
        std::string back = report;
        back.replace(back.find("  -- fail n2 --\n"), std::string("  -- fail n2 --\n").size(),
                     "  -- fail n2 --\n  -- recover n2 --\n");
        holds(normalise(back, 0), "  (1005)                 -> <raced>");
    }

    TEST_CASE("a plain run prints what it printed before the bonus features")
    {
        for (const auto& f : baseline_files()) {
            want_baseline(f.csv, false, f.want, f.skip_set);
            want_baseline(f.csv, true, f.serial, 0);
        }
    }
}
