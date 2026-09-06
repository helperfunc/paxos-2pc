#include "doctest.h"

#include <memory>
#include <sstream>
#include <string>
#include <vector>

#include "driver/inproc.hpp"
#include "helpers.hpp"
#include "testcase/testcase.hpp"

// The reports of a set all come out of a single function, so no two of them
// can say different things.  These tests hold them to it: the prompt's
// `printall` has to give back, line for line, the report --auto printed for
// the set -- the heading, the outcome of every row, PrintDB, PrintView, the
// Performance block and the invariant check -- and --auto --summary has to
// print those same rows, balances and invariant, and nothing else.
namespace {

// Deployment is a whole system inside this process, driven through the same
// driver, client and node code the binary uses.
struct Deployment {
    test::TempDir dir;
    std::ostringstream out;
    std::unique_ptr<driver::InProc> p;

    explicit Deployment(bool summary = false)
    {
        driver::InProcOptions o;
        o.clusters = 3;
        o.per_cluster = 3;
        o.items = 9000;
        o.dir = dir.str();
        o.out = &out;
        o.window = 16;
        o.timers = test::fast_timers();
        o.retries = 4;
        o.timeout = std::chrono::milliseconds(400);
        o.retry_locked = 8;
        o.summary = summary;
        auto made = driver::InProc::create(o);
        REQUIRE(made.has_value());
        p = std::move(*made);
        REQUIRE_MESSAGE(p->driver->wait_ready(std::chrono::seconds(15)).has_value(), out.str());
    }

    ~Deployment()
    {
        if (p) {
            p->close();
        }
    }

    // take returns what the driver has printed since the last call, and empties
    // the capture.
    std::string take()
    {
        const std::string s = out.str();
        out.str("");
        return s;
    }

    // at_prompt feeds one prompt session with no sets left to run.
    void at_prompt(const std::string& commands)
    {
        std::istringstream in(commands);
        p->driver->interactive({}, false, in);
    }
};

// one_set loads a single set out of a test file.
std::vector<testcase::Set> one_set(const std::string& file, int number)
{
    auto sets = testcase::load(test::data_file(file));
    REQUIRE(sets.has_value());
    for (const auto& s : *sets) {
        if (s.number == number) {
            return {s};
        }
    }
    FAIL("set " << number << " not found in " << file);
    return {};
}

// report_lines reduces a transcript to the report of a set it holds: the lines
// from the "=== set" heading onwards, without the prompt's own line and
// without the blank line the report ends on.
std::vector<std::string> report_lines(const std::string& text)
{
    std::vector<std::string> out;
    std::istringstream in(text);
    std::string line;
    bool started = false;
    while (std::getline(in, line)) {
        while (!line.empty() && (line.back() == '\r' || line.back() == ' ')) {
            line.pop_back();
        }
        if (line.starts_with("=== set ")) {
            started = true;
        }
        if (!started || line.starts_with("[no sets left]") || line.starts_with("[next: set ")) {
            continue;
        }
        out.push_back(line);
    }
    while (!out.empty() && out.back().empty()) {
        out.pop_back();
    }
    return out;
}

// with_prefix counts the report lines that begin with a prefix.
std::size_t with_prefix(const std::vector<std::string>& lines, const std::string& prefix)
{
    std::size_t n = 0;
    for (const auto& l : lines) {
        if (l.starts_with(prefix)) {
            ++n;
        }
    }
    return n;
}

// first_with returns the first line that holds text, or "" when none does.
std::string first_with(const std::vector<std::string>& lines, const std::string& text)
{
    for (const auto& l : lines) {
        if (l.find(text) != std::string::npos) {
            return l;
        }
    }
    return "";
}

} // namespace

TEST_SUITE("system")
{
    TEST_CASE("printall replays the report --auto printed for the last set")
    {
        Deployment d;

        // Nothing has run yet, so there is nothing to replay.
        d.at_prompt("printall\nquit\n");
        CHECK(d.take().find("no set has completed yet") != std::string::npos);

        std::istringstream nothing;
        d.p->driver->interactive(one_set("demo.csv", 1), true, nothing);
        const std::vector<std::string> want = report_lines(d.take());
        // The auto report of a set is its heading and live nodes, six
        // transfers and a wall-time line, and then PrintDB, PrintView,
        // Performance and the invariant check.
        REQUIRE(want.size() > 30);
        CHECK(want.front() == "=== set 1 ===");
        CHECK(want.back() == "  invariant: total balance preserved");

        d.at_prompt("printall\nquit\n");
        const std::vector<std::string> got = report_lines(d.take());
        REQUIRE_MESSAGE(got.size() == want.size(), "printall printed " << got.size() << " lines, --auto "
                                                                       << want.size());
        for (std::size_t i = 0; i < want.size(); ++i) {
            CHECK_MESSAGE(got[i] == want[i], "line " << i + 1 << ":\n  --auto  : " << want[i]
                                                     << "\n  printall: " << got[i]);
        }
    }

    TEST_CASE("--auto --summary prints the rows, the balances and the invariant, and no more")
    {
        Deployment d(true);
        std::istringstream nothing;
        d.p->driver->interactive(one_set("demo.csv", 1), true, nothing);
        const std::vector<std::string> lines = report_lines(d.take());

        // What a summary run has to say: the heading, the six transfers of the
        // set and their wall time, PrintDB, and the invariant check.
        REQUIRE(lines.size() > 4);
        CHECK(lines[0] == "=== set 1 ===");
        CHECK(lines[1] == "live nodes: n1, n2, n4, n5, n7, n8");
        CHECK(with_prefix(lines, "  (") == 6);
        CHECK(with_prefix(lines, "  set wall time ") == 1);
        CHECK(with_prefix(lines, "PrintDB: ") == 1);
        CHECK(with_prefix(lines, "  n1: ") == 1);
        CHECK(with_prefix(lines, "  shard totals ") == 1);
        CHECK(with_prefix(lines, "  system total: ") == 1);
        CHECK(lines.back() == "  invariant: total balance preserved");

        // And what it must not: every other section of the full report.
        for (const char* banned : {"PrintView", "NEW-VIEW", "Performance", "transactions submitted",
                                   "replies received", "throughput", "latency", "PrintStatus",
                                   "PrintLog", "PrintCheckpoints"}) {
            const std::string line = first_with(lines, banned);
            CHECK_MESSAGE(line.empty(), "a summary run printed a " << banned << " line: " << line);
        }
    }
}
