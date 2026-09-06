#include "doctest.h"

#include <memory>
#include <sstream>
#include <string>
#include <vector>

#include "driver/inproc.hpp"
#include "helpers.hpp"
#include "testcase/testcase.hpp"

// What --auto prints after a set and what the prompt's `printall` gives back
// for the last one come out of a single function, so the two cannot say
// different things.  This test holds them to it: one deployment runs a set in
// auto mode, then replays it at the prompt, and the two reports have to match
// line for line -- the heading, the outcome of every row, PrintDB, PrintView,
// the Performance block and the invariant check.
namespace {

// Deployment is a whole system inside this process, driven through the same
// driver, client and node code the binary uses.
struct Deployment {
    test::TempDir dir;
    std::ostringstream out;
    std::unique_ptr<driver::InProc> p;

    Deployment()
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
}
