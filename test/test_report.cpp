#include "doctest.h"

#include <memory>
#include <sstream>
#include <string>
#include <vector>

#include "driver/inproc.hpp"
#include "helpers.hpp"
#include "testcase/testcase.hpp"

// The report of a set is rendered once, when the set completes, and everything
// that prints a report of that set prints a selection of that one buffer.
// These tests hold it to that: `printall` has to give back the very bytes
// --auto printed for the set -- the heading, the outcome of every row, PrintDB,
// PrintView, the Performance block and the invariant check -- and it has to go
// on giving them back after a benchmark has flushed the deployment underneath
// it, because it asks the deployment nothing.  --auto --summary has to be that
// same buffer with two sections left out, exactly.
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

    // auto_report runs one set in auto mode and returns everything that run
    // printed, which is the report of that set and nothing else.
    std::string auto_report(const std::string& file, int number)
    {
        take();
        std::istringstream nothing;
        p->driver->interactive(one_set(file, number), true, nothing);
        return take();
    }

    // at_prompt feeds one prompt session with no sets left to run.
    void at_prompt(const std::string& commands)
    {
        std::istringstream in(commands);
        p->driver->interactive({}, false, in);
    }

    // one_set loads a single set out of a test file.
    static std::vector<testcase::Set> one_set(const std::string& file, int number)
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
};

// The prompt a session with no sets left writes before reading each command.
// It is what separates one command's output from the next.
const std::string kPrompt = "\n[no sets left] > ";

// answers splits what a prompt session printed into one entry per command
// typed, in order, so a command's output can be compared byte for byte.
std::vector<std::string> answers(const std::string& text)
{
    std::vector<std::string> out;
    std::size_t at = text.find(kPrompt);
    while (at != std::string::npos) {
        const std::size_t start = at + kPrompt.size();
        const std::size_t next = text.find(kPrompt, start);
        out.push_back(text.substr(start, next == std::string::npos ? next : next - start));
        at = next;
    }
    return out;
}

std::vector<std::string> lines_of(const std::string& text)
{
    std::vector<std::string> out;
    std::istringstream in(text);
    std::string line;
    while (std::getline(in, line)) {
        out.push_back(line);
    }
    return out;
}

// same_lines reports a mismatch a line at a time.  Two reports run to forty
// lines or more, most of them database dumps, and a whole-string comparison
// hides the one line that differs.
void same_lines(const std::string& want, const std::string& got)
{
    const auto w = lines_of(want);
    const auto g = lines_of(got);
    for (std::size_t i = 0; i < w.size() || i < g.size(); ++i) {
        const std::string a = i < w.size() ? w[i] : "(no line: the report ends here)";
        const std::string b = i < g.size() ? g[i] : "(no line: the report ends here)";
        REQUIRE_MESSAGE(a == b, "line " << i + 1 << ":\n  --auto  : " << a << "\n  printall: " << b);
    }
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
    TEST_CASE("printall replays, byte for byte, the report --auto printed for the last set")
    {
        Deployment d;

        // Nothing has run yet, so there is nothing to replay.
        d.at_prompt("printall\nquit\n");
        CHECK(d.take().find("no set has completed yet") != std::string::npos);

        // The real auto path, not a rehearsal of it: this is the whole of what
        // a run of --auto over set 1 of demo.csv writes.
        const std::string want = d.auto_report("demo.csv", 1);
        REQUIRE(want.starts_with("\n=== set 1 ===\nlive nodes: n1, n2, n4, n5, n7, n8\n"));
        REQUIRE(want.find("\nPrintDB: ") != std::string::npos);
        REQUIRE(want.find("\nPrintView: ") != std::string::npos);
        REQUIRE(want.find("\nPerformance (measured at the client") != std::string::npos);
        REQUIRE(want.ends_with("\n  invariant: total balance preserved\n"));

        d.at_prompt("printall\nquit\n");
        const auto said = answers(d.take());
        REQUIRE(said.size() >= 1);
        same_lines(want, said[0]);
        CHECK(said[0] == want); // and not one byte more or less
    }

    TEST_CASE("printall replays the set even after a benchmark has moved the system")
    {
        Deployment d;
        const std::string want = d.auto_report("demo.csv", 1);

        d.at_prompt("bench --n 30 --window 8\nprintall\nquit\n");
        const auto said = answers(d.take());
        REQUIRE(said.size() >= 2);
        // The benchmark flushed every replica and then moved records of its own
        // choosing, so a PrintDB or a Performance block asked for now would
        // answer about the benchmark.  The replay is of the set.
        REQUIRE(said[0].find("Benchmark: n=30") != std::string::npos);
        REQUIRE(said[0].find("outcomes: ") != std::string::npos);
        same_lines(want, said[1]);
        CHECK(said[1] == want);
    }

    TEST_CASE("--auto --summary prints the rows, the balances and the invariant, and no more")
    {
        Deployment d(true);
        const std::string summary = d.auto_report("demo.csv", 1);

        // The same set in full: `printall` replays the buffer the summary run
        // selected its sections from, so the two are directly comparable.
        d.at_prompt("printall\nquit\n");
        const auto said = answers(d.take());
        REQUIRE(said.size() >= 1);
        const std::string full = said[0];

        const std::size_t view = full.find("\nPrintView: ");
        const std::size_t invariant = full.rfind("\n  invariant: total balance preserved\n");
        REQUIRE(view != std::string::npos);
        REQUIRE(invariant != std::string::npos);
        REQUIRE(view < invariant);
        // The summary is the report minus two whole sections -- PrintView and
        // Performance -- and nothing else is touched.  Because it is a
        // selection from the buffer and not a second rendering, this is an
        // equality: the same wall time, the same balances, the same bytes.
        CHECK(summary == full.substr(0, view) + full.substr(invariant));

        // The sections it does print, named one by one.
        const auto lines = lines_of(summary);
        REQUIRE(lines.size() > 4);
        CHECK(lines[0].empty());
        CHECK(lines[1] == "=== set 1 ===");
        CHECK(lines[2] == "live nodes: n1, n2, n4, n5, n7, n8");
        CHECK(with_prefix(lines, "  (") == 6);
        CHECK(with_prefix(lines, "  set wall time ") == 1);
        CHECK(with_prefix(lines, "PrintDB: ") == 1);
        CHECK(with_prefix(lines, "  n1: ") == 1);
        CHECK(with_prefix(lines, "  shard totals ") == 1);
        CHECK(with_prefix(lines, "  system total: ") == 1);
        CHECK(lines.back() == "  invariant: total balance preserved");

        // And the ones it must not: every other section of the full report.
        for (const char* banned : {"PrintView", "NEW-VIEW", "Performance", "transactions submitted",
                                   "replies received", "throughput", "latency", "PrintStatus",
                                   "PrintLog", "PrintCheckpoints"}) {
            const std::string line = first_with(lines, banned);
            CHECK_MESSAGE(line.empty(), "a summary run printed a " << banned << " line: " << line);
        }
    }
}
