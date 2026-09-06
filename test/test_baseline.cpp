// The default run has to keep printing exactly what it printed before the
// bonus features were added. `tests/baseline/*.txt` are the outputs of
//
//   build\paxosbank_cpp.exe run --tests tests\testcases.csv --auto
//   build\paxosbank_cpp.exe run --tests tests\demo.csv      --auto
//
// from before checkpointing (README section 8), the SmallBank benchmark
// (section 9) and the abandoned-request reporting (section 5.12) were written.
// This test runs the same two files through the in-process driver in --auto
// mode and compares the report against them.
//
// A Paxos run is not reproducible line for line - the sequence numbers the
// concurrent clients get, which replica wins an election, how many rounds it
// takes, which node an LF fails and how long anything takes all vary from run
// to run - so the comparison is of the report's *shape*:
//
//   * the skeleton: every section header, in order, across the whole run. This
//     is what catches an added, removed, renamed or moved section.
//   * the line shapes: every body line with its variable parts masked out.
//     This is what catches a changed line format.
//
// Both are exactly reproducible: repeated runs of the same binary produce
// identical skeletons and identical shape sets. The only differences allowed
// against the baseline are the two sections the abandoned-request reporting
// appends - the late outcomes of a set and the final report - and only where
// they are appended, never in place of, or in between, sections the baseline
// already had.
#include <fstream>
#include <map>
#include <regex>
#include <set>
#include <sstream>
#include <string>
#include <vector>

#include "doctest/doctest.h"
#include "driver/mem_cluster.hpp"
#include "driver/runner.hpp"
#include "testcase/testcase.hpp"

using namespace pb;

namespace {

const std::vector<std::string> kClients = {"A", "B", "C", "D", "E", "F", "G", "H", "I", "J"};
const std::vector<std::string> kNodeIDs = {"n1", "n2", "n3", "n4", "n5"};

std::string tests_dir() { return PB_TESTS_DIR; }

// extra_sections are the sections that may be added to a report. Everything
// inside one of them is exempt from the shape comparison; where they may
// appear is checked separately.
const std::vector<std::string> kExtraSections = {
    "-- late outcomes",
    "================ FINAL REPORT",
};

// masked_all_sets is what mask_line makes of the line that closes the run.
constexpr const char* kMaskedAllSets = "All # sets complete.";

// diagnostics are lines the driver prints when the cluster misbehaves. They
// are not part of the report, and a loaded machine can produce them, so they
// are neither required nor forbidden here; the integration tests are what
// assert that the replicas really do agree.
const std::vector<std::string> kDiagnostics = {
    "note: replicas did not fully converge",
    "WARNING: connected replicas do not agree",
};

// A row of the PrintStatus table: a sequence number and one A/C/E/X per
// replica. Which replica has which is exactly what varies.
const std::regex& re_status_row() {
    static const std::regex r(R"(^\s*\d+(\s+[ACEX?])+\s*$)");
    return r;
}
const std::regex& re_result() {
    static const std::regex r(R"(result=\S+)");
    return r;
}
const std::regex& re_status_eq() {
    static const std::regex r(R"(status=\S)");
    return r;
}
const std::regex& re_outcome() {
    static const std::regex r(R"(\b(success|failed|superseded|no reply)\b)");
    return r;
}
const std::regex& re_bool() {
    static const std::regex r(R"(\b(true|false)\b)");
    return r;
}
const std::regex& re_client() {
    static const std::regex r(R"(\b[A-J]\b)");
    return r;
}
const std::regex& re_number() {
    static const std::regex r(R"(\d+(\.\d+)?)");
    return r;
}
const std::regex& re_set_header() {
    static const std::regex r(R"(^=+ SET )");
    return r;
}
const std::regex& re_all_sets() {
    static const std::regex r(R"(^All \d+ sets complete\.$)");
    return r;
}

bool starts_with(const std::string& s, const std::string& prefix) {
    return s.rfind(prefix, 0) == 0;
}

std::string trim(const std::string& s) {
    const auto first = s.find_first_not_of(" \t\r\n");
    if (first == std::string::npos) return {};
    const auto last = s.find_last_not_of(" \t\r\n");
    return s.substr(first, last - first + 1);
}

// collapse_spaces is Go's strings.Join(strings.Fields(l), " ").
std::string collapse_spaces(const std::string& s) {
    std::istringstream in(s);
    std::string out;
    std::string word;
    while (in >> word) {
        if (!out.empty()) out += ' ';
        out += word;
    }
    return out;
}

// mask_line reduces one body line to its shape by replacing everything that
// legitimately varies between runs: numbers (timings, sequence numbers,
// timestamps, ballots, balances, counts), client letters, node numbers,
// results, and the per-sequence-number status cells.
std::string mask_line(const std::string& line) {
    if (std::regex_search(line, re_status_row())) return "<PrintStatus row>";
    std::string l = std::regex_replace(line, re_result(), "result=R");
    l = std::regex_replace(l, re_status_eq(), "status=S");
    l = std::regex_replace(l, re_outcome(), "R");
    l = std::regex_replace(l, re_bool(), "B");
    l = std::regex_replace(l, re_client(), "C");
    l = std::regex_replace(l, re_number(), "#");
    return collapse_spaces(l);
}

// is_section_header reports whether a line opens a section of the report. Body
// lines are all indented, so the column is enough to tell the two apart.
bool is_section_header(const std::string& l) {
    if (starts_with(l, "-- ")) return true;
    if (std::regex_search(l, re_set_header())) return true;
    if (std::regex_match(l, re_all_sets())) return true;
    if (starts_with(l, "live nodes:") || starts_with(l, "LF:")) return true;
    if (starts_with(l, "================ FINAL REPORT")) return true;
    return false;
}

// header_shape normalises a section header. "-- PrintLog n1 -- (live=true ...)"
// keeps only "-- PrintLog n# --": the state in the tail is per replica and per
// run.
std::string header_shape(const std::string& line) {
    std::string l = line;
    const auto i = l.find(" -- (");
    if (i != std::string::npos) l = l.substr(0, i + 3);
    return mask_line(l);
}

bool is_extra_section(const std::string& header) {
    for (const auto& e : kExtraSections) {
        if (starts_with(header, e)) return true;
    }
    return false;
}

bool is_diagnostic(const std::string& l) {
    const std::string t = trim(l);
    for (const auto& d : kDiagnostics) {
        if (starts_with(t, d)) return true;
    }
    return false;
}

struct Report {
    std::vector<std::string> skeleton;
    std::set<std::string> shapes;
};

// split_report reduces a report to its skeleton and the set of body-line shapes
// it used. Lines inside an added section are left out of the shapes, and the
// two lines the process driver prints before the first set ("loaded ...",
// "started ...") are dropped, since the in-process driver has no equivalent.
Report split_report(const std::string& raw) {
    Report rep;
    bool in_extra = false;
    std::istringstream in(raw);
    std::string line;
    while (std::getline(in, line)) {
        while (!line.empty() && (line.back() == ' ' || line.back() == '\t' || line.back() == '\r')) {
            line.pop_back();
        }
        if (trim(line).empty() || is_diagnostic(line)) continue;
        if (starts_with(line, "loaded ") || starts_with(line, "started ")) continue;
        if (is_section_header(line)) {
            rep.skeleton.push_back(header_shape(line));
            in_extra = is_extra_section(line);
            continue;
        }
        if (!in_extra) rep.shapes.insert(mask_line(line));
    }
    return rep;
}

// compare_skeletons returns what is wrong with got: a section missing,
// reordered, or added anywhere but where the abandoned-request reporting is
// allowed to append one - at the end of a set's report, or at the very end of
// the run.
std::vector<std::string> compare_skeletons(const std::vector<std::string>& got,
                                           const std::vector<std::string>& want) {
    std::vector<std::string> bad;
    std::size_t i = 0;
    std::size_t j = 0;
    while (i < got.size() && j < want.size()) {
        if (got[i] == want[j]) {
            ++i;
            ++j;
            continue;
        }
        if (!is_extra_section(got[i])) {
            bad.push_back("section " + std::to_string(j + 1) + " of the report is \"" + got[i] +
                          "\", the baseline's is \"" + want[j] + "\"");
            return bad;  // everything after this is noise
        }
        // An added section may only be appended: what follows it must be the
        // next set, the end of the sets, or the end of the run. Both skeletons
        // are masked by now, so the comparison is against the masked forms.
        if (i + 1 < got.size() && !std::regex_search(got[i + 1], re_set_header()) &&
            got[i + 1] != kMaskedAllSets) {
            bad.push_back("added section \"" + got[i] + "\" is followed by \"" + got[i + 1] +
                          "\"; it may only be appended after the sections a set report already had");
        }
        ++i;
    }
    for (; i < got.size(); ++i) {
        if (!is_extra_section(got[i])) {
            bad.push_back("the report has a section the baseline does not: \"" + got[i] + "\"");
        }
    }
    if (j < want.size()) {
        bad.push_back("the report is missing " + std::to_string(want.size() - j) +
                      " section(s) the baseline printed, from \"" + want[j] + "\"");
    }
    return bad;
}

// compare_shapes returns the line formats that were added or lost.
std::vector<std::string> compare_shapes(const std::set<std::string>& got,
                                        const std::set<std::string>& want) {
    std::vector<std::string> bad;
    for (const auto& s : got) {
        if (!want.contains(s)) {
            bad.push_back("the report prints a line the baseline never did: \"" + s + "\"");
        }
    }
    for (const auto& s : want) {
        if (!got.contains(s)) {
            bad.push_back("the report no longer prints the baseline's \"" + s + "\"");
        }
    }
    return bad;
}

std::vector<std::string> compare(const Report& got, const Report& want) {
    auto bad = compare_skeletons(got.skeleton, want.skeleton);
    for (auto& s : compare_shapes(got.shapes, want.shapes)) bad.push_back(std::move(s));
    return bad;
}

// run_default_auto drives the whole of one CSV file through an in-process
// cluster exactly as "run --tests <file> --auto" does, with every option that
// belongs to a bonus feature left at its default, and returns everything it
// printed.
std::string run_default_auto(const std::string& csv) {
    auto sets = testcase::parse_file(csv);
    REQUIRE_MESSAGE(sets.has_value(), "parse ", csv);

    std::ostringstream buf;
    node::Config cfg;
    cfg.clients = kClients;
    cfg.initial_balance = 10;
    cfg.tick = Millis(10);
    cfg.election_timeout = Millis(150);
    cfg.prepare_quiet = Millis(80);
    cfg.retransmit = Millis(100);
    cfg.sync_every = Millis(200);
    // checkpoint_period is deliberately left at zero: checkpointing is off
    // unless it is asked for, and that is half of what this test checks.
    driver::MemCluster cluster(cfg, kNodeIDs);

    driver::Options opts;
    opts.cluster = &cluster;
    opts.clients = kClients;
    opts.sets = *sets;
    opts.automatic = true;
    opts.out = &buf;
    opts.client_timeout = Millis(500);
    opts.max_sends = 4;
    opts.settle_after_live = Millis(150);
    opts.converge_timeout = Millis(15000);
    {
        driver::Runner runner(std::move(opts));
        std::istringstream empty;
        runner.run(empty);
    }
    cluster.close();
    return buf.str();
}

std::string read_file(const std::string& path) {
    std::ifstream in(path, std::ios::binary);
    REQUIRE_MESSAGE(in.good(), "read ", path);
    std::ostringstream ss;
    ss << in.rdbuf();
    return ss.str();
}

void check_against_baseline(const std::string& csv, const std::string& baseline) {
    const Report want = split_report(read_file(baseline));
    REQUIRE_MESSAGE(!want.skeleton.empty(), baseline,
                    ": no sections found; is the baseline file intact?");
    const std::string got_raw = run_default_auto(csv);
    const auto bad = compare(split_report(got_raw), want);
    for (const auto& b : bad) FAIL_CHECK(csv, ": ", b);
    if (!bad.empty()) MESSAGE("report of the failing run:\n", got_raw);
}

std::string replace_once(std::string s, const std::string& from, const std::string& to) {
    const auto i = s.find(from);
    REQUIRE(i != std::string::npos);
    return s.replace(i, from.size(), to);
}

}  // namespace

TEST_SUITE("baseline") {

// The property for testcases.csv.
TEST_CASE("the default run of testcases.csv matches the baseline") {
    check_against_baseline(tests_dir() + "/testcases.csv", tests_dir() + "/baseline/testcases.txt");
}

// The same property for demo.csv.
TEST_CASE("the default run of demo.csv matches the baseline") {
    check_against_baseline(tests_dir() + "/demo.csv", tests_dir() + "/baseline/demo.txt");
}

// The test's own test: the comparison has to reject the four ways the report
// could drift, and accept the one addition that is allowed, otherwise it is
// worth nothing.
TEST_CASE("the baseline comparison catches a change") {
    const std::string base =
        "\n"
        "================ SET 1 ================\n"
        "live nodes: n1, n2\n"
        "\n"
        "-- transactions --\n"
        "  (A, B, 1)    ts=1   success      558 ms (sends=1)\n"
        "\n"
        "-- PrintDB --\n"
        "  n1  A=9 B=11  (total=20)\n"
        "\n"
        "All 1 sets complete.\n";
    const Report want = split_report(base);
    CHECK_MESSAGE(compare(split_report(base), want).empty(),
                  "the comparison rejected an unchanged report");

    const std::map<std::string, std::string> rejects = {
        {"a section inserted in the middle",
         replace_once(base, "-- PrintDB --",
                      "-- PrintCheckpoints --\n  n1: no checkpoint yet\n\n-- PrintDB --")},
        {"a changed line format",
         replace_once(base, "(A, B, 1)    ts=1   success      558 ms (sends=1)",
                      "(A, B, 1) success 558 ms")},
        {"a dropped section", replace_once(base, "-- PrintDB --", "")},
        {"an added section in the wrong place",
         replace_once(base, "-- PrintDB --", "-- late outcomes (x) --\n\n-- PrintDB --")},
    };
    for (const auto& [name, report] : rejects) {
        CHECK_MESSAGE(!compare(split_report(report), want).empty(),
                      "the comparison accepted ", name);
    }

    const std::string appended = replace_once(
        base, "\nAll 1 sets complete.",
        "\n-- late outcomes (x) --\n"
        "  A (A, B, 1)    ts=1  success    (issued in set 1, 5 ms)\n"
        "\nAll 1 sets complete.");
    CHECK_MESSAGE(compare(split_report(appended), want).empty(),
                  "the comparison rejected a late-outcomes section appended to a set report");
}

}  // TEST_SUITE
