// What a set's report is made of.
//
// A set's report is rendered once, when the set completes, into an ordered list
// of sections; what a mode prints is a selection from that list, and printall
// is the whole of it again. These tests hold that down from the outside:
// printall has to reproduce, character for character, the block the automatic
// run printed for the set it replays - even when the deployment has moved on
// since - and --summary has to be that same block with sections left out, never
// with anything else changed.
#include <map>
#include <memory>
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

msg::Txn txn(const std::string& from, const std::string& to, int amt) {
    return msg::Txn{from, to, amt};
}

// build_set makes a one-set test file out of transactions, with the replicas in
// live connected and the rest disconnected.
testcase::Set build_set(int number, const std::vector<msg::Txn>& txns,
                        std::vector<std::string> live = kNodeIDs) {
    testcase::Set s;
    s.number = number;
    s.live_nodes = std::move(live);
    for (const auto& t : txns) {
        testcase::Step step;
        step.txn = t;
        s.steps.push_back(step);
    }
    return s;
}

// Harness is a mem cluster plus a runner printing into a buffer, with the timers
// the in-process CSV runs use.
class Harness {
public:
    Harness(bool automatic, bool summary, int checkpoint_period,
            std::vector<testcase::Set> sets = {}) {
        node::Config cfg;
        cfg.clients = kClients;
        cfg.initial_balance = 10;
        cfg.tick = Millis(10);
        cfg.election_timeout = Millis(150);
        cfg.prepare_quiet = Millis(80);
        cfg.retransmit = Millis(100);
        cfg.sync_every = Millis(200);
        cfg.checkpoint_period = checkpoint_period;
        cluster_ = std::make_unique<driver::MemCluster>(cfg, kNodeIDs);

        driver::Options opts;
        opts.cluster = cluster_.get();
        opts.clients = kClients;
        opts.sets = std::move(sets);
        opts.automatic = automatic;
        opts.summary = summary;
        opts.out = &buf_;
        opts.checkpoint_period = checkpoint_period;
        opts.client_timeout = Millis(500);
        opts.max_sends = 4;
        opts.settle_after_live = Millis(150);
        opts.converge_timeout = Millis(15000);
        runner_ = std::make_unique<driver::Runner>(std::move(opts));
    }

    ~Harness() {
        runner_.reset();
        cluster_->close();
    }

    Harness(const Harness&) = delete;
    Harness& operator=(const Harness&) = delete;

    driver::Runner& runner() { return *runner_; }

    // run_auto drives the sets exactly as "--auto" does, through the runner's
    // own entry point rather than by calling the report functions directly.
    void run_auto() {
        std::istringstream none;
        runner_->run(none);
    }

    // mark records where the output stood, so a later chunk can be read on its
    // own.
    [[nodiscard]] std::size_t mark() const { return buf_.str().size(); }
    [[nodiscard]] std::string since(std::size_t m) const { return buf_.str().substr(m); }
    [[nodiscard]] std::string output() const { return buf_.str(); }

private:
    std::ostringstream buf_;
    std::unique_ptr<driver::MemCluster> cluster_;
    std::unique_ptr<driver::Runner> runner_;
};

// auto_block_of returns the report an automatic run printed for its set: from
// the results down to the line that closes the run. What comes before it is the
// set header and the LF lines; what comes after is the final report.
std::string auto_block_of(const std::string& s) {
    const auto i = s.find("\n-- transactions --\n");
    REQUIRE_MESSAGE(i != std::string::npos, "no report in:\n", s);
    const auto j = s.find("\nAll ", i);
    REQUIRE_MESSAGE(j != std::string::npos, "the run did not finish:\n", s);
    return s.substr(i, j - i);
}

// whole_report is the rendered report end to end - every section, whatever the
// mode printed of it.
std::string whole_report(const std::vector<driver::Section>& report) {
    std::string out;
    for (const auto& s : report) out += s.text;
    return out;
}

// selection is the parts of a rendered report with one of the given ids, in the
// order the report has them.
std::string selection(const std::vector<driver::Section>& report,
                      const std::vector<driver::SectionID>& ids) {
    std::string out;
    for (const auto& s : report) {
        for (const auto id : ids) {
            if (s.id == id) out += s.text;
        }
    }
    return out;
}

// names_of lists the sections a report was rendered from, so that a wrong or
// missing one names itself in the failure.
std::string names_of(const std::vector<driver::Section>& report) {
    static const std::map<driver::SectionID, std::string> kNames = {
        {driver::SectionID::Transactions, "transactions"},
        {driver::SectionID::Db, "db"},
        {driver::SectionID::Checkpoints, "checkpoints"},
        {driver::SectionID::View, "view"},
        {driver::SectionID::Status, "status"},
        {driver::SectionID::Logs, "logs"},
        {driver::SectionID::Late, "late"},
    };
    std::string out;
    for (const auto& s : report) {
        if (!out.empty()) out += " ";
        const auto it = kNames.find(s.id);
        out += it == kNames.end() ? "?" : it->second;
    }
    return out;
}

bool contains(const std::string& hay, const std::string& needle) {
    return hay.find(needle) != std::string::npos;
}

int count(const std::string& hay, const std::string& needle) {
    int n = 0;
    for (auto i = hay.find(needle); i != std::string::npos; i = hay.find(needle, i + 1)) ++n;
    return n;
}

// kAutoSections is every section --auto dumps after a set, checkpointing on.
const std::vector<std::string> kAutoSections = {
    "\n-- transactions --\n",
    "\n-- PrintDB --\n",
    "\n-- PrintCheckpoints --\n",
    "\n-- PrintView --\n",
    "\n-- PrintStatus (all sequence numbers) --\n",
    "\n-- PrintLog n1 --",
    "\n-- PrintLog n2 --",
    "\n-- PrintLog n3 --",
    "\n-- PrintLog n4 --",
    "\n-- PrintLog n5 --",
};

const std::vector<msg::Txn> kTxns = {txn("A", "B", 1), txn("C", "D", 1), txn("E", "F", 1),
                                     txn("G", "H", 1)};

}  // namespace

TEST_SUITE("report") {

// printall replays the characters the set's report was rendered from, so it has
// to give back the very block the automatic run printed for that set - not
// merely the same sections. The automatic run here is the real one: the sets are
// driven through Runner::run, which is what "run --auto" calls.
TEST_CASE("printall reprints the block the automatic run printed, byte for byte") {
    Harness h(/*automatic=*/true, /*summary=*/false, /*checkpoint_period=*/3,
              {build_set(1, kTxns)});
    h.run_auto();
    const std::string automatic = auto_block_of(h.output());

    const auto mark = h.mark();
    h.runner().print_all();
    CHECK(h.since(mark) == automatic);

    // The two being equal is worth something only if they are the whole dump.
    for (const auto& section : kAutoSections) {
        CHECK_MESSAGE(contains(automatic, section), "--auto printed no ", section);
    }
    // And the block --auto printed is the rendered report itself, in order.
    CHECK(names_of(h.runner().report()) == "transactions db checkpoints view status logs late");
    CHECK(automatic == whole_report(h.runner().report()));
}

// The point of rendering the report when the set completes: printall is a
// replay, not a fresh query, so nothing that happens to the deployment
// afterwards can leak into it. The benchmark is the sharpest case - it
// reconnects every replica and drives new operations through the same log - and
// afterwards the replay still has to be the block the set printed, disconnection
// marks and all.
TEST_CASE("printall is unaffected by a bench between the set and the replay") {
    Harness h(/*automatic=*/true, /*summary=*/false, /*checkpoint_period=*/0,
              {build_set(1, kTxns, {"n1", "n2", "n3"})});
    h.run_auto();
    const std::string automatic = auto_block_of(h.output());
    REQUIRE_MESSAGE(contains(automatic, "n4* "), "the set left n4 disconnected:\n", automatic);

    driver::BenchOptions o;
    o.ops = 20;
    o.accounts = 4;
    o.hot = 2;
    o.concurrency = 4;
    o.initial = 100;
    h.runner().bench(o);

    const auto mark = h.mark();
    h.runner().print_all();
    CHECK(h.since(mark) == automatic);

    // ... and the live system really has moved on, so the replay is not a
    // re-query that happens to agree: the same print function, asked now,
    // answers differently.
    const auto live = h.mark();
    h.runner().print_db();
    const std::string now = h.since(live);
    CHECK(now != selection(h.runner().report(), {driver::SectionID::Db}));
    CHECK_MESSAGE(!contains(now, "n4* "), "the bench reconnected n4:\n", now);
}

// The command itself: it is listed in the help, it answers before any set has
// run, and at the prompt - where "next" reports only the results - it is what
// prints the rest. The report is rendered in full there too; only what is
// printed of it differs.
TEST_CASE("the printall command replays the last completed set at the prompt") {
    Harness h(/*automatic=*/false, /*summary=*/false, /*checkpoint_period=*/0,
              {build_set(1, {txn("A", "B", 1), txn("C", "D", 1)})});
    // Exactly what a piped stdin delivers.
    std::istringstream in("printall\nnext\nprintall\nquit\n");
    h.runner().run(in);
    const std::string out = h.output();

    CHECK(contains(out, "\n  printall  "));
    CHECK_MESSAGE(contains(out, "no set has completed yet"), "printall before any set: ", out);
    CHECK(out.find("no set has completed yet") < out.find("SET 1"));

    // "next" prints the results, printall prints them again with everything
    // else, and everything else exactly once.
    CHECK(count(out, "\n-- transactions --\n") == 2);
    CHECK(count(out, "\n-- PrintDB --\n") == 1);
    CHECK(count(out, "\n-- PrintView --\n") == 1);
    CHECK(count(out, "\n-- PrintStatus (all sequence numbers) --\n") == 1);
    CHECK(count(out, "\n-- PrintLog n") == 5);
    // ... all of it inside the replay, which is the second report.
    CHECK(out.rfind("\n-- transactions --\n") < out.find("\n-- PrintDB --\n"));

    // The prompt rendered the whole report and printed the results of it; the
    // replay is the rest of the same characters. (No PrintCheckpoints: this run
    // asked for no checkpointing, so it is no part of the report - §8.6.)
    const auto& report = h.runner().report();
    CHECK(names_of(report) == "transactions db view status logs late");
    const std::string replay = out.substr(out.rfind("\n-- transactions --\n"));
    CHECK(contains(replay, whole_report(report)));
    // ... and what "next" printed is the rendered results section itself.
    const std::string results = selection(report, {driver::SectionID::Transactions});
    CHECK(out.compare(out.find("\n-- transactions --\n"), results.size(), results) == 0);
}

// --auto --summary is the same rendered report with the sections that follow the
// datastore left out. The report itself is the control: every section the
// summary drops was rendered all the same, and the ones it keeps are printed
// unchanged, character for character.
TEST_CASE("--auto --summary prints the results and the datastore, and nothing else") {
    Harness h(/*automatic=*/true, /*summary=*/true, /*checkpoint_period=*/3,
              {build_set(1, kTxns)});
    h.run_auto();
    const std::string whole = h.output();
    const std::string brief = auto_block_of(whole);
    const auto& report = h.runner().report();

    // The set still announces itself, and still says what happened in it.
    CHECK(contains(whole, "\n================ SET 1 ================\n"));
    CHECK(contains(brief, "\n-- transactions --\n"));
    CHECK(contains(brief, " replied, avg latency "));
    CHECK(contains(brief, "\n-- PrintDB --\n"));

    // What was printed is exactly the summary sections of the report, in order
    // and unchanged - a selection, not a second rendering.
    CHECK(names_of(report) == "transactions db checkpoints view status logs late");
    CHECK(brief == selection(report, {driver::SectionID::Transactions, driver::SectionID::Db,
                                      driver::SectionID::Late}));

    // Every other section is gone from the output - and was rendered all the
    // same, which is why printall can still produce it.
    for (const auto& section : kAutoSections) {
        CHECK_MESSAGE(contains(whole_report(report), section), "the report has no ", section);
        if (section == "\n-- transactions --\n" || section == "\n-- PrintDB --\n") continue;
        CHECK_MESSAGE(!contains(brief, section), "--summary printed ", section);
    }
    // Nothing else at all: the two sections are the whole summary.
    CHECK_MESSAGE(count(brief, "\n-- ") == 2, "the summary of the set is:\n", brief);

    // The final report is not a per-set section, and stays.
    CHECK(contains(whole, "\n================ FINAL REPORT ================\n"));
}

}  // TEST_SUITE
