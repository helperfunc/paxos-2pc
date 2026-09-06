// What a set's report is made of.
//
// The report of a set is printed in one place, so that the automatic run, its
// --summary form and the prompt cannot come to print different things. These
// tests hold that down from the outside: printall has to reproduce, exactly,
// the block --auto prints for the set it replays, and --summary has to be that
// same block with sections taken out of it - never with anything else changed.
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

// build_set makes a one-set test file out of transactions, all five replicas
// connected.
testcase::Set build_set(int number, const std::vector<msg::Txn>& txns) {
    testcase::Set s;
    s.number = number;
    s.live_nodes = kNodeIDs;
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

// report_of drops what a set prints before its report - the set header, and the
// LF lines - and returns the report itself.
std::string report_of(const std::string& s) {
    const auto i = s.find("\n-- transactions --\n");
    REQUIRE_MESSAGE(i != std::string::npos, "no report in:\n", s);
    return s.substr(i);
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

}  // namespace

TEST_SUITE("report") {

// printall is the same report function --auto uses, so replaying a set has to
// give back the very characters the automatic run printed for it - not merely
// the same sections. The cluster is quiet by the time a set is reported (the
// runner waits for it to converge, and an idle replica neither retransmits nor
// stands for election), so the two blocks are comparable character for
// character.
TEST_CASE("printall reprints the block --auto printed for the set") {
    Harness h(/*automatic=*/true, /*summary=*/false, /*checkpoint_period=*/3);
    h.runner().run_set(
        build_set(1, {txn("A", "B", 1), txn("C", "D", 1), txn("E", "F", 1), txn("G", "H", 1)}));
    const std::string automatic = report_of(h.since(0));

    const auto mark = h.mark();
    h.runner().print_all();
    const std::string replayed = h.since(mark);

    CHECK(replayed == automatic);
    // The two being equal is worth something only if they are the whole dump.
    for (const auto& section : kAutoSections) {
        CHECK_MESSAGE(contains(automatic, section), "--auto printed no ", section);
    }
}

// The command itself: it is listed in the help, it answers before any set has
// run, and at the prompt - where "next" reports only the results - it is what
// prints the rest.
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
}

// --auto --summary is the same report with the sections that follow the
// datastore switched off. The full run of the same set is the control: every
// section the summary drops is one that would otherwise have been there.
TEST_CASE("--auto --summary prints the results and the datastore, and nothing else") {
    const std::vector<msg::Txn> txns = {txn("A", "B", 1), txn("C", "D", 1), txn("E", "F", 1),
                                        txn("G", "H", 1)};
    std::string full;
    {
        Harness h(/*automatic=*/true, /*summary=*/false, /*checkpoint_period=*/3);
        h.runner().run_set(build_set(1, txns));
        full = report_of(h.since(0));
    }

    Harness h(/*automatic=*/true, /*summary=*/true, /*checkpoint_period=*/3);
    h.runner().run_set(build_set(1, txns));
    const std::string whole = h.since(0);
    const std::string brief = report_of(whole);

    // The set still announces itself, and still says what happened in it.
    CHECK(contains(whole, "\n================ SET 1 ================\n"));
    CHECK(contains(brief, "\n-- transactions --\n"));
    CHECK(contains(brief, " replied, avg latency "));
    CHECK(contains(brief, "\n-- PrintDB --\n"));
    // Every other section is gone - and was there without the flag.
    for (const auto& section : kAutoSections) {
        CHECK_MESSAGE(contains(full, section), "--auto printed no ", section);
        if (section == "\n-- transactions --\n" || section == "\n-- PrintDB --\n") continue;
        CHECK_MESSAGE(!contains(brief, section), "--summary printed ", section);
    }
    // Nothing else at all: the two sections are the whole report.
    CHECK_MESSAGE(count(brief, "\n-- ") == 2, "the summary of the set is:\n", brief);

    // The final report is not a per-set section, and stays.
    const auto mark = h.mark();
    h.runner().final_report();
    CHECK(contains(h.since(mark), "\n================ FINAL REPORT ================\n"));
}

}  // TEST_SUITE
