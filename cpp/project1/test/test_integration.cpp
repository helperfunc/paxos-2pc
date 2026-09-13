// In-process integration tests: five replicas and the client hub inside one
// process on the in-memory transport, driven end to end through exactly the
// same Runner the real binary uses. Both CSV files are run set by set and the
// balance tables from the Go implementation are asserted, together with the
// invariants: money is conserved, connected replicas agree, and no sequence
// number is executed twice.
#include <map>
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

// balances starts every client at ten and applies the named overrides.
std::map<std::string, int> balances(std::initializer_list<std::pair<const char*, int>> over) {
    std::map<std::string, int> m;
    for (const auto& c : kClients) m[c] = 10;
    for (const auto& [k, v] : over) m[k] = v;
    return m;
}

// Harness runs a CSV file end to end on an in-process cluster and checks the
// datastore of every connected replica after each set.
class Harness {
public:
    explicit Harness(std::vector<testcase::Set> sets = {}) {
        node::Config cfg;
        cfg.clients = kClients;
        cfg.initial_balance = 10;
        cfg.tick = Millis(10);
        cfg.election_timeout = Millis(150);
        cfg.prepare_quiet = Millis(80);
        cfg.retransmit = Millis(100);
        cfg.sync_every = Millis(200);
        cluster_ = std::make_unique<driver::MemCluster>(cfg, kNodeIDs);

        driver::Options opts;
        opts.cluster = cluster_.get();
        opts.clients = kClients;
        opts.sets = std::move(sets);
        opts.out = &buf_;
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

    void run_set(const testcase::Set& s) {
        runner_->run_set(s);
        live_.clear();
        for (const auto& id : s.live_nodes) live_[id] = true;
        // A node failed by LF during the set is no longer connected.
        for (const auto& id : kNodeIDs) {
            if (!live_[id]) continue;
            auto st = cluster_->status(id);
            if (!st || !st->live) live_[id] = false;
        }
    }

    // Asserts that every connected replica has the same datastore, that no
    // money was created or destroyed, and that no balance went negative.
    void check_agreement(int set_num) {
        std::map<std::string, int> ref;
        std::string ref_id;
        for (const auto& id : kNodeIDs) {
            if (!live_[id]) continue;
            auto db = cluster_->db(id);
            REQUIRE_MESSAGE(db.has_value(), "set ", set_num, ": DB(", id, ") failed");
            int total = 0;
            for (const auto& [c, v] : *db) {
                total += v;
                CHECK_MESSAGE(v >= 0, "set ", set_num, ": ", id, " has a negative balance");
            }
            CHECK_MESSAGE(total == 100, "set ", set_num, ": ", id, " total money is ", total,
                          ", want 100 (", msg::format_db(*db), ")");
            if (ref_id.empty()) {
                ref = *db;
                ref_id = id;
                continue;
            }
            CHECK_MESSAGE(*db == ref, "set ", set_num, ": ", ref_id, " and ", id,
                          " disagree: ", msg::format_db(ref), " vs ", msg::format_db(*db));
        }
    }

    // Asserts the exact datastore of every connected replica.
    void check_balances(int set_num, const std::map<std::string, int>& want) {
        for (const auto& id : kNodeIDs) {
            if (!live_[id]) continue;
            auto db = cluster_->db(id);
            REQUIRE(db.has_value());
            CHECK_MESSAGE(*db == want, "set ", set_num, ": ", id,
                          " balances = ", msg::format_db(*db), ", want ", msg::format_db(want));
        }
    }

    // Asserts that every sequence number below a replica's execution point is
    // executed exactly once, i.e. the log has no holes and nothing ran twice.
    void check_no_gaps(int set_num) {
        for (const auto& id : kNodeIDs) {
            auto st = cluster_->status(id);
            auto lines = cluster_->log_lines(id);
            if (!st || !lines) continue;
            std::map<int, int> executed;
            for (const auto& l : *lines) {
                if (l.status == msg::kStatusExecuted) ++executed[l.seq];
            }
            for (int s = 1; s <= st->last_exec; ++s) {
                CHECK_MESSAGE(executed[s] == 1, "set ", set_num, ": ", id, " seq ", s,
                              " executed ", executed[s], " times (lastExec=", st->last_exec, ")");
            }
        }
    }

    [[nodiscard]] std::string output() const { return buf_.str(); }
    driver::MemCluster& cluster() { return *cluster_; }
    driver::Runner& runner() { return *runner_; }

private:
    std::ostringstream buf_;
    std::unique_ptr<driver::MemCluster> cluster_;
    std::unique_ptr<driver::Runner> runner_;
    std::map<std::string, bool> live_;
};

// new_views_in counts the distinct new-view ballots recorded during one set,
// merged across replicas the way PrintView merges them.
std::size_t new_views_in(driver::MemCluster& cluster, int set_num) {
    std::set<msg::Ballot> ballots;
    for (const auto& id : kNodeIDs) {
        auto vs = cluster.views(id);
        if (!vs) continue;
        for (const auto& v : *vs) {
            if (v.set == set_num) ballots.insert(v.ballot);
        }
    }
    return ballots.size();
}

}  // namespace

TEST_SUITE("integration") {

TEST_CASE("demo.csv runs end to end") {
    auto sets = testcase::parse_file(tests_dir() + "/demo.csv");
    REQUIRE(sets.has_value());
    REQUIRE(sets->size() == 4);

    const std::map<int, std::map<std::string, int>> want = {
        {1, balances({{"A", 9}, {"B", 11}, {"C", 9}, {"D", 11}})},
        {2, balances({{"A", 9}, {"B", 11}, {"C", 9}, {"D", 11}, {"E", 9}, {"F", 11}, {"G", 9},
                      {"H", 11}})},
        {3, balances({{"C", 9}, {"D", 11}, {"E", 9}, {"F", 11}, {"G", 9}, {"H", 11}, {"I", 9},
                      {"J", 11}})},
        // Set 4's two LFs leave only two connected nodes, so its last
        // transaction (J, I, 1) cannot reach a quorum during the set.
        {4, balances({{"I", 9}, {"J", 11}})},
    };

    Harness h;
    for (const auto& s : *sets) {
        h.run_set(s);
        h.check_agreement(s.number);
        h.check_no_gaps(s.number);
        auto it = want.find(s.number);
        if (it != want.end()) h.check_balances(s.number, it->second);
    }
}

TEST_CASE("testcases.csv runs end to end") {
    auto sets = testcase::parse_file(tests_dir() + "/testcases.csv");
    REQUIRE(sets.has_value());
    REQUIRE(sets->size() == 10);

    const auto s1 = balances({{"A", 7}, {"B", 6}, {"C", 9}, {"D", 11}, {"E", 14}, {"F", 8},
                              {"G", 12}, {"H", 8}, {"I", 12}, {"J", 13}});
    const auto s2 = balances({{"A", 7}, {"B", 4}, {"C", 13}, {"D", 11}, {"E", 14}, {"F", 8},
                              {"G", 12}, {"H", 8}, {"I", 14}, {"J", 9}});
    const auto s3 = balances({{"A", 9}, {"B", 1}, {"C", 11}, {"D", 11}, {"E", 14}, {"F", 11},
                              {"G", 12}, {"H", 8}, {"I", 14}, {"J", 9}});
    const auto s4 = balances({{"A", 6}, {"B", 1}, {"C", 11}, {"D", 11}, {"E", 14}, {"F", 11},
                              {"G", 12}, {"H", 11}, {"I", 14}, {"J", 9}});
    const auto s6 = balances({{"A", 2}, {"B", 6}, {"C", 10}, {"D", 11}, {"E", 12}, {"F", 13},
                              {"G", 12}, {"H", 11}, {"I", 12}, {"J", 11}});
    const auto s7 = balances({{"A", 6}, {"B", 6}, {"C", 10}, {"D", 11}, {"E", 12}, {"F", 11},
                              {"G", 11}, {"H", 12}, {"I", 12}, {"J", 9}});
    const auto s8 = balances({{"A", 9}, {"B", 8}, {"C", 8}, {"D", 13}, {"E", 9}, {"F", 11},
                              {"G", 9}, {"H", 14}, {"I", 10}, {"J", 9}});
    const auto s9 = balances({{"A", 10}, {"B", 9}, {"C", 5}, {"D", 14}, {"E", 8}, {"F", 9},
                              {"G", 7}, {"H", 17}, {"I", 12}, {"J", 9}});
    const std::map<int, std::map<std::string, int>> want = {
        {1, s1}, {2, s2}, {3, s3}, {4, s4},
        {5, s4},  // no quorum: nothing can commit during set 5
        {6, s6},  // the set 5 transactions complete here, plus set 6's own
        {7, s7}, {8, s8}, {9, s9},
        // Set 10 is five rotations of a ten-transaction cycle whose net effect
        // on every client is zero.
        {10, s9},
    };

    Harness h;
    for (const auto& s : *sets) {
        h.run_set(s);
        h.check_agreement(s.number);
        h.check_no_gaps(s.number);
        auto it = want.find(s.number);
        if (it != want.end()) h.check_balances(s.number, it->second);
        if (s.number == 6) {
            // The LF in set 6 forces exactly one new election on top of the one
            // the reconnecting nodes already trigger.
            CHECK(new_views_in(h.cluster(), 6) >= 1);
        }
        if (s.number == 9) {
            CHECK(new_views_in(h.cluster(), 9) >= 2);
        }
    }

    // Set 5 has no quorum, so both of its transactions must be recorded as
    // "no reply" rather than hanging the run.
    const std::string out = h.output();
    CHECK(out.find("================ SET 5 ================") != std::string::npos);
    CHECK(out.find("0/2 replied") != std::string::npos);
}

TEST_CASE("the print functions describe a settled system") {
    auto sets = testcase::parse_file(tests_dir() + "/demo.csv");
    REQUIRE(sets.has_value());
    Harness h;
    h.run_set((*sets)[0]);
    h.runner().print_db();
    h.runner().print_status_all();
    h.runner().print_status(1);
    h.runner().print_view();
    h.runner().print_state();
    for (const auto& id : kNodeIDs) h.runner().print_log(id);

    const std::string out = h.output();
    CHECK(out.find("-- PrintDB --") != std::string::npos);
    CHECK(out.find("(* = disconnected)") != std::string::npos);
    CHECK(out.find("-- PrintStatus (all sequence numbers) --") != std::string::npos);
    CHECK(out.find("-- PrintStatus seq=1 --") != std::string::npos);
    CHECK(out.find("-- PrintView --") != std::string::npos);
    CHECK(out.find("total new-view messages since startup:") != std::string::npos);
    CHECK(out.find("-- PrintLog n1 --") != std::string::npos);
    CHECK(out.find("believed leader per client:") != std::string::npos);
    // n4 and n5 are disconnected for set 1 of demo.csv and are marked as such.
    CHECK(out.find("n4* ") != std::string::npos);
    // Every replica that executed the two transfers reports the same totals.
    CHECK(out.find("(total=100)") != std::string::npos);
}

TEST_CASE("the interactive prompt drives sets and the print functions") {
    auto sets = testcase::parse_file(tests_dir() + "/demo.csv");
    REQUIRE(sets.has_value());
    Harness h(*sets);
    std::istringstream in("help\nnext\nprintdb\nprintstatus all\nprintstatus 1\nprintview\n"
                          "printlog n1\nstate\nskip\nbogus\nquit\n");
    h.runner().run(in);
    const std::string out = h.output();
    CHECK(out.find("paxos> ") != std::string::npos);
    CHECK(out.find("commands:") != std::string::npos);
    CHECK(out.find("================ SET 1 ================") != std::string::npos);
    CHECK(out.find("skipping set 2") != std::string::npos);
    CHECK(out.find("unknown command") != std::string::npos);
}

}  // TEST_SUITE
