// Checkpointing (spec bonus 1), in two halves: the replica's own rules, driven
// directly against a Replica with a captured sender, and the whole cluster's
// behaviour, driven through the real driver on the in-memory transport.
#include <map>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "common/sha256.hpp"
#include "doctest/doctest.h"
#include "driver/mem_cluster.hpp"
#include "driver/runner.hpp"
#include "node/replica.hpp"
#include "testcase/testcase.hpp"

using namespace pb;
using node::Replica;

namespace {

const std::vector<std::string> kClients = {"A", "B", "C", "D", "E", "F", "G", "H", "I", "J"};
const std::vector<std::string> kNodeIDs = {"n1", "n2", "n3", "n4", "n5"};
const std::vector<std::string> kUnitClients = {"A", "B", "C", "D", "E"};

std::string tests_dir() { return PB_TESTS_DIR; }

struct Sent {
    std::string to;
    msg::Envelope e;
};

// Rig is a replica plus the log of everything it has sent.
struct Rig {
    Rig(const std::string& id, int period) {
        node::Config c;
        c.id = id;
        c.peers = kNodeIDs;
        c.clients = kUnitClients;
        c.checkpoint_period = period;
        replica = std::make_unique<Replica>(std::move(c));
        replica->set_sender([this](const std::string& to, const msg::Envelope& e) {
            sent.push_back(Sent{to, e});
        });
        replica->set_now(Clock::now());
    }

    void deliver(const msg::Envelope& e) { replica->deliver(e, Clock::now()); }

    [[nodiscard]] bool has_state_request(const std::string& to, int seq) const {
        for (const auto& s : sent) {
            if (s.e.kind == msg::Kind::StateReq && s.e.seq == seq && (to.empty() || s.to == to)) {
                return true;
            }
        }
        return false;
    }

    std::unique_ptr<Replica> replica;
    std::vector<Sent> sent;
};

msg::Request req(const std::string& client, std::int64_t ts, const std::string& from,
                 const std::string& to, int amt) {
    return msg::Request{client, ts, msg::Txn{from, to, amt}, false};
}

msg::Txn txn(const std::string& from, const std::string& to, int amt) {
    return msg::Txn{from, to, amt};
}

std::map<std::string, int> balances(std::initializer_list<std::pair<const char*, int>> over) {
    std::map<std::string, int> m;
    for (const auto& c : kClients) m[c] = 10;
    for (const auto& [k, v] : over) m[k] = v;
    return m;
}

testcase::Set build_set(int number, const std::vector<std::string>& live,
                        const std::vector<msg::Txn>& txns, bool fail_lead_first = false) {
    testcase::Set s;
    s.number = number;
    s.live_nodes = live;
    if (fail_lead_first) {
        testcase::Step lf;
        lf.fail_leader = true;
        s.steps.push_back(lf);
    }
    for (const auto& t : txns) {
        testcase::Step step;
        step.txn = t;
        s.steps.push_back(step);
    }
    return s;
}

bool wait_for(Millis limit, const std::function<bool()>& cond) {
    const auto deadline = Clock::now() + limit;
    while (Clock::now() < deadline) {
        if (cond()) return true;
        std::this_thread::sleep_for(Millis(5));
    }
    return false;
}

// ClusterHarness runs sets through the real driver on an in-process cluster with
// an explicit checkpoint period.
class ClusterHarness {
public:
    explicit ClusterHarness(int period) {
        node::Config cfg;
        cfg.clients = kClients;
        cfg.initial_balance = 10;
        cfg.tick = Millis(10);
        cfg.election_timeout = Millis(150);
        cfg.prepare_quiet = Millis(80);
        cfg.retransmit = Millis(100);
        cfg.sync_every = Millis(200);
        cfg.checkpoint_period = period;
        cluster_ = std::make_unique<driver::MemCluster>(cfg, kNodeIDs);

        driver::Options opts;
        opts.cluster = cluster_.get();
        opts.clients = kClients;
        opts.out = &buf_;
        opts.checkpoint_period = period;
        opts.client_timeout = Millis(500);
        opts.max_sends = 4;
        opts.settle_after_live = Millis(150);
        opts.converge_timeout = Millis(15000);
        runner_ = std::make_unique<driver::Runner>(std::move(opts));
    }

    ~ClusterHarness() {
        cluster_->net().set_hook(nullptr);
        runner_.reset();
        cluster_->close();
    }

    void run_set(const testcase::Set& s) {
        runner_->run_set(s);
        live_.clear();
        for (const auto& id : s.live_nodes) live_[id] = true;
        for (const auto& id : kNodeIDs) {
            if (!live_[id]) continue;
            auto st = cluster_->status(id);
            if (!st || !st->live) live_[id] = false;
        }
    }

    void check_agreement(int set_num) {
        std::map<std::string, int> ref;
        std::string ref_id;
        for (const auto& id : kNodeIDs) {
            if (!live_[id]) continue;
            auto db = cluster_->db(id);
            REQUIRE(db.has_value());
            int total = 0;
            for (const auto& [c, v] : *db) total += v;
            CHECK_MESSAGE(total == 100, "set ", set_num, ": ", id, " total money is ", total);
            if (ref_id.empty()) {
                ref = *db;
                ref_id = id;
                continue;
            }
            CHECK_MESSAGE(*db == ref, "set ", set_num, ": ", ref_id, " and ", id, " disagree");
        }
    }

    void check_balances(const std::map<std::string, int>& want) {
        for (const auto& id : kNodeIDs) {
            if (!live_[id]) continue;
            auto db = cluster_->db(id);
            REQUIRE(db.has_value());
            CHECK_MESSAGE(*db == want, id, " balances = ", msg::format_db(*db), ", want ",
                          msg::format_db(want));
        }
    }

    driver::MemCluster& cluster() { return *cluster_; }
    driver::Runner& runner() { return *runner_; }
    [[nodiscard]] std::string output() const { return buf_.str(); }

private:
    std::ostringstream buf_;
    std::unique_ptr<driver::MemCluster> cluster_;
    std::unique_ptr<driver::Runner> runner_;
    std::map<std::string, bool> live_;
};

}  // namespace

TEST_SUITE("checkpoint") {

// The checkpoint digest agrees between two replicas that executed the same log,
// and changes if either half of the state - the datastore or the last-reply
// table - differs.
TEST_CASE("the state digest covers the whole state") {
    Rig a("n1", 0);
    Rig b("n2", 0);
    const msg::Ballot bal{1, 1};
    const std::vector<msg::Request> rs = {req("A", 1, "A", "B", 2), req("B", 2, "B", "C", 1)};
    for (std::size_t i = 0; i < rs.size(); ++i) {
        a.replica->commit_value(bal, static_cast<int>(i) + 1, rs[i]);
        b.replica->commit_value(bal, static_cast<int>(i) + 1, rs[i]);
    }
    a.replica->try_execute();
    b.replica->try_execute();
    CHECK_MESSAGE(a.replica->state_digest() == b.replica->state_digest(),
                  "two replicas with the same state disagree");
    CHECK(a.replica->state_digest().size() == 64);

    // A different datastore, and a different last-reply table, each change it.
    Rig c("n3", 0);
    for (std::size_t i = 0; i < rs.size(); ++i) {
        c.replica->commit_value(bal, static_cast<int>(i) + 1, rs[i]);
    }
    c.replica->try_execute();
    REQUIRE(c.replica->state_digest() == a.replica->state_digest());
    c.replica->commit_value(bal, 3, req("C", 3, "C", "D", 1));
    c.replica->try_execute();
    CHECK_MESSAGE(c.replica->state_digest() != a.replica->state_digest(),
                  "the digest must cover the datastore and the last-reply table");
}

// SHA-256 itself, against the two standard test vectors, so a digest mismatch
// between replicas can never be blamed on the hash.
TEST_CASE("sha256 matches the published test vectors") {
    CHECK(sha256_hex("") ==
          "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
    CHECK(sha256_hex("abc") ==
          "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    CHECK(sha256_hex("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq") ==
          "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1");
    // One byte over a block boundary, which exercises the two-block tail.
    CHECK(sha256_hex(std::string(56, 'a')) ==
          "b35439a4ac6f0948b6d6f9e3c6af0f5f590ce20f1bde7090ef7970686ec6738a");
}

// The leader side: after a whole period of executed requests it broadcasts
// <CHECKPOINT, n, d>, and installing its own checkpoint discards the log entries
// the checkpoint covers while PrintStatus still reports them as executed.
TEST_CASE("the leader checkpoints and discards what it covers") {
    Rig r("n1", 2);
    r.replica->set_is_leader(true);
    r.replica->set_view(msg::Ballot{1, 1});
    r.replica->commit_value(msg::Ballot{1, 1}, 1, req("A", 1, "A", "B", 1));
    r.replica->commit_value(msg::Ballot{1, 1}, 2, req("B", 2, "B", "C", 1));
    r.replica->try_execute();

    REQUIRE(r.replica->checkpoint_seq() == 2);
    const msg::Envelope* cp = nullptr;
    for (const auto& s : r.sent) {
        if (s.e.kind == msg::Kind::Checkpoint) cp = &s.e;
    }
    REQUIRE_MESSAGE(cp != nullptr, "no CHECKPOINT was broadcast");
    CHECK(cp->seq == 2);
    CHECK(cp->digest == r.replica->checkpoint_digest());
    CHECK_MESSAGE(r.replica->log().empty(), "the log still holds entries below the checkpoint");
    CHECK(r.replica->seq_status(1) == msg::kStatusExecuted);
    REQUIRE(r.replica->checkpoints().size() == 1);
    CHECK(r.replica->checkpoints()[0].how == "made");

    // A third request checkpoints again only after another full period.
    r.replica->commit_value(msg::Ballot{1, 1}, 3, req("C", 3, "C", "D", 1));
    r.replica->try_execute();
    CHECK_MESSAGE(r.replica->checkpoint_seq() == 2, "the next checkpoint must wait for 4");
}

// The verification path: a checkpoint for a sequence number this replica has
// executed, but with a digest that does not match its own state, is not
// installed - the replica asks for a state transfer instead.
TEST_CASE("a checkpoint whose digest does not match asks for the state") {
    Rig r("n2", 0);
    r.replica->commit_value(msg::Ballot{1, 1}, 1, req("A", 1, "A", "B", 1));
    r.replica->try_execute();

    msg::Envelope bad;
    bad.kind = msg::Kind::Checkpoint;
    bad.from = "n1";
    bad.seq = 1;
    bad.digest = std::string(64, 'f');
    r.deliver(bad);
    CHECK_MESSAGE(r.replica->checkpoint_seq() == 0,
                  "a checkpoint whose digest does not match must not be installed");
    CHECK_MESSAGE(r.has_state_request("n1", 1), "expected a STATE-REQUEST for seq 1 to n1");

    // The matching digest is installed.
    r.sent.clear();
    msg::Envelope good = bad;
    good.digest = r.replica->state_digest();
    r.deliver(good);
    CHECK(r.replica->checkpoint_seq() == 1);
    REQUIRE(!r.replica->checkpoints().empty());
    CHECK(r.replica->checkpoints().back().how == "verified");
}

// The other side of a checkpoint: a replica that is behind fetches the state
// instead of the log, installs it and continues from n+1.
TEST_CASE("a replica behind the checkpoint catches up by state transfer") {
    Rig r("n3", 0);

    msg::Envelope cp;
    cp.kind = msg::Kind::Checkpoint;
    cp.from = "n1";
    cp.seq = 4;
    cp.digest = "d4";
    r.deliver(cp);
    REQUIRE_MESSAGE(r.has_state_request("n1", 4),
                    "a replica behind the checkpoint must ask for the state");
    REQUIRE(r.replica->checkpoint_seq() == 0);
    REQUIRE(r.replica->last_exec() == 0);

    msg::Envelope st;
    st.kind = msg::Kind::StateResp;
    st.from = "n1";
    st.seq = 4;
    st.digest = "d4";
    st.balances = {{"A", 6}, {"B", 14}, {"C", 10}, {"D", 10}, {"E", 10}};
    st.replies = {{"A", 2, msg::kResultSuccess, {}}, {"B", 3, msg::kResultFailed, {}}};
    r.deliver(st);
    CHECK(r.replica->last_exec() == 4);
    CHECK(r.replica->checkpoint_seq() == 4);
    CHECK(r.replica->balances().at("A") == 6);
    CHECK(r.replica->balances().at("B") == 14);
    REQUIRE(!r.replica->checkpoints().empty());
    CHECK(r.replica->checkpoints().back().how == "state transfer");

    // It continues from n+1: the next committed instance executes, and the
    // transferred reply table is respected (B's ts=3 is already answered).
    r.replica->commit_value(msg::Ballot{1, 1}, 5, req("C", 9, "C", "D", 2));
    r.replica->try_execute();
    CHECK(r.replica->last_exec() == 5);
    CHECK(r.replica->balances().at("C") == 8);
}

// The serving side: a replica that has executed far enough answers a
// STATE-REQUEST with its state, and answers a SYNC for instances it has
// checkpointed away with the checkpoint, so the node behind fetches the state
// rather than the log.
TEST_CASE("a replica serves state and redirects old syncs to the checkpoint") {
    Rig r("n1", 2);
    r.replica->set_is_leader(true);
    r.replica->set_view(msg::Ballot{1, 1});
    r.replica->commit_value(msg::Ballot{1, 1}, 1, req("A", 1, "A", "B", 1));
    r.replica->commit_value(msg::Ballot{1, 1}, 2, req("B", 2, "B", "C", 1));
    r.replica->try_execute();
    r.sent.clear();

    msg::Envelope want;
    want.kind = msg::Kind::StateReq;
    want.from = "n4";
    want.seq = 2;
    r.deliver(want);
    const msg::Envelope* resp = nullptr;
    for (const auto& s : r.sent) {
        if (s.e.kind == msg::Kind::StateResp && s.to == "n4") resp = &s.e;
    }
    REQUIRE_MESSAGE(resp != nullptr, "expected a STATE-RESPONSE to n4");
    CHECK(resp->seq == 2);
    CHECK(resp->balances.at("A") == 9);
    CHECK(resp->replies.size() == 2);

    r.sent.clear();
    msg::Envelope sync;
    sync.kind = msg::Kind::Sync;
    sync.from = "n4";
    sync.from_seq = 1;
    r.deliver(sync);
    bool offered = false;
    for (const auto& s : r.sent) {
        if (s.e.kind == msg::Kind::Checkpoint && s.e.seq == 2) offered = true;
        CHECK_MESSAGE(s.e.kind != msg::Kind::SyncResp,
                      "a SYNC below the checkpoint cannot be served from the log");
    }
    CHECK_MESSAGE(offered, "expected the checkpoint to be offered instead");
}

// The election side: promises carry the sender's checkpoint, the new leader
// takes the highest one in its quorum, builds the new-view only above it, and
// fetches that state itself if it is behind.
TEST_CASE("a new view starts above the quorum's highest checkpoint") {
    Rig r("n3", 0);
    const msg::Ballot old{1, 2};
    r.replica->set_election(msg::Ballot{2, 3},
                            {{"n1", {{{old, 6, req("A", 1, "A", "B", 1)}}, 5}},
                             {"n2", {{}, 5}},
                             {"n3", {{}, 0}}});
    r.replica->become_leader();

    const auto& views = r.replica->recorded_views();
    REQUIRE(views.size() == 1);
    REQUIRE(views[0].entries.size() == 1);
    CHECK(views[0].entries[0].seq == 6);
    CHECK(views[0].chk_seq == 5);
    CHECK(r.replica->next_seq() == 7);
    CHECK_MESSAGE(r.has_state_request("", 5),
                  "the new leader is behind the quorum's checkpoint and must fetch it");
    for (const auto& s : r.sent) {
        if (s.e.kind == msg::Kind::NewView) {
            CHECK_MESSAGE(s.e.chk_seq == 5, "the NEW-VIEW must carry the checkpoint");
        }
    }
}

// One period's worth of transactions: the leader publishes a checkpoint and
// every backup verifies the digest against the state it executed itself.
TEST_CASE("checkpoints agree across replicas") {
    ClusterHarness h(3);
    h.run_set(build_set(1, kNodeIDs, {txn("A", "B", 1), txn("C", "D", 1), txn("E", "F", 1)}));
    h.check_agreement(1);

    REQUIRE(wait_for(Millis(10000), [&] {
        for (const auto& id : kNodeIDs) {
            auto cps = h.cluster().checkpoints(id);
            if (!cps || cps->empty() || cps->back().seq != 3) return false;
        }
        return true;
    }));

    int made = 0;
    int verified = 0;
    std::string digest;
    for (const auto& id : kNodeIDs) {
        auto cps = h.cluster().checkpoints(id);
        REQUIRE(cps.has_value());
        const auto& last = cps->back();
        if (digest.empty()) {
            digest = last.digest;
        } else {
            CHECK_MESSAGE(last.digest == digest, id, " holds a different digest at seq ",
                          last.seq);
        }
        if (last.how == "made") ++made;
        if (last.how == "verified") ++verified;
    }
    CHECK_MESSAGE(made == 1, made, " replicas made the checkpoint, want exactly the leader");
    CHECK_MESSAGE(verified == static_cast<int>(kNodeIDs.size()) - 1, verified,
                  " replicas verified the digest against their own state");

    // The instances the checkpoint covers are gone from every log, but their
    // status is still reported as executed.
    for (const auto& id : kNodeIDs) {
        auto lines = h.cluster().log_lines(id);
        REQUIRE(lines.has_value());
        for (const auto& l : *lines) {
            CHECK_MESSAGE(l.seq > 3, id, " still holds seq ", l.seq, " below the checkpoint");
        }
        auto s = h.cluster().seq_status(id, 2);
        CHECK_MESSAGE(s.value_or("?") == msg::kStatusExecuted, id,
                      " reports the wrong status for a checkpointed sequence number");
    }

    // --auto prints the section only because a period was asked for.
    h.runner().print_checkpoints();
    CHECK(h.output().find("-- PrintCheckpoints --") != std::string::npos);
    CHECK(h.output().find("in force n=3") != std::string::npos);
}

// One replica is disconnected for a whole set. When it comes back its peers have
// checkpointed the instances it missed away, so it has to fetch the state rather
// than replay the log.
TEST_CASE("a disconnected replica catches up with a state transfer") {
    ClusterHarness h(3);
    std::mutex mu;
    int state_responses = 0;
    int old_sync_entries = 0;
    h.cluster().net().set_hook([&](const std::string& to, const msg::Envelope& e) {
        if (to != "n5") return true;
        std::lock_guard lk(mu);
        if (e.kind == msg::Kind::StateResp) {
            ++state_responses;
        } else if (e.kind == msg::Kind::SyncResp) {
            for (const auto& en : e.entries) {
                if (en.seq <= 3) ++old_sync_entries;
            }
        }
        return true;
    });

    h.run_set(build_set(1, {"n1", "n2", "n3", "n4"},
                        {txn("A", "B", 1), txn("C", "D", 1), txn("E", "F", 1), txn("G", "H", 1),
                         txn("I", "J", 1), txn("B", "A", 1)}));
    h.run_set(build_set(2, kNodeIDs, {txn("D", "C", 1)}));
    h.check_agreement(2);

    CHECK(wait_for(Millis(15000), [&] {
        auto a = h.cluster().status("n1");
        auto b = h.cluster().status("n5");
        return a && b && a->last_exec == b->last_exec && b->last_exec >= 7;
    }));

    int got = 0;
    int old = 0;
    {
        std::lock_guard lk(mu);
        got = state_responses;
        old = old_sync_entries;
    }
    CHECK_MESSAGE(got > 0, "n5 never received a STATE-RESPONSE; it did not catch up by state");
    CHECK_MESSAGE(old == 0, "n5 received ", old, " log entries at or below the checkpoint");

    auto cps = h.cluster().checkpoints("n5");
    REQUIRE(cps.has_value());
    REQUIRE(!cps->empty());
    const int last = cps->back().seq;
    CHECK_MESSAGE(last >= 6, "n5's checkpoint is at ", last, ", want at least 6");
    auto lines = h.cluster().log_lines("n5");
    REQUIRE(lines.has_value());
    for (const auto& l : *lines) {
        CHECK_MESSAGE(l.seq > last, "n5 holds seq ", l.seq, " at or below its checkpoint ", last);
    }
    h.check_balances(balances({{"E", 9}, {"F", 11}, {"G", 9}, {"H", 11}, {"I", 9}, {"J", 11}}));
}

// The leader is failed once a checkpoint is in place: the new leader must build
// its new-view from the highest checkpoint in its promise quorum upwards, not
// from sequence number 1.
TEST_CASE("a new view after a checkpoint starts above it") {
    ClusterHarness h(3);
    h.run_set(build_set(1, kNodeIDs, {txn("A", "B", 1), txn("C", "D", 1), txn("E", "F", 1)}));
    REQUIRE(wait_for(Millis(10000), [&] {
        for (const auto& id : kNodeIDs) {
            auto cps = h.cluster().checkpoints(id);
            if (!cps || cps->empty() || cps->back().seq != 3) return false;
        }
        return true;
    }));

    h.run_set(build_set(2, kNodeIDs, {txn("G", "H", 1)}, /*fail_lead_first=*/true));
    h.check_agreement(2);

    msg::ViewRecord newest;
    for (const auto& id : kNodeIDs) {
        auto vs = h.cluster().views(id);
        if (!vs) continue;
        for (const auto& v : *vs) {
            if (v.ballot.cmp(newest.ballot) > 0) newest = v;
        }
    }
    REQUIRE_MESSAGE(!newest.ballot.is_zero(), "no new-view was recorded");
    CHECK_MESSAGE(newest.chk_seq == 3, "the new-view was built above checkpoint ", newest.chk_seq);
    for (const auto& e : newest.entries) {
        CHECK_MESSAGE(e.seq > 3, "the new-view still carries seq ", e.seq,
                      ", which the checkpoint covers");
    }

    // Set 2's transaction lands right above the checkpoint. Ask the new leader:
    // the old one was disconnected by the LF before it saw any of it.
    auto lines = h.cluster().log_lines(newest.ballot.leader_id());
    REQUIRE(lines.has_value());
    bool found = false;
    for (const auto& l : *lines) {
        if (!l.req.noop && l.req.txn == txn("G", "H", 1)) {
            found = true;
            CHECK_MESSAGE(l.seq == 4, "set 2's transaction is at seq ", l.seq,
                          ", want 4 (just above the checkpoint)");
        }
    }
    CHECK_MESSAGE(found, "set 2's transaction is not in the new leader's log");
}

// The whole supplied test file with a checkpoint every three requests.
// Checkpointing must not change a single result.
TEST_CASE("testcases.csv with a checkpoint every three requests") {
    auto sets = testcase::parse_file(tests_dir() + "/testcases.csv");
    REQUIRE(sets.has_value());
    ClusterHarness h(3);
    for (const auto& s : *sets) {
        h.run_set(s);
        h.check_agreement(s.number);
    }
    h.check_balances(balances({{"A", 10}, {"B", 9}, {"C", 5}, {"D", 14}, {"E", 8}, {"F", 9},
                               {"G", 7}, {"H", 17}, {"I", 12}, {"J", 9}}));
    for (const auto& id : kNodeIDs) {
        auto cps = h.cluster().checkpoints(id);
        REQUIRE(cps.has_value());
        CHECK_MESSAGE(!cps->empty(), id, " took no checkpoint during the run");
    }
}

}  // TEST_SUITE
