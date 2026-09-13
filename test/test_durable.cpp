#include "doctest.h"

#include <filesystem>
#include <fstream>
#include <sstream>
#include <thread>

#include "client/client.hpp"
#include "common/proc.hpp"
#include "driver/driver.hpp"
#include "helpers.hpp"
#include "sqlite3.h"

namespace store {
struct DurableTestAccess {
    static void sql(Store& s, const char* sql) { s.exec(sql); }
    static void hook(Store& s, int (*fn)(void*), void* arg = nullptr) {
        sqlite3_commit_hook(s.db_, fn, arg);
    }
};
}

namespace {
node::Options options(const std::string& dir, const std::string& id = "n4", bool resume = false) {
    node::Options o;
    o.id = id; o.dir = dir; o.durable = true; o.resume = resume;
    o.config.items = 30;
    return o;
}
msg::Txn txn() {
    msg::Txn t;
    t.id = "durable-client:1"; t.client = "client";
    t.sender = 1; t.receiver = 11; t.amount = 1;
    return t;
}
void leader(node::Node& n) {
    n.is_leader_ = true; n.leader_ = n.id_; n.ballot_ = {1, n.idx_}; n.promised_ = n.ballot_;
}
void chosen(node::Node& n, msg::Phase phase, bool second = false) {
    msg::Entry e;
    e.seq = 1; e.phase = phase; e.second = second; e.committed = true;
    e.ballot = {1, n.idx_}; e.txn = txn();
    msg::Message m;
    m.kind = msg::Kind::Commit; m.from = n.id_; m.ballot = e.ballot; m.entries = {e}; m.epoch = n.cfg_.epoch;
    n.handle(m);
}
struct Capture : transport::Transport {
    std::vector<msg::Message> messages;
    void send(const std::string&, msg::Message m) override { messages.push_back(std::move(m)); }
    void close() override {}
    std::string addr() const override { return "capture"; }
};
// A child blocks exactly at a real SQLite commit hook or the first dependent
// transport send. The parent kills it while blocked, without Node/Store cleanup.
struct CrashTransport : Capture {
    std::string marker;
    msg::Kind boundary = msg::Kind::Unknown;
    bool armed = false;
    static void reached(const std::string& marker) {
        { std::ofstream out(marker); out << "boundary reached"; }
        for (;;) { std::this_thread::sleep_for(std::chrono::seconds(1)); }
    }
    void send(const std::string& to, msg::Message m) override {
        if (armed && m.kind == boundary) { reached(marker); }
        Capture::send(to, std::move(m));
    }
};
struct DurableCluster {
    transport::MemNet net;
    std::vector<std::unique_ptr<node::Node>> nodes;
    std::vector<std::unique_ptr<transport::Mem>> transports;
    std::unique_ptr<client::Client> cl;

    DurableCluster(const std::string& dir, bool resume) {
        for (int i = 1; i <= 9; ++i) {
            auto o = options(dir, msg::node_id(i), resume);
            o.timers = test::fast_timers(); o.timers.prepared = std::chrono::seconds(30);
            auto made = node::Node::create(o);
            REQUIRE_MESSAGE(made.has_value(), made.error_or(std::string{}));
            auto* raw = made->get();
            auto tr = transport::Mem::create(net, raw->id_, [raw](msg::Message&& m) { raw->deliver(std::move(m)); });
            REQUIRE(tr.has_value());
            raw->set_transport(tr->get());
            nodes.push_back(std::move(*made)); transports.push_back(std::move(*tr));
        }
        client::Options co; co.config.items = 30; co.retries = 1;
        co.timeout = std::chrono::milliseconds(500); co.fresh_incarnation = true;
        cl = std::make_unique<client::Client>(co);
        auto tr = transport::Mem::create(net, client::kEndpoint, [this](msg::Message&& m) { cl->deliver(std::move(m)); });
        REQUIRE(tr.has_value()); cl->set_transport(tr->get()); transports.push_back(std::move(*tr));
        for (auto& n : nodes) { n->start(); }
        cl->start();
    }
    ~DurableCluster() {
        for (auto& tr : transports) { tr->close(); }
        cl->stop();
        for (auto& n : nodes) { n->stop(); }
    }
    bool prepared(const std::string& id) {
        bool all = true;
        for (std::size_t i = 0; i < 6; ++i) {
            auto& n = *nodes[i];
            n.run_on_loop([&] { all = all && n.wal_.contains(id) && !n.locks_.empty() && n.ca_done_.empty(); });
        }
        return all;
    }
    bool finalized(const std::string& id) {
        bool all = true;
        std::string decision;
        for (std::size_t i = 0; i < 6; ++i) {
            auto& n = *nodes[i];
            n.run_on_loop([&] {
                if (!n.done_.contains(id)) { all = false; return; }
                const auto status = n.done_.at(id).status;
                if (decision.empty()) { decision = status; }
                const bool committed = status == msg::kStatusSuccess;
                all = all && n.wal_.empty() && n.locks_.empty()
                    && (committed || status == msg::kStatusAborted) && status == decision
                    && n.db_->read(i < 3 ? 1 : 11) == (committed ? (i < 3 ? 9 : 11) : 10);
            });
        }
        return all;
    }
};
void kill_at_boundary(const std::string& dir, const std::string& scenario) {
    common::ProcessGroup child;
    const auto spawned = child.spawn(common::executable_path(), {"--durable-child", dir, scenario});
    REQUIRE_MESSAGE(spawned.has_value(), spawned.error_or(std::string{}));
    const auto marker = std::filesystem::path(dir) / "boundary";
    const auto deadline = common::Clock::now() + std::chrono::seconds(10);
    while (!std::filesystem::exists(marker) && common::Clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    const bool reached = std::filesystem::exists(marker);
    child.kill_all();
    REQUIRE_MESSAGE(reached, scenario);
}
}

int durable_child(const std::string& dir, const std::string& scenario) {
    auto made = node::Node::create(options(dir));
    if (!made) { return 2; }
    auto& n = **made;
    CrashTransport tr;
    tr.marker = (std::filesystem::path(dir) / "boundary").string();
    n.set_transport(&tr);
    if (scenario == "reply") {
        leader(n); n.quorum_ = 1;
        tr.armed = true; tr.boundary = msg::Kind::Reply;
        msg::Message request; request.kind = msg::Kind::Request; request.txn = txn();
        request.txn.sender = 11; request.txn.receiver = 12;
        n.handle(request);
    } else if (scenario == "promise" || scenario == "issued" || scenario == "accepted") {
        tr.armed = true;
        if (scenario == "issued") {
            tr.boundary = msg::Kind::Prepare;
            n.durable_event([&] { n.start_election(); });
        } else {
            msg::Message m;
            m.from = "n5"; m.ballot = {7, 5};
            m.kind = scenario == "promise" ? msg::Kind::Prepare : msg::Kind::Accept;
            tr.boundary = scenario == "promise" ? msg::Kind::Promise : msg::Kind::Accepted;
            if (scenario == "accepted") {
                msg::Entry e; e.seq = 1; e.phase = msg::Phase::Prep; e.txn = txn(); e.ballot = m.ballot;
                m.seq = 1; m.entries = {e}; m.phase = e.phase; m.txn = e.txn;
            }
            n.handle(m);
        }
    } else {
        leader(n);
        const bool finalize = scenario.starts_with("abort") || scenario.starts_with("commit");
        if (finalize) { chosen(n, msg::Phase::Prep); }
        if (scenario.ends_with("before")) {
            store::DurableTestAccess::hook(*n.db_, +[](void* arg) -> int {
                CrashTransport::reached(*static_cast<std::string*>(arg));
                return 0;
            }, &tr.marker);
        } else {
            tr.boundary = finalize ? msg::Kind::TPCAck : msg::Kind::TPCPrepared;
            tr.armed = true;
        }
        chosen(n, finalize ? (scenario.starts_with("abort") ? msg::Phase::Abrt : msg::Phase::Cmt) : msg::Phase::Prep, finalize);
    }
    return 3; // A missing boundary is a failed test, never an implicit pass.
}

TEST_SUITE("durable") {
    TEST_CASE("durable: resume commands recover saved failed replicas without flushing") {
        test::TempDir dir;
        {
            DurableCluster cluster(dir.str(), false);
            msg::Message fail; fail.kind = msg::Kind::AdminFail;
            const auto reply = cluster.cl->admin("n4", fail);
            REQUIRE(reply.has_value()); REQUIRE(reply->ok);
        }
        DurableCluster resumed(dir.str(), true);
        bool failed = false;
        resumed.nodes[3]->run_on_loop([&] { failed = resumed.nodes[3]->failed_; });
        REQUIRE(failed);
        std::ostringstream out;
        driver::Options o; o.cl = resumed.cl.get(); o.out = &out;
        driver::Driver d(o);
        std::istringstream commands("recover n4\nfail n99\nbench\nquit\n");
        REQUIRE(d.resume_session(false, commands).has_value());
        resumed.nodes[3]->run_on_loop([&] { failed = resumed.nodes[3]->failed_; });
        CHECK_FALSE(failed);
        CHECK(out.str().find("recover n4: recovered") != std::string::npos);
        CHECK(out.str().find("registered node ID required") != std::string::npos);
        CHECK(out.str().find("resume mode does not reset") != std::string::npos);
    }
    TEST_CASE("durable: all replicas restart with unresolved prepare and normal elections and retries finish 2PC") {
        test::TempDir dir;
        msg::Txn request;
        {
            DurableCluster cluster(dir.str(), false);
            cluster.net.set_filter([](const std::string&, const msg::Message& m) { return m.kind != msg::Kind::TPCPrepared; });
            request = cluster.cl->next_txn(1, 11, 1, false);
            const auto outcome = cluster.cl->do_txn(request);
            CHECK(outcome.status == msg::kStatusNoReply);
            const auto deadline = common::Clock::now() + std::chrono::seconds(8);
            while (!cluster.prepared(request.id) && common::Clock::now() < deadline) {
                std::this_thread::sleep_for(std::chrono::milliseconds(20));
            }
            REQUIRE(cluster.prepared(request.id));
            // Destruction closes all replicas, transports, and SQLite handles.
            // This complements the abrupt commit-boundary child-process tests.
        }
        DurableCluster resumed(dir.str(), true);
        const auto deadline = common::Clock::now() + std::chrono::seconds(15);
        while (!resumed.finalized(request.id) && common::Clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        REQUIRE(resumed.finalized(request.id));
        // No injected leader or decision: the restored 2PC retry state and
        // new Paxos elections alone completed the transaction above.
        const auto retried = resumed.cl->do_txn(request);
        CHECK((retried.status == msg::kStatusSuccess || retried.status == msg::kStatusAborted));
        CHECK(resumed.finalized(request.id));
    }
    TEST_CASE("durable: abrupt termination preserves promises issued ballots and accepted values before send") {
        for (const std::string scenario : {"promise", "issued", "accepted"}) {
            CAPTURE(scenario);
            test::TempDir dir;
            kill_at_boundary(dir.str(), scenario);
            auto made = node::Node::create(options(dir.str(), "n4", true));
            REQUIRE_MESSAGE(made.has_value(), made.error_or(std::string{}));
            auto& n = **made;
            CHECK_FALSE(n.is_leader_); CHECK_FALSE(n.candidate_);
            CHECK(n.promises_.empty()); CHECK(n.votes_.empty()); CHECK(n.reads_.empty());
            if (scenario == "issued") {
                CHECK(n.promised_.round == 1);
                n.durable_event([&] { n.start_election(); });
                CHECK(n.promised_.round > 1);
            } else {
                CHECK(n.promised_ == msg::Ballot{7, 5});
                Capture tr; n.set_transport(&tr);
                msg::Message lower; lower.kind = msg::Kind::Prepare; lower.from = "n6"; lower.ballot = {6, 6};
                n.handle(lower);
                CHECK(n.promised_ == msg::Ballot{7, 5});
                for (const auto& m : tr.messages) { CHECK(m.kind != msg::Kind::Promise); }
            }
            if (scenario == "accepted") {
                REQUIRE(n.seq_log_.contains(1));
                CHECK(n.seq_log_.at(1).txn.id == txn().id);
                CHECK_FALSE(n.seq_log_.at(1).committed);
                CHECK(n.next_seq_ == 1); CHECK(n.max_seq_ == 1);
            }
        }
    }

    TEST_CASE("durable: killed client reply recovers its saved result and same ID does not debit again") {
        test::TempDir dir;
        kill_at_boundary(dir.str(), "reply");
        auto made = node::Node::create(options(dir.str(), "n4", true));
        REQUIRE_MESSAGE(made.has_value(), made.error_or(std::string{}));
        auto& n = **made;
        REQUIRE(n.done_.contains(txn().id));
        CHECK(n.done_.at(txn().id).status == msg::kStatusSuccess);
        CHECK(n.db_->read(11) == 9); CHECK(n.db_->read(12) == 11);
        Capture tr; n.set_transport(&tr);
        msg::Message request; request.kind = msg::Kind::Request; request.txn = txn();
        request.txn.sender = 11; request.txn.receiver = 12;
        n.handle(request);
        REQUIRE(tr.messages.size() == 1);
        CHECK(tr.messages.front().kind == msg::Kind::Reply);
        CHECK(tr.messages.front().status == msg::kStatusSuccess);
        CHECK(n.last_exec_ == 1); CHECK(n.db_->read(11) == 9); CHECK(n.db_->read(12) == 11);
    }

    TEST_CASE("durable: killed prepare and finalization atomically recover balances undo locks and outcome") {
        for (const std::string scenario : {"prepare-before", "prepare-after", "abort-before", "abort-after", "commit-before", "commit-after"}) {
            CAPTURE(scenario);
            test::TempDir dir;
            kill_at_boundary(dir.str(), scenario);
            auto made = node::Node::create(options(dir.str(), "n4", true));
            REQUIRE_MESSAGE(made.has_value(), made.error_or(std::string{}));
            auto& n = **made;
            const bool untouched = scenario == "prepare-before";
            const bool finished = scenario == "abort-after" || scenario == "commit-after";
            CHECK(n.db_->read(11) == (untouched || scenario == "abort-after" ? 10 : 11));
            CHECK(n.last_exec_ == (untouched ? 0 : 1));
            CHECK(n.wal_.empty() == (untouched || finished));
            CHECK(n.locks_.empty() == (untouched || finished));
            CHECK(n.ca_done_.contains(1) == finished);
            if (!untouched && !finished) {
                REQUIRE(n.parts_.contains(txn().id));
                CHECK(n.parts_.at(txn().id).prepared);
                // Expiring a recovered participant timeout cannot invent ABORT.
                leader(n);
                n.durable_event([&] { n.tick_participants(common::Clock::now() + std::chrono::hours(1)); });
                CHECK_FALSE(n.wal_.empty()); CHECK(n.db_->read(11) == 11);
                chosen(n, msg::Phase::Cmt, true);
                CHECK(n.ca_done_.contains(1)); CHECK(n.wal_.empty()); CHECK(n.locks_.empty());
                CHECK(n.db_->read(11) == 11);
                chosen(n, msg::Phase::Cmt, true);
                chosen(n, msg::Phase::Prep);
                CHECK(n.db_->read(11) == 11); // both replayed rounds are idempotent
            }
            if (finished) {
                REQUIRE(n.done_.contains(txn().id));
                CHECK(n.done_.at(txn().id).status == (scenario == "abort-after" ? msg::kStatusAborted : msg::kStatusSuccess));
                chosen(n, scenario == "abort-after" ? msg::Phase::Abrt : msg::Phase::Cmt, true);
                CHECK(n.db_->read(11) == (scenario == "abort-after" ? 10 : 11));
            }
        }
    }

    TEST_CASE("durable: second round arriving before prepare is a valid restart image") {
        test::TempDir dir;
        auto made = node::Node::create(options(dir.str())); REQUIRE(made.has_value());
        chosen(**made, msg::Phase::Cmt, true);
        REQUIRE((*made)->ca_log_.contains(1)); REQUIRE((*made)->max_seq_ == 0);
        made->reset();
        made = node::Node::create(options(dir.str(), "n4", true));
        REQUIRE_MESSAGE(made.has_value(), made.error_or(std::string{}));
        CHECK((*made)->ca_log_.at(1).committed);
        chosen(**made, msg::Phase::Prep);
        CHECK((*made)->db_->read(11) == 11); CHECK((*made)->ca_done_.contains(1));
        CHECK((*made)->wal_.empty());
    }

    TEST_CASE("durable: failed commit suppresses protocol and admin success and restores state") {
        test::TempDir dir;
        auto made = node::Node::create(options(dir.str())); REQUIRE(made.has_value());
        auto& n = **made; leader(n); Capture tr; n.set_transport(&tr);
        store::DurableTestAccess::hook(*n.db_, +[](void*) { return 1; });
        chosen(n, msg::Phase::Prep);
        CHECK_FALSE(n.storage_fault_.empty()); CHECK(n.last_exec_ == 0);
        CHECK(n.seq_log_.empty()); CHECK(n.wal_.empty()); CHECK(n.locks_.empty());
        CHECK(n.db_->read(11) == 10); CHECK(n.db_->get(11) == 10); CHECK(tr.messages.empty());
        msg::Message flush; flush.kind = msg::Kind::AdminFlush; flush.from = "admin";
        flush.config = n.cfg_; flush.config.epoch = 9;
        n.handle(flush);
        REQUIRE(tr.messages.size() == 1); CHECK_FALSE(tr.messages.back().ok);
        CHECK(n.cfg_.epoch == 0); CHECK(n.db_->read(11) == 10);
        store::DurableTestAccess::hook(*n.db_, nullptr);
        n.handle(flush);
        CHECK(tr.messages.back().ok); CHECK(n.cfg_.epoch == 9);
        made->reset();
        made = node::Node::create(options(dir.str(), "n4", true)); REQUIRE(made.has_value());
        CHECK((*made)->cfg_.epoch == 9); CHECK((*made)->storage_fault_.empty());
    }

    TEST_CASE("durable: resume refuses missing mismatched and corrupt state without resetting balances") {
        for (const std::string fault : {"missing", "identity", "version", "checksum", "mapping", "topology"}) {
            CAPTURE(fault);
            test::TempDir dir;
            if (fault == "missing") {
                CHECK_FALSE(node::Node::create(options(dir.str(), "n4", true)).has_value());
                continue;
            }
            auto made = node::Node::create(options(dir.str())); REQUIRE(made.has_value());
            auto& n = **made;
            chosen(n, msg::Phase::Prep);
            if (fault == "identity") { store::DurableTestAccess::sql(*n.db_, "UPDATE durable_state SET node='n5';"); }
            if (fault == "version") { store::DurableTestAccess::sql(*n.db_, "UPDATE durable_state SET version=99;"); }
            if (fault == "checksum") { store::DurableTestAccess::sql(*n.db_, "UPDATE durable_state SET state=zeroblob(length(state));"); }
            if (fault == "mapping") { n.durable_event([&] { n.cfg_.overrides[31] = 99; }); }
            made->reset();
            auto o = options(dir.str(), "n4", true);
            if (fault == "topology") { o.config.items = 300; }
            CHECK_FALSE(node::Node::create(o).has_value());
            auto db = store::Store::open(dir.str(), "n4", true, true); REQUIRE(db.has_value());
            CHECK((*db)->read(11) == 11);
        }
    }

    TEST_CASE("durable: restored mapping epoch modified records and read probes keep their identity") {
        test::TempDir dir;
        auto made = node::Node::create(options(dir.str())); REQUIRE(made.has_value());
        auto& n = **made;
        n.durable_event([&] {
            n.cfg_.epoch = 5; n.cfg_.overrides[12] = 1; n.read_probe_ = 73;
            n.db_->put({{11, 42}}); n.failed_ = true;
            msg::Message pending; pending.kind = msg::Kind::Request; pending.txn = txn();
            for (int i = 0; i < 4097; ++i) { n.buffer(pending); }
        });
        CHECK(n.pending_.size() == 4096);
        made->reset();
        made = node::Node::create(options(dir.str(), "n4", true)); REQUIRE(made.has_value());
        CHECK((*made)->cfg_.epoch == 5); CHECK((*made)->cfg_.overrides.at(12) == 1);
        CHECK((*made)->read_probe_ == 73); CHECK((*made)->pending_.size() == 4096);
        CHECK((*made)->failed_); CHECK((*made)->db_->modified() == std::vector<int>{11});
        client::Options co; co.fresh_incarnation = true;
        client::Client a(co), b(co);
        CHECK(a.next_txn(1, 2, 1, false).id != b.next_txn(1, 2, 1, false).id);
    }
}
