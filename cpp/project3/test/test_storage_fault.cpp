#include "doctest.h"

#include <algorithm>

#include "helpers.hpp"
#include "sqlite3.h"

namespace store {
// Faults are injected at the real SQLite boundary; no production fault flag
// changes the result of a write or pretends that a transaction rolled back.
struct TestAccess {
    static void sql(Store& s, const char* sql) { s.exec(sql); }
    static void cache(Store& s, int id, std::int64_t value) { s.cache_[id] = value; }
    static void reject_commit(Store& s, bool reject) {
        sqlite3_commit_hook(s.db_, reject ? +[](void*) { return 1; } : nullptr, nullptr);
    }
    static void reject_reads(Store& s, bool reject) {
        sqlite3_set_authorizer(s.db_, reject
            ? +[](void*, int action, const char*, const char*, const char*, const char*) {
                return action == SQLITE_READ ? SQLITE_DENY : SQLITE_OK;
            } : nullptr, nullptr);
    }
};
}

namespace {
struct StorageFixture : transport::Transport {
    test::TempDir dir;
    std::unique_ptr<node::Node> n;
    std::vector<msg::Message> messages;

    explicit StorageFixture(const std::string& id = "n1") {
        node::Options o;
        o.id = id;
        o.dir = dir.str();
        o.config.clusters = 3;
        o.config.per_cluster = 3;
        o.config.items = 30;
        o.config.start = 10;
        auto made = node::Node::create(o);
        REQUIRE(made.has_value());
        n = std::move(*made);
        n->set_transport(this);
        n->quorum_ = 1;
        n->is_leader_ = true;
        n->leader_ = id;
        n->ballot_ = {1, n->idx_};
        n->promised_ = n->ballot_;
    }
    void send(const std::string&, msg::Message m) override { messages.push_back(std::move(m)); }
    std::string addr() const override { return "storage-test"; }
    void close() override {}

    msg::Txn txn(bool cross = false) const {
        msg::Txn t;
        t.id = "storage-txn";
        t.sender = 1;
        t.receiver = cross ? 11 : 2;
        t.amount = 1;
        t.client = "client";
        return t;
    }
    void chosen(msg::Phase phase, bool second = false) {
        msg::Entry e;
        e.seq = 1;
        e.phase = phase;
        e.txn = txn(true);
        e.ballot = n->ballot_;
        e.committed = true;
        e.second = second;
        msg::Message m;
        m.kind = msg::Kind::Commit;
        m.from = n->id_;
        m.ballot = n->ballot_;
        m.epoch = n->cfg_.epoch;
        m.entries = {e};
        n->handle(m);
    }
    msg::Message admin(msg::Kind kind, const std::vector<int>& items = {}) {
        messages.clear();
        msg::Message m;
        m.kind = kind;
        m.from = "admin";
        m.req_id = 7;
        m.config = n->cfg_;
        m.config.epoch++;
        m.items = items;
        m.values.assign(items.size(), 42);
        n->handle(m);
        REQUIRE_FALSE(messages.empty());
        REQUIRE(messages.back().kind == msg::Kind::AdminReply);
        return messages.back();
    }
    void readonly(bool enabled) {
        store::TestAccess::sql(*n->db_, enabled ? "PRAGMA query_only=ON;" : "PRAGMA query_only=OFF;");
    }
    void no_completion() const {
        for (const auto& m : messages) {
            CHECK_FALSE(m.kind == msg::Kind::Reply);
            CHECK_FALSE(m.kind == msg::Kind::TPCPrepared);
            CHECK_FALSE(m.kind == msg::Kind::TPCAck);
            CHECK_FALSE(m.kind == msg::Kind::TPCCommit);
            CHECK_FALSE(m.kind == msg::Kind::TPCAbort);
        }
    }
};
}

TEST_SUITE("unit") {
    TEST_CASE("storage: failed multirow transactions preserve database cache and modified set") {
        for (const std::string operation : {"apply", "put", "delete", "reset"}) {
            CAPTURE(operation);
            test::TempDir dir;
            auto made = store::Store::open(dir.str(), "n1");
            REQUIRE(made.has_value());
            auto& db = **made;
            db.reset(3, 10, nullptr);
            db.apply({{3, 5}});
            const auto before = db.snapshot();
            const auto modified = db.modified();
            if (operation == "delete") {
                store::TestAccess::sql(db, "CREATE TEMP TRIGGER reject_row BEFORE DELETE ON balances "
                                          "WHEN OLD.id=2 BEGIN SELECT RAISE(FAIL,'injected write failure'); END;");
            } else {
                store::TestAccess::sql(db, "CREATE TEMP TRIGGER reject_row BEFORE INSERT ON balances "
                                          "WHEN NEW.id=2 BEGIN SELECT RAISE(FAIL,'injected write failure'); END;");
            }
            if (operation == "apply") { CHECK_THROWS_AS(db.apply({{1, -1}, {2, 1}}), store::Error); }
            if (operation == "put") { CHECK_THROWS_AS(db.put({{1, 42}, {2, 43}}), store::Error); }
            if (operation == "delete") { CHECK_THROWS_AS(db.del({1, 2}), store::Error); }
            if (operation == "reset") { CHECK_THROWS_AS(db.reset(3, 99, nullptr), store::Error); }
            CHECK(db.snapshot() == before);
            CHECK(db.modified() == modified);
            CHECK(db.total() == 35);
            for (const auto& [id, value] : before) { CHECK(db.get(id) == value); }
            store::TestAccess::sql(db, "DROP TRIGGER reject_row;");
            db.apply({{1, -1}, {2, 1}});
            CHECK(db.read(1) == 9);
            CHECK(db.read(2) == 11);
        }
    }

    TEST_CASE("storage: rejected commit is rolled back before cache publication") {
        test::TempDir dir;
        auto made = store::Store::open(dir.str(), "n1");
        REQUIRE(made.has_value());
        auto& db = **made;
        db.reset(2, 10, nullptr);
        store::TestAccess::reject_commit(db, true);
        CHECK_THROWS_AS(db.apply({{1, -1}, {2, 1}}), store::Error);
        CHECK(db.read(1) == 10);
        CHECK(db.get(1) == 10);
        CHECK(db.modified().empty());
        store::TestAccess::reject_commit(db, false);
        db.apply({{1, -1}, {2, 1}});
        CHECK(db.read(1) == 9);
    }

    TEST_CASE("storage: administrative balances come from SQLite instead of the cache") {
        StorageFixture f;
        f.n->db_->apply({{1, 1}});
        store::TestAccess::cache(*f.n->db_, 1, 999);
        REQUIRE(f.n->db_->get(1) == 999);
        CHECK(f.admin(msg::Kind::AdminPrintBalance, {1}).balance == 11);
        const auto printed = f.admin(msg::Kind::AdminPrintDB);
        CHECK(printed.ok);
        CHECK(printed.items == std::vector<int>{1});
        CHECK(printed.values == std::vector<std::int64_t>{11});
        CHECK(printed.balance == 101);
        CHECK(f.admin(msg::Kind::AdminStatus).balance == 101);
        const auto exported = f.admin(msg::Kind::AdminExport, {1});
        CHECK(exported.ok);
        CHECK(exported.values == std::vector<std::int64_t>{11});
    }

    TEST_CASE("storage: failed chosen intra execution cannot advance or return a result") {
        StorageFixture f;
        f.readonly(true);
        msg::Message request;
        request.kind = msg::Kind::Request;
        request.txn = f.txn();
        f.n->handle(request);
        REQUIRE_FALSE(f.n->storage_fault_.empty());
        REQUIRE(f.n->seq_log_.at(1).committed);
        CHECK(f.n->last_exec_ == 0);
        CHECK_FALSE(f.n->executed_txns_.contains(request.txn.id));
        CHECK_FALSE(f.n->done_.contains(request.txn.id));
        CHECK(f.n->locks_.size() == 2);
        CHECK(f.n->db_->read(1) == 10);
        CHECK(f.n->db_->read(2) == 10);
        f.no_completion();
        const auto count = f.messages.size();
        f.n->tick();
        f.n->handle(request);
        CHECK(f.messages.size() == count);
        CHECK_FALSE(f.admin(msg::Kind::AdminRecover).ok);

        // A failed FLUSH cannot erase the chosen entry, locks, or old epoch.
        const auto epoch = f.n->cfg_.epoch;
        CHECK_FALSE(f.admin(msg::Kind::AdminFlush).ok);
        CHECK(f.n->cfg_.epoch == epoch);
        CHECK(f.n->locks_.size() == 2);
        CHECK(f.n->seq_log_.at(1).committed);
        f.readonly(false);
        CHECK(f.admin(msg::Kind::AdminFlush).ok);
        CHECK(f.n->storage_fault_.empty());
        CHECK(f.n->seq_log_.empty());
        CHECK(f.n->locks_.empty());
        CHECK(f.n->cfg_.epoch == epoch + 1);
    }

    TEST_CASE("storage: failed prepare does not vote prepared or mark the entry executed") {
        for (const std::string id : {"n1", "n4"}) {
            CAPTURE(id);
            StorageFixture f(id);
            f.readonly(true);
            f.chosen(msg::Phase::Prep);
            CHECK_FALSE(f.n->storage_fault_.empty());
            CHECK(f.n->last_exec_ == 0);
            CHECK(f.n->executed_txns_.empty());
            CHECK(f.n->prep_.empty());
            CHECK(f.n->wal_.empty());
            CHECK(f.n->locks_.size() == 1);
            CHECK(f.n->db_->read(id == "n1" ? 1 : 11) == 10);
            f.no_completion();
        }
    }

    TEST_CASE("storage: failed undo retains prepared WAL locks and second round progress") {
        for (const std::string id : {"n1", "n4"}) {
            CAPTURE(id);
            StorageFixture f(id);
            f.chosen(msg::Phase::Prep);
            REQUIRE(f.n->last_exec_ == 1);
            const auto before = f.n->db_->snapshot();
            const auto wal = f.n->wal_;
            f.messages.clear();
            f.readonly(true);
            f.chosen(msg::Phase::Abrt, true);
            CHECK_FALSE(f.n->storage_fault_.empty());
            CHECK(f.n->last_exec_ == 1);
            CHECK_FALSE(f.n->ca_done_.contains(1));
            CHECK(f.n->ca_waiting_.contains(1));
            CHECK(f.n->wal_ == wal);
            CHECK(f.n->locks_.size() == 1);
            CHECK(f.n->db_->snapshot() == before);
            CHECK(f.n->done_.empty());
            f.no_completion();
        }
    }

    TEST_CASE("storage: unreadable prepared data cannot finalize commit or produce fake DB output") {
        StorageFixture f("n4");
        f.chosen(msg::Phase::Prep);
        REQUIRE(f.n->wal_.size() == 1);
        f.messages.clear();
        store::TestAccess::reject_reads(*f.n->db_, true);
        f.chosen(msg::Phase::Cmt, true);
        CHECK_FALSE(f.n->storage_fault_.empty());
        CHECK(f.n->wal_.size() == 1);
        CHECK(f.n->locks_.size() == 1);
        CHECK(f.n->ca_done_.empty());
        f.no_completion();
        CHECK_FALSE(f.admin(msg::Kind::AdminPrintBalance, {11}).ok);
        CHECK_FALSE(f.admin(msg::Kind::AdminStatus).ok);
        const auto db = f.admin(msg::Kind::AdminPrintDB);
        CHECK_FALSE(db.ok);
        CHECK(db.items.empty());
        CHECK(db.values.empty());
        store::TestAccess::reject_reads(*f.n->db_, false);
    }

    TEST_CASE("storage: missing prepared database item retains the unresolved commit") {
        StorageFixture f("n4");
        f.chosen(msg::Phase::Prep);
        REQUIRE(f.n->wal_.size() == 1);
        store::TestAccess::sql(*f.n->db_, "DELETE FROM balances WHERE id=11;");
        REQUIRE(f.n->db_->get(11) == 11); // cache alone would conceal the loss
        f.messages.clear();
        f.chosen(msg::Phase::Cmt, true);
        CHECK_FALSE(f.n->storage_fault_.empty());
        CHECK(f.n->wal_.size() == 1);
        CHECK(f.n->locks_.size() == 1);
        CHECK(f.n->ca_done_.empty());
        CHECK(f.n->done_.empty());
        f.no_completion();
    }

    TEST_CASE("storage: migration writes report database failure and retain original contents") {
        for (const auto kind : {msg::Kind::AdminImport, msg::Kind::AdminDelete}) {
            StorageFixture f;
            const auto before = f.n->db_->snapshot();
            f.readonly(true);
            const auto rep = f.admin(kind, {1});
            CHECK_FALSE(rep.ok);
            CHECK(rep.status == "storage_error");
            CHECK(f.n->db_->snapshot() == before);
            CHECK(f.n->db_->get(1) == 10);
            CHECK(f.n->db_->modified().empty());
        }
    }
}
