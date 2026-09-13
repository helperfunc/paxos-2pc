#include "doctest.h"
#include "driver/driver.hpp"

#include <mutex>
#include <sstream>

namespace {
struct MoveFixture : transport::Transport {
    static client::Options options() {
        client::Options o;
        o.config.clusters = 3; o.config.per_cluster = 3; o.config.items = 30; o.config.start = 10;
        o.admin_wait = std::chrono::seconds(1);
        return o;
    }
    std::mutex mu;
    client::Client cl{options()};
    std::ostringstream out;
    driver::Driver driver{driver::Options{.cl = &cl, .out = &out, .consistency = ""}};
    std::map<std::string, std::map<int, std::int64_t>> values;
    std::map<std::string, int> mapping;
    std::map<std::string, std::string> status;
    std::function<void(const std::string&, const msg::Message&, msg::Message&)> fault;

    MoveFixture() {
        for (int i = 1; i <= 9; ++i) {
            const auto id = msg::node_id(i);
            values[id] = {}; mapping[id] = 1; status[id] = "ready";
            if (i <= 3) { values[id][1] = 37; }
        }
        cl.set_transport(this);
        cl.start();
    }
    ~MoveFixture() override { cl.stop(); }
    std::string addr() const override { return {}; }
    void close() override {}
    void send(const std::string& to, msg::Message m) override {
        const std::lock_guard<std::mutex> lock(mu);
        msg::Message r;
        r.kind = msg::Kind::AdminReply; r.from = to; r.req_id = m.req_id; r.ok = true;
        switch (m.kind) {
        case msg::Kind::AdminStatus:
            r.status = status[to]; r.seq = 5; r.commit_upto = 5;
            break;
        case msg::Kind::AdminExport:
            for (const int item : m.items) {
                if (values[to].contains(item)) { r.items.push_back(item); r.values.push_back(values[to].at(item)); }
            }
            break;
        case msg::Kind::AdminImport:
            for (std::size_t i = 0; i < m.items.size(); ++i) { values[to][m.items[i]] = m.values[i]; }
            break;
        case msg::Kind::AdminDelete:
            for (const int item : m.items) { values[to].erase(item); }
            break;
        case msg::Kind::AdminSetMapping:
            mapping[to] = m.config.overrides.at(1);
            break;
        default: break;
        }
        if (fault) { fault(to, m, r); }
        cl.deliver(std::move(r));
    }
};
}

TEST_SUITE("unit") {
    TEST_CASE("storage: readiness and settling reject a storage error with empty diagnostics") {
        MoveFixture f;
        f.fault = [](const std::string& to, const msg::Message& m, msg::Message& r) {
            if (to == "n1" && m.kind == msg::Kind::AdminStatus) {
                r.ok = false;
                r.status = "storage_error";
                r.text = "database cannot be read";
                r.items.clear();
                r.seq = 0;
                r.commit_upto = 0;
            }
        };
        const auto ready = f.driver.wait_ready(std::chrono::seconds(1));
        REQUIRE_FALSE(ready.has_value());
        CHECK(ready.error().find("database cannot be read") != std::string::npos);
        testcase::Set empty;
        empty.number = 1;
        const auto result = f.driver.run_set(empty);
        REQUIRE(result.has_value());
        CHECK(result->note.find("could not settle due to storage error") != std::string::npos);
        CHECK_FALSE(f.driver.verify());
    }

    TEST_CASE("storage: driver rejects negative FLUSH and does not print failed DB reads as empty") {
        MoveFixture f;
        f.fault = [](const std::string& to, const msg::Message& m, msg::Message& r) {
            if (to == "n1" && (m.kind == msg::Kind::AdminFlush || m.kind == msg::Kind::AdminPrintDB)) {
                r.ok = false;
                r.status = "storage_error";
                r.text = "injected SQLite failure";
            }
        };
        const auto flushed = f.driver.flush({});
        REQUIRE_FALSE(flushed.has_value());
        CHECK(flushed.error().find("n1") != std::string::npos);
        f.driver.print_db();
        CHECK(f.out.str().find("injected SQLite failure") != std::string::npos);
        CHECK(f.out.str().find("no data items were modified") == std::string::npos);
        CHECK_FALSE(f.driver.verify());
    }

    TEST_CASE("relocation: failed incomplete and divergent sources never change data") {
        for (const std::string failure : {"failed", "busy", "missing", "disagree", "behind"}) {
            MoveFixture f;
            if (failure == "failed" || failure == "busy") { f.status["n1"] = failure; }
            if (failure == "missing") { f.values["n1"].erase(1); }
            if (failure == "disagree") { f.values["n1"][1] = 10; }
            if (failure == "behind") {
                f.fault = [](const std::string& to, const msg::Message& m, msg::Message& r) {
                    if (to == "n1" && m.kind == msg::Kind::AdminStatus) { r.seq = 4; r.commit_upto = 4; }
                };
            }
            CHECK_FALSE(f.driver.move({reshard::Move{1, 1, 2}}).has_value());
            CHECK(f.values.at("n2").at(1) == 37);
            CHECK(f.values.at("n4").empty());
            CHECK(f.cl.cluster_of(1) == 1);
        }
    }

    TEST_CASE("relocation: every import is verified and partial mapping is rolled back") {
        for (const std::string failure : {"negative_import", "corrupt_import", "negative_mapping"}) {
            MoveFixture f;
            f.fault = [&](const std::string& to, const msg::Message& m, msg::Message& r) {
                if (to != "n4") { return; }
                if (failure == "negative_import" && m.kind == msg::Kind::AdminImport) { r.ok = false; }
                if (failure == "corrupt_import" && m.kind == msg::Kind::AdminImport) { ++f.values[to][1]; }
                if (failure == "negative_mapping" && m.kind == msg::Kind::AdminSetMapping && m.config.overrides.at(1) == 2) { r.ok = false; }
            };
            CHECK_FALSE(f.driver.move({reshard::Move{1, 1, 2}}).has_value());
            for (int i = 1; i <= 9; ++i) {
                const auto id = msg::node_id(i);
                CHECK(f.mapping.at(id) == 1);
                if (i <= 3) { CHECK(f.values.at(id).at(1) == 37); }
                else { CHECK(f.values.at(id).empty()); }
            }
        }
    }

    TEST_CASE("relocation: uncertain mapping rollback retains both recovery copies") {
        MoveFixture f;
        f.fault = [](const std::string& to, const msg::Message& m, msg::Message& r) {
            if (m.kind == msg::Kind::AdminSetMapping && to == "n4") { r.ok = false; }
        };
        const auto result = f.driver.move({reshard::Move{1, 1, 2}});
        REQUIRE_FALSE(result.has_value());
        CHECK(result.error().find("mapping rollback incomplete") != std::string::npos);
        for (int i = 1; i <= 6; ++i) { CHECK(f.values.at(msg::node_id(i)).at(1) == 37); }
    }

    TEST_CASE("relocation: mapping and complete copies precede source deletion") {
        MoveFixture f;
        f.fault = [&](const std::string& to, const msg::Message& m, msg::Message&) {
            if (m.kind != msg::Kind::AdminDelete || msg::node_index(to) > 3) { return; }
            for (int i = 1; i <= 9; ++i) { CHECK(f.mapping.at(msg::node_id(i)) == 2); }
            for (int i = 4; i <= 6; ++i) { CHECK(f.values.at(msg::node_id(i)).at(1) == 37); }
        };
        REQUIRE(f.driver.move({reshard::Move{1, 1, 2}}).has_value());
        CHECK(f.cl.cluster_of(1) == 2);
        for (int i = 1; i <= 3; ++i) { CHECK(f.values.at(msg::node_id(i)).empty()); }
    }

    TEST_CASE("PrintView includes the full accepted request and commit cursor") {
        MoveFixture f;
        f.fault = [](const std::string& to, const msg::Message& m, msg::Message& r) {
            if (to != "n1" || m.kind != msg::Kind::AdminPrintView) { return; }
            msg::NewViewRecord v;
            v.node = "n1"; v.leader = "n1"; v.cluster = 1; v.ballot = {3, 1}; v.entries = 1; v.commit_upto = 7;
            msg::Entry entry;
            entry.seq = 8; entry.phase = msg::Phase::Prep; entry.ballot = {2, 3}; entry.committed = true;
            entry.txn.id = "saved-request"; entry.txn.client = "client"; entry.txn.ts = 91;
            entry.txn.sender = 2; entry.txn.receiver = 12; entry.txn.amount = 4;
            v.payload.push_back(entry); r.views.push_back(v);
        };
        f.driver.print_view();
        CHECK(f.out.str().find("commit-upto=7") != std::string::npos);
        CHECK(f.out.str().find("ACCEPT ballot=(2,3) seq=8 phase=P second=false committed=true abort-vote=false req=saved-request client=client ts=91 txn=(2,12,4) read-only=false level=") != std::string::npos);
    }
}
