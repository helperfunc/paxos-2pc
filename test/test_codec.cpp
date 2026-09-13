#include "doctest.h"

#include "common/codec.hpp"
#include "msg/msg.hpp"

TEST_SUITE("unit")
{
    TEST_CASE("codec: scalars and strings round trip")
    {
        common::Writer w;
        w.u8(0xab);
        w.boolean(true);
        w.boolean(false);
        w.u32(0xdeadbeef);
        w.i32(-123456);
        w.i64(-1234567890123LL);
        w.str("hello, world");
        w.str("");

        common::Reader r(w.bytes());
        CHECK(r.u8() == 0xab);
        CHECK(r.boolean() == true);
        CHECK(r.boolean() == false);
        CHECK(r.u32() == 0xdeadbeef);
        CHECK(r.i32() == -123456);
        CHECK(r.i64() == -1234567890123LL);
        CHECK(r.str() == "hello, world");
        CHECK(r.str() == "");
        CHECK(r.ok());
        CHECK(r.left() == 0);
    }

    TEST_CASE("codec: reading past the end fails instead of overrunning")
    {
        common::Writer w;
        w.u32(7);
        common::Reader r(w.bytes());
        CHECK(r.u32() == 7);
        r.u32();
        CHECK_FALSE(r.ok());
    }

    TEST_CASE("codec: an absurd container length is rejected")
    {
        common::Writer w;
        w.u32(0xffffffffu);
        common::Reader r(w.bytes());
        CHECK(r.count() == 0);
        CHECK_FALSE(r.ok());
    }

    TEST_CASE("msg: a full message round trips")
    {
        msg::Message m;
        m.kind = msg::Kind::NewView;
        m.from = "n4";
        m.to = "n5";
        m.cluster = 2;
        m.epoch = 17;
        m.ballot = msg::Ballot{3, 4};
        m.seq = 9;
        m.phase = msg::Phase::Prep;
        m.second = true;
        m.txn = msg::Txn{"client:12", 3001, 1002, 5, false, "client", 12, msg::kSequential};
        m.commit_upto = 8;
        m.status = msg::kStatusAborted;
        m.reason = msg::kReasonLocked;
        m.balance = 42;
        m.leader = "n4";
        m.req_id = 99;
        m.config.clusters = 5;
        m.config.per_cluster = 5;
        m.config.items = 9000;
        m.config.start = 10;
        m.config.epoch = 17;
        m.config.overrides = {{3001, 1}, {4001, 3}};
        m.config.addrs = {{"n1", "127.0.0.1:9501"}};
        m.config.live = {{"n1", true}, {"n2", false}};
        m.items = {1, 2, 3};
        m.values = {10, 11, 12};
        m.text = "status text";
        m.ok = true;
        m.outcome = "C";
        m.txn_ids = {"client:12", "client:13"};
        m.statuses = {msg::kStatusSuccess, "pending"};

        msg::Entry e;
        e.seq = 9;
        e.phase = msg::Phase::Prep;
        e.ballot = msg::Ballot{3, 4};
        e.txn = m.txn;
        e.committed = true;
        e.second = false;
        e.abort_vote = false;
        m.entries.push_back(e);

        msg::NewViewRecord v;
        v.node = "n5";
        v.cluster = 2;
        v.ballot = msg::Ballot{3, 4};
        v.leader = "n4";
        v.entries = 2;
        v.seqs = {1, 2};
        v.phases = {"I", "P"};
        v.noops = {2};
        v.at = 123456789;
        v.payload = {e};
        v.commit_upto = 8;
        m.views.push_back(v);

        common::Writer w;
        m.encode(w);
        auto back = msg::Message::decode(w.bytes());
        REQUIRE(back.has_value());
        REQUIRE(back->views.size() == 1);
        CHECK(back->views.front().commit_upto == 8);
        REQUIRE(back->views.front().payload.size() == 1);
        CHECK(back->views.front().payload.front().txn.id == e.txn.id);
        CHECK(back->views.front().payload.front().committed);

        CHECK(back->kind == m.kind);
        CHECK(back->from == m.from);
        CHECK(back->to == m.to);
        CHECK(back->cluster == m.cluster);
        CHECK(back->epoch == m.epoch);
        CHECK(back->ballot == m.ballot);
        CHECK(back->seq == m.seq);
        CHECK(back->phase == m.phase);
        CHECK(back->second == m.second);
        CHECK(back->txn.id == m.txn.id);
        CHECK(back->txn.sender == m.txn.sender);
        CHECK(back->txn.receiver == m.txn.receiver);
        CHECK(back->txn.amount == m.txn.amount);
        CHECK(back->txn.read_only == m.txn.read_only);
        CHECK(back->txn.client == m.txn.client);
        CHECK(back->txn.ts == m.txn.ts);
        CHECK(back->txn.level == m.txn.level);
        CHECK(back->commit_upto == m.commit_upto);
        CHECK(back->status == m.status);
        CHECK(back->reason == m.reason);
        CHECK(back->balance == m.balance);
        CHECK(back->leader == m.leader);
        CHECK(back->req_id == m.req_id);
        CHECK(back->config.clusters == 5);
        CHECK(back->config.epoch == 17);
        CHECK(back->config.overrides.at(3001) == 1);
        CHECK(back->config.addrs.at("n1") == "127.0.0.1:9501");
        CHECK(back->config.live.at("n2") == false);
        CHECK(back->items == m.items);
        CHECK(back->values == m.values);
        CHECK(back->text == m.text);
        CHECK(back->ok == m.ok);
        CHECK(back->outcome == m.outcome);
        CHECK(back->txn_ids == m.txn_ids);
        CHECK(back->statuses == m.statuses);
        REQUIRE(back->entries.size() == 1);
        CHECK(back->entries[0].seq == 9);
        CHECK(back->entries[0].phase == msg::Phase::Prep);
        CHECK(back->entries[0].committed);
        CHECK(back->entries[0].txn.id == "client:12");
        REQUIRE(back->views.size() == 1);
        CHECK(back->views[0].node == "n5");
        CHECK(back->views[0].seqs == std::vector<int>{1, 2});
        CHECK(back->views[0].phases == std::vector<std::string>{"I", "P"});
        CHECK(back->views[0].noops == std::vector<int>{2});
    }

    TEST_CASE("msg: an empty message round trips")
    {
        msg::Message m;
        common::Writer w;
        m.encode(w);
        auto back = msg::Message::decode(w.bytes());
        REQUIRE(back.has_value());
        CHECK(back->kind == msg::Kind::Unknown);
        CHECK(back->entries.empty());
    }

    TEST_CASE("msg: a truncated frame is rejected")
    {
        msg::Message m;
        m.kind = msg::Kind::Accept;
        m.from = "n1";
        m.entries.resize(3);
        common::Writer w;
        m.encode(w);
        auto bytes = w.take();
        bytes.resize(bytes.size() / 2);
        auto back = msg::Message::decode(bytes);
        CHECK_FALSE(back.has_value());
    }
}
