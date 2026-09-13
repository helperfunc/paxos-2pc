// Round-trip tests for the binary codec and the message types, plus the ballot
// ordering the whole protocol depends on.
#include <limits>

#include "doctest/doctest.h"
#include "msg/msg.hpp"
#include "node/ctrl.hpp"

using namespace pb;

namespace {

template <class T>
T round_trip(const T& in) {
    Writer w;
    in.encode(w);
    const auto bytes = w.take();
    Reader r(bytes);
    T out = T::decode(r);
    REQUIRE(r.ok());
    CHECK(r.left() == 0);
    return out;
}

msg::Envelope sample_envelope() {
    msg::Envelope e;
    e.kind = msg::Kind::NewView;
    e.from = "n3";
    e.ballot = msg::Ballot{7, 3};
    e.seq = 42;
    e.req = msg::Request{"A", 91, msg::Txn{"A", "J", 3}, false};
    e.entries = {
        msg::LogEntry{msg::Ballot{6, 2}, 1, msg::Request{"B", 1, msg::Txn{"B", "C", 2}, false}},
        msg::LogEntry{msg::Ballot{7, 3}, 2, msg::Request{"", 0, msg::Txn{}, true}},
    };
    e.result = msg::kResultSuccess;
    e.ts = 1234567890123LL;
    e.client = "A";
    e.high = msg::Ballot{9, 5};
    e.from_seq = 5;
    return e;
}

}  // namespace

TEST_SUITE("codec") {

TEST_CASE("primitive writer/reader round trip") {
    Writer w;
    w.u8(0xAB);
    w.u32(0xDEADBEEFu);
    w.i32(-123456);
    w.i64(std::numeric_limits<std::int64_t>::min());
    w.boolean(true);
    w.boolean(false);
    w.str("hello, world");
    w.str("");
    const auto bytes = w.take();

    Reader r(bytes);
    CHECK(r.u8() == 0xAB);
    CHECK(r.u32() == 0xDEADBEEFu);
    CHECK(r.i32() == -123456);
    CHECK(r.i64() == std::numeric_limits<std::int64_t>::min());
    CHECK(r.boolean() == true);
    CHECK(r.boolean() == false);
    CHECK(r.str() == "hello, world");
    CHECK(r.str() == "");
    CHECK(r.ok());
    CHECK(r.left() == 0);
}

TEST_CASE("a truncated buffer fails instead of reading out of bounds") {
    Writer w;
    w.str("abcdefgh");
    auto bytes = w.take();
    bytes.resize(bytes.size() - 3);
    Reader r(bytes);
    (void)r.str();
    CHECK_FALSE(r.ok());
}

TEST_CASE("an absurd length prefix is rejected") {
    Writer w;
    w.u32(0xFFFFFFFFu);
    const auto bytes = w.take();
    Reader r(bytes);
    (void)r.count();
    CHECK_FALSE(r.ok());
}

TEST_CASE("envelope round trip") {
    const auto in = sample_envelope();
    const auto out = round_trip(in);
    CHECK(out == in);
}

TEST_CASE("every message kind round trips") {
    for (int k = 0; k <= static_cast<int>(msg::Kind::SyncResp); ++k) {
        auto in = sample_envelope();
        in.kind = static_cast<msg::Kind>(k);
        CHECK(round_trip(in) == in);
        CHECK_FALSE(msg::kind_name(in.kind) == "KIND?");
    }
}

TEST_CASE("an unknown kind tag is rejected") {
    Writer w;
    w.u8(200);
    const auto bytes = w.take();
    Reader r(bytes);
    (void)msg::Envelope::decode(r);
    CHECK_FALSE(r.ok());
}

TEST_CASE("control-plane types round trip") {
    node::CtrlRequest req;
    req.op = node::CtrlOp::SeqStatus;
    req.live = true;
    req.set = 6;
    req.seq = 17;
    const auto req2 = round_trip(req);
    CHECK(req2.op == req.op);
    CHECK(req2.seq == 17);
    CHECK(req2.set == 6);

    node::CtrlReply rep;
    rep.status.id = "n2";
    rep.status.live = true;
    rep.status.is_leader = true;
    rep.status.ballot = msg::Ballot{3, 2};
    rep.status.balances = {{"A", 7}, {"B", 13}};
    rep.db = {{"A", 7}, {"B", 13}};
    rep.lines = {msg::LogLine{1, msg::Ballot{3, 2},
                              msg::Request{"A", 1, msg::Txn{"A", "B", 3}, false}, "E", "success"}};
    rep.seq_status = "E";
    rep.views = {msg::ViewRecord{2, msg::Ballot{3, 2}, {}, "sent"}};
    const auto rep2 = round_trip(rep);
    CHECK(rep2.status.id == "n2");
    CHECK(rep2.db == rep.db);
    CHECK(rep2.lines == rep.lines);
    CHECK(rep2.seq_status == "E");
    CHECK(rep2.views == rep.views);
}

TEST_CASE("ballots are ordered by round then node") {
    const msg::Ballot a{1, 5};
    const msg::Ballot b{2, 1};
    const msg::Ballot c{2, 3};
    CHECK(a.cmp(b) == -1);
    CHECK(b.cmp(c) == -1);
    CHECK(c.cmp(c) == 0);
    CHECK(c.cmp(a) == 1);
    CHECK(msg::Ballot{}.is_zero());
    CHECK(msg::Ballot{}.str() == "(-,-)");
    CHECK(c.str() == "(2,n3)");
    CHECK(c.leader_id() == "n3");
    CHECK(msg::Ballot{}.leader_id() == "");
}

TEST_CASE("node names map both ways") {
    CHECK(msg::node_name(3) == "n3");
    CHECK(msg::node_index("n3") == 3);
    CHECK(msg::node_index("n12") == 12);
    CHECK(msg::node_index("x1") == 0);
    CHECK(msg::node_index("n") == 0);
    CHECK(msg::node_index("nx") == 0);
    CHECK(msg::node_index("") == 0);
}

TEST_CASE("request keys and formatting") {
    const msg::Request r{"A", 5, msg::Txn{"A", "B", 3}, false};
    CHECK(r.key() == "A#5");
    CHECK(r.str() == "A ts=5 (A, B, 3)");
    const msg::Request noop{"", 0, msg::Txn{}, true};
    CHECK(noop.key() == "no-op");
    CHECK(noop.str() == "no-op");
}

TEST_CASE("format_db lists A..J in order with a total") {
    const std::map<std::string, int> db{{"A", 7}, {"B", 6}, {"C", 9}};
    CHECK(msg::format_db(db) == "A=7 B=6 C=9  (total=22)");
}

}  // TEST_SUITE
