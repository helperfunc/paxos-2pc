#include "doctest.h"

#include <memory>

#include "helpers.hpp"
#include "node/node.hpp"

// These tests drive the replica's state machine directly, without a transport
// and without starting its event loop, so every step is deterministic.  With
// the quorum forced to one, a proposal commits the moment it is made.
namespace {

msg::Config test_config()
{
    msg::Config c;
    c.clusters = 3;
    c.per_cluster = 3;
    c.items = 30; // c1 holds 1..10, c2 11..20, c3 21..30
    c.start = 10;
    return c;
}

struct Fixture {
    test::TempDir dir;
    std::unique_ptr<node::Node> n;

    explicit Fixture(const std::string& id = "n1")
    {
        node::Options o;
        o.id = id;
        o.dir = dir.str();
        o.config = test_config();
        auto made = node::Node::create(o);
        REQUIRE(made.has_value());
        n = std::move(*made);
        n->quorum_ = 1;
        n->is_leader_ = true;
        n->leader_ = id;
        n->ballot_ = msg::Ballot{1, n->idx_};
        n->promised_ = n->ballot_;
    }

    node::Node* operator->() const { return n.get(); }
    std::int64_t balance(int id) const
    {
        auto v = n->db_->get(id);
        REQUIRE(v.has_value());
        return *v;
    }
};

msg::Txn txn(const std::string& id, int s, int r, std::int64_t amount)
{
    msg::Txn t;
    t.id = id;
    t.sender = s;
    t.receiver = r;
    t.amount = amount;
    t.client = "client";
    return t;
}

msg::Entry entry(int seq, msg::Phase phase, const msg::Ballot& b, const msg::Txn& t, bool committed = false,
                 bool second = false)
{
    msg::Entry e;
    e.seq = seq;
    e.phase = phase;
    e.ballot = b;
    e.txn = t;
    e.committed = committed;
    e.second = second;
    return e;
}

msg::Message two_pc(msg::Kind k, const msg::Txn& t)
{
    msg::Message m;
    m.kind = k;
    m.txn = t;
    return m;
}

} // namespace

TEST_SUITE("unit")
{
    // --------------------------------------------------------- new view ----

    TEST_CASE("new view: gaps are filled with no-ops")
    {
        Fixture f;
        f->quorum_ = 2;
        const msg::Ballot old{1, 2};
        f->candidate_ = true;
        const msg::Ballot b{2, 1};
        f->promised_ = b;
        f->promises_["n1"] = {entry(1, msg::Phase::Intra, old, txn("a", 1, 2, 1), true)};
        f->promises_["n2"] = {entry(4, msg::Phase::Intra, old, txn("d", 3, 4, 1))};
        f->check_promises(b);

        CHECK(f->is_leader_);
        CHECK(f->ballot_ == b);
        for (int seq : {2, 3}) {
            REQUIRE(f->seq_log_.contains(seq));
            CHECK(f->seq_log_[seq].phase == msg::Phase::Noop);
        }
        CHECK(f->seq_log_[1].phase == msg::Phase::Intra);
        CHECK(f->seq_log_[1].committed);
        REQUIRE(f->seq_log_.contains(4));
        CHECK(f->seq_log_[4].txn.id == "d");
        CHECK(f->next_seq_ == 5);
        CHECK(f->max_seq_ == 4);
        REQUIRE(f->views_.size() == 1);
        const auto& v = f->views_.front();
        CHECK(v.noops == std::vector<int>{2, 3});
        CHECK(v.ballot == b);
        CHECK(v.leader == "n1");
        CHECK(v.entries == 4);
    }

    TEST_CASE("new view: the value accepted under the highest ballot wins")
    {
        Fixture f;
        f->quorum_ = 2;
        f->candidate_ = true;
        const msg::Ballot b{3, 1};
        f->promised_ = b;
        f->promises_["n1"] = {entry(1, msg::Phase::Intra, msg::Ballot{1, 1}, txn("old", 1, 2, 1))};
        f->promises_["n2"] = {entry(1, msg::Phase::Intra, msg::Ballot{2, 3}, txn("new", 3, 4, 1))};
        f->check_promises(b);
        CHECK(f->seq_log_[1].txn.id == "new");
    }

    TEST_CASE("new view: a second-round entry without its prepare entry is dropped")
    {
        Fixture f;
        f->quorum_ = 1;
        f->candidate_ = true;
        const msg::Ballot b{2, 1};
        f->promised_ = b;
        f->promises_["n1"] = {entry(1, msg::Phase::Cmt, msg::Ballot{1, 1}, txn("x", 1, 21, 1), false, true)};
        f->check_promises(b);
        CHECK_FALSE(f->ca_log_.contains(1));
    }

    // -------------------------------------------------------- lock table ---

    TEST_CASE("intra-shard: a transfer into a locked record is skipped")
    {
        Fixture f;
        f->start_intra(txn("t1", 1, 2, 1));
        CHECK(f->locks_.empty());
        CHECK(f.balance(1) == 9);
        CHECK(f.balance(2) == 11);

        // Hold a lock on item 2 as if a cross-shard prepare owned it.
        f->lock(2, "other");
        f->start_intra(txn("t2", 3, 2, 1));
        CHECK(f->done_["t2"].status == msg::kStatusAborted);
        CHECK(f->done_["t2"].reason == msg::kReasonLocked);
        CHECK(f.balance(3) == 10);
        CHECK_FALSE(f->seq_log_.contains(2)); // no sequence number was consumed
    }

    TEST_CASE("intra-shard: an insufficient balance fails and releases the locks")
    {
        Fixture f;
        f->start_intra(txn("t1", 1, 2, 11));
        CHECK(f->done_["t1"].status == msg::kStatusFailed);
        CHECK(f.balance(1) == 10);
        CHECK(f->locks_.empty());
    }

    // --------------------------------------------------- write-ahead log ---

    TEST_CASE("2PC coordinator: prepare debits, abort undoes it through the WAL")
    {
        Fixture f;
        const auto t = txn("x", 1, 21, 1); // 21 belongs to c3: cross-shard
        f->start_cross(t, 3);
        CHECK(f.balance(1) == 9);
        CHECK(f->locks_[1] == "x");
        REQUIRE(f->wal_.contains("x"));
        CHECK(f->wal_["x"].at(1) == -1);

        f->on_two_pc(two_pc(msg::Kind::TPCAbortVote, t));
        CHECK(f.balance(1) == 10);
        CHECK(f->locks_.empty());
        CHECK(f->wal_.empty());
        CHECK(f->done_["x"].status == msg::kStatusAborted);
        // A lock conflict at the participant is worth retrying.
        CHECK(f->done_["x"].reason == msg::kReasonLocked);
    }

    TEST_CASE("2PC coordinator: a commit keeps the debit and reuses the sequence number")
    {
        Fixture f;
        const auto t = txn("x", 1, 21, 1);
        f->start_cross(t, 3);
        f->on_two_pc(two_pc(msg::Kind::TPCPrepared, t));
        CHECK(f.balance(1) == 9);
        CHECK(f->locks_.empty());
        CHECK(f->wal_.empty());
        CHECK(f->done_["x"].status == msg::kStatusSuccess);
        REQUIRE(f->ca_log_.contains(1));
        CHECK(f->ca_log_[1].phase == msg::Phase::Cmt);
        CHECK(f->ca_log_[1].second);
    }

    TEST_CASE("2PC coordinator: an impossible transfer never starts a consensus instance")
    {
        Fixture f;
        f->start_cross(txn("x", 1, 21, 99), 3);
        CHECK(f->done_["x"].status == msg::kStatusFailed);
        CHECK(f->seq_log_.empty());
    }

    TEST_CASE("2PC coordinator: the PREPARED timeout aborts and undoes")
    {
        Fixture f;
        const auto t = txn("x", 1, 21, 1);
        f->start_cross(t, 3);
        f->coords_["x"].deadline = node::Clock::now() - std::chrono::milliseconds(1);
        f->tick_coordinators(node::Clock::now());
        CHECK(f.balance(1) == 10);
        REQUIRE(f->ca_log_.contains(1));
        CHECK(f->ca_log_[1].phase == msg::Phase::Abrt);
        CHECK(f->done_["x"].status == msg::kStatusAborted);
        // A timeout is not a lock conflict, so the client must not retry it.
        CHECK(f->done_["x"].reason.empty());
    }

    // -------------------------------------------------------- participant --

    TEST_CASE("2PC participant: prepare credits the receiver and commit keeps it")
    {
        Fixture f;
        const auto t = txn("x", 21, 1, 1); // sender in c3, receiver in c1
        f->on_two_pc(two_pc(msg::Kind::TPCPrepare, t));
        CHECK(f.balance(1) == 11);
        CHECK(f->locks_[1] == "x");
        f->on_two_pc(two_pc(msg::Kind::TPCCommit, t));
        CHECK(f.balance(1) == 11);
        CHECK(f->locks_.empty());
        CHECK(f->wal_.empty());
    }

    TEST_CASE("2PC participant: an abort undoes the credit")
    {
        Fixture f;
        const auto t = txn("x", 21, 1, 1);
        f->on_two_pc(two_pc(msg::Kind::TPCPrepare, t));
        f->on_two_pc(two_pc(msg::Kind::TPCAbort, t));
        CHECK(f.balance(1) == 10);
        CHECK(f->locks_.empty());
    }

    TEST_CASE("2PC participant: a locked receiver produces a standalone abort vote")
    {
        Fixture f;
        f->lock(1, "someone-else");
        const auto t = txn("x", 21, 1, 1);
        f->on_two_pc(two_pc(msg::Kind::TPCPrepare, t));
        CHECK(f.balance(1) == 10);
        REQUIRE(f->seq_log_.contains(1));
        const auto& e = f->seq_log_[1];
        CHECK(e.phase == msg::Phase::Abrt);
        CHECK(e.abort_vote);
        CHECK_FALSE(e.second);
        CHECK(f->parts_["x"].vote_abort);
    }

    TEST_CASE("2PC participant: a decision arriving before the prepare executes is deferred")
    {
        Fixture f;
        f->quorum_ = 2; // nothing commits on its own now
        const auto t = txn("x", 21, 1, 1);
        f->on_two_pc(two_pc(msg::Kind::TPCPrepare, t));
        f->on_two_pc(two_pc(msg::Kind::TPCCommit, t));
        CHECK(f->parts_["x"].pending == msg::Kind::TPCCommit);

        f->quorum_ = 1;
        f->check_accept_quorum(msg::Key{1, msg::Phase::Prep, false});
        f->tick_participants(node::Clock::now());
        REQUIRE(f->ca_log_.contains(1));
        CHECK(f->ca_log_[1].phase == msg::Phase::Cmt);
        CHECK(f->locks_.empty());
    }

    TEST_CASE("2PC participant: a new leader inherits an in-doubt prepare and blocks on it")
    {
        Fixture f;
        f->quorum_ = 1;
        const auto t = txn("x", 21, 1, 1);
        // A committed prepare entry with no decision, as a promise quorum
        // would deliver it to a freshly elected leader.
        f->seq_log_[1] = entry(1, msg::Phase::Prep, f->ballot_, t, true);
        f->max_seq_ = 1;
        f->advance(); // executes the prepare: credit and lock
        CHECK(f.balance(1) == 11);
        f->parts_.clear();
        f->recover_in_doubt();
        REQUIRE(f->parts_.contains("x"));
        CHECK(f->parts_["x"].prepared);
        CHECK_MESSAGE(f->parts_["x"].next_ask != node::TimePoint{},
                      "the new leader must take over the termination protocol");
        CHECK(f->in_doubt_participant());

        // Nobody answers.  Unlike the old unilateral abort, the participant
        // waits: the coordinator may already have committed, so undoing the
        // credit here could lose money.  The lock stays held for as long as
        // the doubt lasts.
        for (int i = 0; i < 20; ++i) {
            f->tick_participants(node::Clock::now() + std::chrono::seconds(10));
        }
        CHECK(f.balance(1) == 11);
        CHECK_FALSE(f->locks_.empty());

        // Only the coordinator's answer ends it.
        msg::Message dec;
        dec.kind = msg::Kind::TPCDecision;
        dec.from = "n7";
        dec.txn = t;
        dec.outcome = "A";
        f->on_two_pc(dec);
        CHECK(f.balance(1) == 10);
        CHECK(f->locks_.empty());
        CHECK_FALSE(f->in_doubt_participant());
    }

    TEST_CASE("2PC coordinator: only a chosen decision answers a decision request")
    {
        Fixture f;
        const auto t = txn("x", 1, 21, 1);
        f->is_leader_ = false; // any replica may answer, leader or not
        f->done_["x"] = node::Outcome{msg::kStatusSuccess, "", 0};
        CHECK_FALSE(f->decision_for("x").has_value());
        f->ca_log_[1] = entry(1, msg::Phase::Cmt, f->ballot_, t, true, true);
        CHECK(f->decision_for("x") == std::optional<std::string>{"C"});

        f->done_["y"] = node::Outcome{msg::kStatusAborted, "", 0};
        CHECK_FALSE(f->decision_for("y").has_value());
        f->ca_log_[2] = entry(2, msg::Phase::Abrt, f->ballot_, txn("y", 1, 21, 1), true, true);
        CHECK(f->decision_for("y") == std::optional<std::string>{"A"});

        // A committed C entry that has not executed yet answers just as well.
        const auto z = txn("z", 2, 22, 1);
        f->ca_log_[7] = entry(7, msg::Phase::Cmt, f->ballot_, z, true);
        f->ca_log_[7].second = true;
        CHECK(f->decision_for("z") == std::optional<std::string>{"C"});

        // A transaction this replica has never heard of gets no answer at all:
        // saying "abort" might contradict a majority that committed it.
        CHECK_FALSE(f->decision_for("never").has_value());
    }

    TEST_CASE("2PC coordinator: a new leader aborts an in-doubt prepare entry")
    {
        Fixture f;
        const auto t = txn("x", 1, 21, 1);
        f->seq_log_[1] = entry(1, msg::Phase::Prep, f->ballot_, t, true);
        f->max_seq_ = 1;
        f->advance();
        CHECK(f.balance(1) == 9);
        f->coords_.clear();
        f->recover_in_doubt();
        REQUIRE(f->coords_.contains("x"));
        f->tick_coordinators(node::Clock::now() + std::chrono::milliseconds(1));
        CHECK(f.balance(1) == 10);
        CHECK(f->locks_.empty());
        CHECK(f->done_["x"].status == msg::kStatusAborted);
    }

    // ------------------------------------------------------ exactly once ---

    TEST_CASE("a retried request is answered from the reply cache")
    {
        Fixture f;
        const auto t = txn("t1", 1, 2, 1);
        msg::Message m;
        m.kind = msg::Kind::Request;
        m.txn = t;
        f->on_request(m);
        const auto before = f.balance(1);
        f->on_request(m);
        CHECK(f.balance(1) == before);
        CHECK(f->seq_log_.size() == 1);
    }

    // ------------------------------------------------------------- flush ---

    TEST_CASE("flush resets every piece of state")
    {
        Fixture f;
        f->start_intra(txn("t1", 1, 2, 1));
        f->lock(3, "leftover");
        f->views_.push_back(msg::NewViewRecord{});
        msg::Message flush;
        flush.kind = msg::Kind::AdminFlush;
        flush.config = test_config();
        flush.config.epoch = 5;
        f->handle_admin(flush);

        CHECK(f.balance(1) == 10);
        CHECK(f->locks_.empty());
        CHECK(f->wal_.empty());
        CHECK(f->done_.empty());
        CHECK(f->seq_log_.empty());
        CHECK(f->views_.empty());
        CHECK(f->last_exec_ == 0);
        CHECK(f->next_seq_ == 1);
        CHECK_FALSE(f->is_leader_);
        CHECK(f->db_->modified().empty());
        CHECK(f->cfg_.epoch == 5);
    }

    TEST_CASE("a message from a previous test set is dropped after the flush")
    {
        Fixture f;
        msg::Message flush;
        flush.kind = msg::Kind::AdminFlush;
        flush.config = test_config();
        flush.config.epoch = 2;
        f->handle_admin(flush);
        f->is_leader_ = true;
        f->leader_ = f->id_;
        f->quorum_ = 1;
        f->start_election();

        msg::Message stale;
        stale.kind = msg::Kind::Request;
        stale.epoch = 1; // sent before the flush
        stale.txn = txn("old", 1, 2, 1);
        f->handle(stale);
        CHECK(f->done_.empty());
        CHECK(f.balance(1) == 10);

        stale.epoch = 2;
        stale.txn = txn("new", 1, 2, 1);
        f->handle(stale);
        CHECK(f->done_["new"].status == msg::kStatusSuccess);
        CHECK(f.balance(1) == 9);
    }

    TEST_CASE("a disconnected node ignores the protocol but answers the driver")
    {
        Fixture f;
        f->start_intra(txn("t1", 1, 2, 1));
        msg::Message fail;
        fail.kind = msg::Kind::AdminFail;
        f->handle_admin(fail);

        msg::Message req;
        req.kind = msg::Kind::Request;
        req.txn = txn("t2", 3, 4, 1);
        f->handle(req);
        CHECK_FALSE(f->done_.contains("t2"));

        const auto before = f->promised_;
        f->tick();
        CHECK(f->promised_ == before); // its ballot cannot grow while it is away

        msg::Message pb;
        pb.kind = msg::Kind::AdminPrintBalance;
        pb.items = {1};
        f->handle(pb);
        CHECK(f.balance(1) == 9); // it keeps its stale balance
    }

    // ------------------------------------------------------------- reads ---

    TEST_CASE("a read waits for the log to drain and for the record to unlock")
    {
        Fixture f;
        f->quorum_ = 2; // the transfer cannot commit on its own
        f->start_intra(txn("t1", 1, 2, 1));
        auto read = txn("r1", 1, 0, 0);
        read.read_only = true;
        f->start_read(read);
        CHECK(f->reads_.size() == 1); // still waiting: seq 1 has not executed
        CHECK_FALSE(f->done_.contains("r1"));

        f->quorum_ = 1;
        f->check_accept_quorum(msg::Key{1, msg::Phase::Intra, false});
        f->tick_reads(node::Clock::now());
        CHECK(f->reads_.empty());
        CHECK(f->done_["r1"].status == msg::kStatusReadOK);
        CHECK(f->done_["r1"].balance == 9);
    }

    TEST_CASE("a read gives up waiting after the deadline")
    {
        Fixture f;
        f->quorum_ = 2;
        f->start_intra(txn("t1", 1, 2, 1)); // locks 1 and 2 for ever
        auto read = txn("r1", 1, 0, 0);
        read.read_only = true;
        f->start_read(read);
        REQUIRE(f->reads_.size() == 1);
        f->reads_.front().deadline = node::Clock::now() - std::chrono::milliseconds(1);
        f->tick_reads(node::Clock::now());
        CHECK(f->reads_.empty());
        CHECK_FALSE(f->done_.contains("r1")); // no reply may bypass the outstanding transfer
    }
}
