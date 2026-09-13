#include "doctest.h"

#include <algorithm>
#include <map>
#include <memory>
#include <vector>

#include "helpers.hpp"
#include "client/client.hpp"

namespace {

// Every protocol message below is captured from the real sender, then delivered
// explicitly. Withholding a message models delay/loss; all clusters retain the
// assignment's three replicas and quorum of two.
struct Schedule : transport::Transport {
    test::TempDir dir;
    std::map<std::string, std::unique_ptr<node::Node>> nodes;
    std::vector<msg::Message> messages;

    explicit Schedule(int per_cluster = 3)
    {
        for (int i = 1; i <= 2 * per_cluster; ++i) {
            node::Options o;
            o.id = msg::node_id(i);
            o.dir = dir.str();
            o.config.clusters = 3;
            o.config.per_cluster = per_cluster;
            o.config.items = 30;
            o.config.start = 10;
            auto made = node::Node::create(o);
            REQUIRE(made.has_value());
            nodes[o.id] = std::move(*made);
            nodes[o.id]->set_transport(this);
        }
    }

    void send(const std::string&, msg::Message m) override { messages.push_back(std::move(m)); }
    std::string addr() const override { return "schedule"; }
    void close() override {}
    node::Node& at(const std::string& id) { return *nodes.at(id); }

    msg::Message take(msg::Kind kind, const std::string& from, const std::string& to)
    {
        const auto found = std::find_if(messages.begin(), messages.end(), [&](const auto& m) {
            return m.kind == kind && m.from == from && m.to == to;
        });
        REQUIRE_MESSAGE(found != messages.end(), "missing " << msg::kind_name(kind) << " " << from << " -> " << to);
        auto m = *found;
        messages.erase(found);
        return m;
    }

    void deliver(msg::Message m) { at(m.to).handle(m); }
    void deliver(msg::Kind kind, const std::string& from, const std::string& to) { deliver(take(kind, from, to)); }

    void elect(const std::string& leader, const std::string& voter)
    {
        std::erase_if(messages, [&](const auto& m) {
            return m.kind == msg::Kind::Prepare && m.from == leader;
        });
        // Explicitly expire the homework election/prepare timers in this
        // deterministic schedule before driving the actual election handlers.
        at(leader).last_leader_ = node::Clock::now() - std::chrono::seconds(1);
        at(leader).last_prepare_ = node::Clock::now() - std::chrono::seconds(1);
        at(voter).last_leader_ = node::Clock::now() - std::chrono::seconds(1);
        at(leader).start_election();
        deliver(msg::Kind::Prepare, leader, voter);
        deliver(msg::Kind::Promise, voter, leader);
        REQUIRE(at(leader).is_leader_);
        REQUIRE(at(leader).quorum_ == 2);
    }

    void install(const std::string& leader, const std::string& first, const std::string& second)
    {
        deliver(msg::Kind::NewView, leader, first);
        deliver(msg::Kind::NewView, leader, second);
    }

    void choose(const std::string& leader, const std::string& voter)
    {
        const auto accept = take(msg::Kind::Accept, leader, voter);
        deliver(accept);
        const auto found = std::find_if(messages.begin(), messages.end(), [&](const auto& m) {
            return m.kind == msg::Kind::Accepted && m.from == voter && m.to == leader
                && m.ballot == accept.ballot && m.seq == accept.seq && m.phase == accept.phase
                && m.second == accept.second;
        });
        REQUIRE(found != messages.end());
        auto ack = *found;
        messages.erase(found);
        deliver(ack);
    }

    void prepare(const msg::Txn& t)
    {
        elect("n1", "n2");
        install("n1", "n2", "n3");
        msg::Message req;
        req.kind = msg::Kind::Request;
        req.from = "client";
        req.txn = t;
        at("n1").handle(req);
        deliver(msg::Kind::Accept, "n1", "n3");
        choose("n1", "n2");
        deliver(msg::Kind::Commit, "n1", "n2");
        deliver(msg::Kind::Commit, "n1", "n3");
        for (const auto& id : {"n1", "n2", "n3"}) {
            REQUIRE(at(id).last_exec_ == 1);
            REQUIRE(at(id).db_->get(1) == 9);
        }
    }

    std::size_t count(msg::Kind kind, const std::string& from) const
    {
        return static_cast<std::size_t>(std::count_if(messages.begin(), messages.end(), [&](const auto& m) {
            return m.kind == kind && m.from == from;
        }));
    }
};

msg::Txn transfer()
{
    msg::Txn t;
    t.id = "delayed-cross";
    t.sender = 1;
    t.receiver = 11;
    t.amount = 1;
    t.client = "client";
    return t;
}

void vote(Schedule& s, const msg::Txn& t, msg::Kind kind)
{
    msg::Message m;
    m.kind = kind;
    m.from = "n4";
    m.txn = t;
    s.at("n1").handle(m);
}

} // namespace

TEST_SUITE("unit")
{
    TEST_CASE("election progress: a same-candidate retry can obtain promises after silence")
    {
        Schedule s(5);
        auto& candidate = s.at("n1");
        candidate.start_election();
        // Lose the first quorum's replies after its members have promised.
        for (const auto id : {"n2", "n3"}) {
            s.deliver(msg::Kind::Prepare, "n1", id);
            s.take(msg::Kind::Promise, id, "n1");
        }
        const auto first = candidate.promised_;
        candidate.last_leader_ = node::Clock::now() - std::chrono::seconds(1);
        candidate.tick();
        candidate.elect_at_ = node::Clock::now() - std::chrono::seconds(1);
        candidate.tick();
        REQUIRE(candidate.promised_.round == first.round + 1);
        for (const auto id : {"n2", "n3"}) {
            auto& voter = s.at(id);
            REQUIRE(voter.leader_ == "n1");
            voter.last_leader_ = node::Clock::now() - std::chrono::seconds(1);
            // Deliver through handle(), before this follower's periodic tick.
            // PREPARE is an election attempt, not evidence of an active leader.
            s.deliver(msg::Kind::Prepare, "n1", id);
            CHECK(voter.promised_ == candidate.promised_);
            CHECK_FALSE(voter.pending_prepare_.has_value());
            s.deliver(msg::Kind::Promise, id, "n1");
        }
        CHECK(candidate.is_leader_);
    }

    TEST_CASE("election progress: only a valid leader heartbeat refreshes silence")
    {
        Schedule s;
        s.elect("n1", "n2");
        s.install("n1", "n2", "n3");
        auto& follower = s.at("n2");
        const auto expired = node::Clock::now() - std::chrono::seconds(1);
        follower.last_leader_ = expired;
        msg::Message hb;
        hb.kind = msg::Kind::Heartbeat;
        hb.from = "n1";
        hb.ballot = {}; // stale even though the sender matches the known leader
        follower.handle(hb);
        CHECK(follower.last_leader_ == expired);
        hb.ballot = follower.promised_;
        follower.handle(hb);
        CHECK(follower.last_leader_ > expired);
        follower.tick();
        CHECK_FALSE(follower.candidate_);
        CHECK(follower.leader_ == "n1");
    }

    TEST_CASE("election progress: buffered work preserves an unfinished phase one")
    {
        Schedule s(5);
        auto& n = s.at("n1");
        n.start_election();
        s.deliver(msg::Kind::Prepare, "n1", "n2");
        s.deliver(msg::Kind::Promise, "n2", "n1");
        REQUIRE(n.promises_.size() == 2);
        s.deliver(msg::Kind::Prepare, "n1", "n3");
        const auto promise = s.take(msg::Kind::Promise, "n3", "n1");
        const auto ballot = n.promised_;
        for (const auto kind : {msg::Kind::Request, msg::Kind::TPCPrepare}) {
            msg::Message work;
            work.kind = kind;
            work.txn.id = "election-work";
            work.txn.sender = 1;
            work.txn.receiver = 2;
            work.txn.amount = 1;
            n.buffer(work);
            CHECK(n.elect_at_ == node::TimePoint{});
            // Only advance a wrongly armed stagger timer, never the actual
            // election timeout. The phase-one response is still in flight.
            if (n.elect_at_ != node::TimePoint{}) {
                n.elect_at_ = node::Clock::now() - std::chrono::seconds(1);
            }
            n.tick();
            CHECK(n.promised_ == ballot);
            CHECK(n.promises_.size() == 2);
        }
        s.deliver(promise);
        CHECK(n.is_leader_);
        CHECK(n.ballot_ == ballot);
    }

    TEST_CASE("election progress: stale stagger timer cannot replace candidacy but timeout retries")
    {
        Schedule s;
        auto& n = s.at("n1");
        n.start_election();
        const auto ballot = n.promised_;
        n.elect_at_ = node::Clock::now() - std::chrono::seconds(1);
        n.tick();
        CHECK(n.candidate_);
        CHECK(n.promised_ == ballot);
        n.last_leader_ = node::Clock::now() - std::chrono::seconds(1);
        n.tick();
        CHECK_FALSE(n.candidate_);
        REQUIRE(n.elect_at_ != node::TimePoint{});
        n.elect_at_ = node::Clock::now() - std::chrono::seconds(1);
        n.tick();
        CHECK(n.candidate_);
        CHECK(n.promised_.round == ballot.round + 1);
    }

    TEST_CASE("election progress: competing candidates yield to the highest deferred prepare")
    {
        Schedule s;
        for (const auto id : {"n1", "n2", "n3"}) {
            s.at(id).start_election();
        }
        s.deliver(msg::Kind::Prepare, "n2", "n1");
        s.deliver(msg::Kind::Prepare, "n3", "n1");
        s.deliver(msg::Kind::Prepare, "n3", "n2");
        REQUIRE(s.at("n1").pending_prepare_.has_value());
        CHECK(s.at("n1").pending_prepare_->ballot == s.at("n3").promised_);
        for (const auto id : {"n1", "n2"}) {
            s.at(id).last_leader_ = node::Clock::now() - std::chrono::seconds(1);
            s.at(id).tick();
            CHECK_FALSE(s.at(id).candidate_);
        }
        s.deliver(msg::Kind::Promise, "n1", "n3");
        CHECK(s.at("n3").is_leader_);
        CHECK(s.at("n3").ballot_.round == 1);
    }

    TEST_CASE("election progress: prepare arrival after expiry honors the highest deferred ballot")
    {
        Schedule s;
        auto& n = s.at("n1");
        n.last_leader_ = node::Clock::now();
        msg::Message high;
        high.kind = msg::Kind::Prepare;
        high.from = "n3";
        high.ballot = {3, 3};
        n.handle(high);
        REQUIRE(n.pending_prepare_.has_value());
        n.last_leader_ = node::Clock::now() - std::chrono::seconds(1);
        auto low = high;
        low.from = "n2";
        low.ballot = {2, 2};
        n.handle(low); // timer expired, but the periodic tick has not run yet
        CHECK(n.promised_ == high.ballot);
        CHECK(n.leader_ == "n3");
        CHECK_FALSE(n.pending_prepare_.has_value());
        CHECK(s.count(msg::Kind::Promise, "n1") == 1);
    }

    TEST_CASE("protocol regression: heartbeats recover a completely lost decision round and a lost sync")
    {
        for (const bool new_view : {false, true}) {
            CAPTURE(new_view);
            Schedule s;
            const auto t = transfer();
            s.prepare(t);
            std::string leader = "n1";
            std::string voter = "n2";
            if (new_view) {
                s.elect("n2", "n1");
                s.install("n2", "n1", "n3");
                leader = "n2";
                voter = "n1";
            }
            s.at(leader).tick_coordinators(node::Clock::now() + std::chrono::seconds(3));
            s.choose(leader, voter);
            // Lose the entire second round to n3: both legitimate emitted
            // messages, not merely a commit for an already accepted C/A.
            const auto accept = s.take(msg::Kind::Accept, leader, "n3");
            const auto commit = s.take(msg::Kind::Commit, leader, "n3");
            REQUIRE(accept.second);
            REQUIRE(commit.second);
            REQUIRE(s.at(leader).done_.at(t.id).status == msg::kStatusAborted);
            auto& follower = s.at("n3");
            REQUIRE_FALSE(follower.ca_log_.contains(1));
            REQUIRE(follower.db_->get(1) == 9);
            REQUIRE(follower.locks_.contains(1));
            const auto heartbeat = [&] {
                msg::Message hb;
                hb.kind = msg::Kind::Heartbeat;
                hb.ballot = s.at(leader).ballot_;
                hb.commit_upto = s.at(leader).last_exec_;
                s.at(leader).broadcast(hb);
                s.deliver(msg::Kind::Heartbeat, leader, "n3");
                s.deliver(msg::Kind::HeartbeatAck, "n3", leader);
            };
            heartbeat(); // establishes the watch, without a premature pull
            CHECK(s.count(msg::Kind::Sync, "n3") == 0);
            follower.stuck_ca_at_ = node::Clock::now() - std::chrono::seconds(1);
            heartbeat();
            const auto lost_sync = s.take(msg::Kind::Sync, "n3", leader);
            CHECK(lost_sync.items == std::vector<int>{1});
            heartbeat(); // rate limit still holds after losing that request
            CHECK(s.count(msg::Kind::Sync, "n3") == 0);
            follower.last_sync_ = node::Clock::now() - std::chrono::seconds(1);
            heartbeat();
            s.deliver(msg::Kind::Sync, "n3", leader);
            s.deliver(msg::Kind::SyncRep, leader, "n3");
            CHECK(follower.db_->get(1) == 10);
            CHECK(follower.locks_.empty());
            CHECK(follower.wal_.empty());
            CHECK(follower.missing_ca().empty());
            follower.last_sync_ = node::Clock::now() - std::chrono::seconds(1);
            heartbeat();
            CHECK(s.count(msg::Kind::Sync, "n3") == 0);
        }
    }

    TEST_CASE("protocol regression: a local refusal cannot suppress a later chosen transaction")
    {
        Schedule s;
        s.elect("n1", "n2");
        s.install("n1", "n2", "n3");
        auto t = transfer();
        t.amount = 11;
        s.at("n1").start_cross(t, 2);
        REQUIRE(s.at("n1").done_.at(t.id).status == msg::kStatusFailed);
        CHECK_FALSE(s.at("n1").decision_for(t.id).has_value());
        s.elect("n2", "n3");
        s.install("n2", "n1", "n3");
        auto deposit = t;
        deposit.id = "deposit";
        deposit.sender = 2;
        deposit.receiver = 1;
        deposit.amount = 2;
        s.at("n2").start_intra(deposit);
        s.choose("n2", "n3");
        s.deliver(msg::Kind::Commit, "n2", "n1");
        REQUIRE(s.at("n1").db_->get(1) == 12);
        s.at("n2").start_cross(t, 2);
        s.choose("n2", "n3");
        s.deliver(msg::Kind::Commit, "n2", "n1");
        CHECK(s.at("n1").db_->get(1) == 1);
        CHECK(s.at("n1").wal_.contains(t.id));
        CHECK_FALSE(s.at("n1").done_.contains(t.id));
        CHECK_FALSE(s.at("n1").decision_for(t.id).has_value());
    }

    TEST_CASE("protocol regression: transfer timeout retries the same request at every cluster replica")
    {
        Schedule s;
        client::Options o;
        o.config.clusters = 3;
        o.config.per_cluster = 3;
        o.config.items = 30;
        o.timeout = std::chrono::milliseconds(1);
        o.retries = 2;
        client::Client cl(o);
        cl.set_transport(&s);
        cl.set_live({{"n2", true}});
        const auto t = transfer();
        const auto result = cl.do_txn(t);
        CHECK_FALSE(result.replied);
        std::vector<std::string> targets;
        for (const auto& m : s.messages) {
            if (m.kind == msg::Kind::Request) {
                CHECK(m.txn.id == t.id);
                targets.push_back(m.to);
            }
        }
        CHECK(targets == std::vector<std::string>{"n1", "n1", "n2", "n3"});
    }

    TEST_CASE("protocol regression: duplicate prepare cannot expose an unreplicated abort vote or ACK")
    {
        Schedule s;
        s.elect("n4", "n5");
        s.install("n4", "n5", "n6");
        auto blocker = transfer();
        blocker.id = "blocker";
        blocker.sender = 11;
        blocker.receiver = 21;
        s.at("n4").start_cross(blocker, 3);
        s.choose("n4", "n5");
        auto t = transfer();
        msg::Message prep;
        prep.kind = msg::Kind::TPCPrepare;
        prep.from = "n1";
        prep.txn = t;
        s.at("n4").handle(prep);
        REQUIRE(s.at("n4").parts_.at(t.id).vote_abort);
        s.at("n4").handle(prep);
        CHECK(s.count(msg::Kind::TPCAbortVote, "n4") == 0);
        auto abort = prep;
        abort.kind = msg::Kind::TPCAbort;
        s.at("n4").handle(abort);
        CHECK(s.count(msg::Kind::TPCAck, "n4") == 0);
        s.choose("n4", "n5");
        CHECK(s.count(msg::Kind::TPCAbortVote, "n4") == 3);
        s.at("n4").handle(prep);
        CHECK(s.count(msg::Kind::TPCAbortVote, "n4") == 6);
    }

    TEST_CASE("protocol regression: participant view recovery applies an installed decision exactly once")
    {
        for (const bool election : {false, true}) {
            for (const bool commit : {false, true}) {
                CAPTURE(election);
                CAPTURE(commit);
                Schedule s;
                const auto t = transfer();
                s.prepare(t);
                s.elect("n4", "n5");
                s.install("n4", "n5", "n6");
                s.deliver(msg::Kind::TPCPrepare, "n1", "n4");
                s.deliver(msg::Kind::Accept, "n4", "n6");
                s.choose("n4", "n5");
                s.deliver(msg::Kind::Commit, "n4", "n5");
                s.deliver(msg::Kind::Commit, "n4", "n6");
                if (commit) {
                    s.deliver(msg::Kind::TPCPrepared, "n4", "n1");
                } else {
                    s.at("n1").tick_coordinators(node::Clock::now() + std::chrono::seconds(3));
                }
                s.choose("n1", "n2");
                s.deliver(commit ? msg::Kind::TPCCommit : msg::Kind::TPCAbort, "n1", "n4");
                s.choose("n4", "n5");
                if (election) {
                    s.elect("n6", "n4");
                } else {
                    s.elect("n5", "n4");
                    s.deliver(msg::Kind::NewView, "n5", "n6");
                }
                auto& n = s.at("n6");
                CHECK(n.db_->get(11) == (commit ? 11 : 10));
                CHECK(n.wal_.empty());
                CHECK(n.locks_.empty());
                REQUIRE(n.done_.contains(t.id));
                CHECK(n.done_.at(t.id).status == (commit ? msg::kStatusSuccess : msg::kStatusAborted));
                n.apply_installed_decisions();
                CHECK(n.db_->get(11) == (commit ? 11 : 10));
            }
        }
    }

    TEST_CASE("protocol regression: PREPARE waits for leader silence and own election waits for prepare quiet")
    {
        Schedule s;
        s.elect("n1", "n2");
        s.install("n1", "n2", "n3");
        auto& n = s.at("n2");
        const auto old = n.promised_;
        msg::Message prepare;
        prepare.kind = msg::Kind::Prepare;
        prepare.from = "n3";
        prepare.ballot = {2, 3};
        n.handle(prepare);
        CHECK(n.promised_ == old);
        REQUIRE(n.pending_prepare_.has_value());
        CHECK(s.count(msg::Kind::Promise, "n2") == 0);
        n.start_election();
        CHECK(n.promised_ == old);
        CHECK_FALSE(n.candidate_);
        CHECK(n.elect_at_ != node::TimePoint{});
        n.last_leader_ = node::Clock::now() - std::chrono::seconds(1);
        n.tick();
        CHECK(n.promised_ == prepare.ballot);
        CHECK_FALSE(n.pending_prepare_.has_value());
        CHECK(s.count(msg::Kind::Promise, "n2") == 1);
    }

    TEST_CASE("protocol regression: an idle established follower elects after leader silence")
    {
        Schedule s;
        s.elect("n1", "n2");
        s.install("n1", "n2", "n3");
        auto& n = s.at("n2");
        n.last_leader_ = node::Clock::now() - std::chrono::seconds(1);
        n.last_prepare_ = n.last_leader_;
        n.tick();
        REQUIRE(n.elect_at_ != node::TimePoint{});
        n.elect_at_ = node::Clock::now() - std::chrono::seconds(1);
        n.tick();
        CHECK(n.candidate_);
        CHECK(n.promised_.round == 2);
    }

    TEST_CASE("protocol regression: a participant inherits its pending prepare before a duplicate arrives")
    {
        Schedule s;
        const auto t = transfer();
        s.prepare(t);
        s.elect("n4", "n5");
        s.install("n4", "n5", "n6");
        s.deliver(msg::Kind::TPCPrepare, "n1", "n4");
        s.deliver(msg::Kind::Accept, "n4", "n5");
        s.elect("n5", "n6");
        s.install("n5", "n4", "n6");
        REQUIRE(s.at("n5").parts_.contains(t.id));
        CHECK(s.at("n5").locks_.at(11) == t.id);
        s.deliver(msg::Kind::TPCPrepare, "n1", "n5");
        CHECK(s.at("n5").next_seq_ == 2);
        CHECK_FALSE(s.at("n5").parts_.at(t.id).vote_abort);
        s.choose("n5", "n6");
        CHECK(s.at("n5").db_->get(11) == 11);
        CHECK(s.at("n5").parts_.at(t.id).prepared);
    }

    TEST_CASE("protocol regression: each strong read requires its own fresh quorum response")
    {
        Schedule s;
        s.elect("n1", "n2");
        s.install("n1", "n2", "n3");
        msg::Message hb;
        hb.kind = msg::Kind::Heartbeat;
        hb.ballot = s.at("n1").ballot_;
        s.at("n1").broadcast(hb);
        s.deliver(msg::Kind::Heartbeat, "n1", "n2");
        const auto old_ack = s.take(msg::Kind::HeartbeatAck, "n2", "n1");
        auto read = transfer();
        read.id = "read-one";
        read.read_only = true;
        s.at("n1").start_read(read);
        s.deliver(old_ack);
        CHECK_FALSE(s.at("n1").done_.contains(read.id));
        s.deliver(msg::Kind::Heartbeat, "n1", "n2");
        const auto first_ack = s.take(msg::Kind::HeartbeatAck, "n2", "n1");
        s.deliver(first_ack);
        REQUIRE(s.at("n1").done_.contains(read.id));
        CHECK(s.at("n1").done_.at(read.id).balance == 10);
        read.id = "read-two";
        s.at("n1").start_read(read);
        s.deliver(first_ack);
        CHECK_FALSE(s.at("n1").done_.contains(read.id));
        s.deliver(msg::Kind::Heartbeat, "n1", "n2");
        s.deliver(msg::Kind::HeartbeatAck, "n2", "n1");
        CHECK(s.at("n1").done_.contains(read.id));
    }

    TEST_CASE("protocol regression: read timeout and demotion never expose a tentative prepare")
    {
        Schedule s;
        const auto t = transfer();
        s.prepare(t);
        auto read = t;
        read.id = "locked-read";
        read.read_only = true;
        s.at("n1").start_read(read);
        s.deliver(msg::Kind::Heartbeat, "n1", "n2");
        s.deliver(msg::Kind::HeartbeatAck, "n2", "n1");
        s.at("n1").tick_reads(node::Clock::now() + std::chrono::seconds(2));
        CHECK_FALSE(s.at("n1").done_.contains(read.id));
        read.id = "eventual-read";
        read.level = msg::kEventual;
        s.at("n1").replica_read(read);
        CHECK(s.at("n1").done_.at(read.id).balance == 10);
        read.id = "demoted-read";
        read.level.clear();
        s.at("n1").start_read(read);
        s.elect("n2", "n1");
        s.at("n1").tick_reads(node::Clock::now() + std::chrono::seconds(2));
        CHECK_FALSE(s.at("n1").done_.contains(read.id));
        CHECK(s.at("n1").reads_.empty());
    }

    TEST_CASE("protocol regression: catch-up notices a delayed lower sequence decision after its cursor passed")
    {
        Schedule s;
        auto& n = s.at("n2");
        auto t = transfer();
        msg::Entry later;
        later.seq = 2;
        later.second = true;
        later.phase = msg::Phase::Cmt;
        later.committed = true;
        later.txn = t;
        n.store_entry(later);
        CHECK(n.lagging_ca(2) == 0);
        auto delayed = later;
        delayed.seq = 1;
        delayed.committed = false;
        n.store_entry(delayed);
        CHECK(n.lagging_ca(2) == 1);
    }

    TEST_CASE("protocol regression: inherited accepted request keeps its locks and executes a retry once")
    {
        Schedule s;
        s.elect("n1", "n2");
        s.install("n1", "n2", "n3");
        auto t = transfer();
        t.receiver = 2;
        msg::Message req;
        req.kind = msg::Kind::Request;
        req.from = "client";
        req.txn = t;
        s.at("n1").handle(req);
        s.deliver(msg::Kind::Accept, "n1", "n2");
        // Lose ACCEPTED and elect n2 with n3. The inherited accepted slot must
        // reserve its request ID and records before client retries are replayed.
        s.elect("n2", "n3");
        s.install("n2", "n1", "n3");
        REQUIRE(s.at("n2").seq_log_.at(1).txn.id == t.id);
        CHECK(s.at("n2").locks_.contains(1));
        CHECK(s.at("n2").locks_.contains(2));
        s.at("n2").handle(req);
        CHECK(s.at("n2").next_seq_ == 2);
        CHECK(s.at("n2").seq_log_.size() == 1);
        s.choose("n2", "n3");
        REQUIRE(s.at("n2").done_.contains(t.id));
        CHECK(s.at("n2").db_->get(1) == 9);
        CHECK(s.at("n2").db_->get(2) == 11);
        // An already completed request appearing in another committed slot
        // must not move money again either.
        auto duplicate = s.at("n2").seq_log_.at(1);
        duplicate.seq = 2;
        s.at("n2").store_entry(duplicate);
        s.at("n2").advance();
        CHECK(s.at("n2").db_->get(1) == 9);
        CHECK(s.at("n2").db_->get(2) == 11);
    }

    TEST_CASE("protocol regression: a self-transfer preserves money")
    {
        Schedule s;
        s.elect("n1", "n2");
        s.install("n1", "n2", "n3");
        auto t = transfer();
        t.receiver = t.sender;
        msg::Message req;
        req.kind = msg::Kind::Request;
        req.from = "client";
        req.txn = t;
        s.at("n1").handle(req);
        s.choose("n1", "n2");
        CHECK(s.at("n1").db_->get(1) == 10);
        CHECK(s.at("n1").done_.at(t.id).status == msg::kStatusSuccess);
        CHECK(s.at("n1").locks_.empty());
    }

    TEST_CASE("protocol regression: delayed participant vote cannot make the former coordinator propose")
    {
        Schedule s;
        const auto t = transfer();
        s.prepare(t);
        s.elect("n4", "n5");
        s.install("n4", "n5", "n6");
        // Produce a PREPARED through the real participant prepare quorum.
        s.deliver(msg::Kind::TPCPrepare, "n1", "n4");
        s.choose("n4", "n5");
        const auto delayed = s.take(msg::Kind::TPCPrepared, "n4", "n1");

        s.elect("n2", "n1");
        s.install("n2", "n1", "n3");
        s.at("n2").tick_coordinators(node::Clock::now() + std::chrono::seconds(1));
        s.choose("n2", "n3");
        REQUIRE(s.at("n2").done_.at(t.id).status == msg::kStatusAborted);
        // n2's final commit notices are delayed. n1 still has coordinator state
        // and its debit, but it must not propose at n2's ballot.
        const auto before = s.count(msg::Kind::Accept, "n1");
        s.deliver(delayed);
        CHECK(s.count(msg::Kind::Accept, "n1") == before);
        CHECK_FALSE(s.at("n1").coords_.at(t.id).prepared);
        CHECK_FALSE(s.at("n1").coords_.at(t.id).proposed);
        CHECK_FALSE(s.at("n1").ca_log_.contains(1));
        s.deliver(msg::Kind::TPCPrepared, "n1", "n2");
        CHECK(s.at("n2").is_leader_);
        CHECK(s.at("n2").ca_log_.at(1).phase == msg::Phase::Abrt);
        s.deliver(msg::Kind::Commit, "n2", "n1");
        s.deliver(msg::Kind::Commit, "n2", "n3");
        s.elect("n1", "n3");
        for (const auto& id : {"n1", "n2", "n3"}) {
            CHECK(s.at(id).done_.at(t.id).status == msg::kStatusAborted);
            CHECK(s.at(id).db_->get(1) == 10);
            CHECK(s.at(id).locks_.empty());
            CHECK(s.at(id).wal_.empty());
        }
    }

    TEST_CASE("protocol regression: stale abort votes and follower ticks cannot mutate coordinator decisions")
    {
        Schedule s;
        const auto t = transfer();
        s.prepare(t);
        s.elect("n2", "n1");
        s.install("n2", "n1", "n3");
        const auto before = s.count(msg::Kind::Accept, "n1");
        vote(s, t, msg::Kind::TPCAbortVote);
        s.at("n1").tick_coordinators(node::Clock::now() + std::chrono::hours(1));
        CHECK_FALSE(s.at("n1").coords_.at(t.id).part_aborted);
        CHECK_FALSE(s.at("n1").coords_.at(t.id).proposed);
        CHECK_FALSE(s.at("n1").ca_log_.contains(1));
        CHECK(s.count(msg::Kind::Accept, "n1") == before);
    }

    TEST_CASE("protocol regression: coordinator keeps retrying its chosen decision past twenty sends until ACK")
    {
        for (const auto phase : {msg::Phase::Cmt, msg::Phase::Abrt}) {
            CAPTURE(msg::phase_name(phase));
            Schedule s;
            const auto t = transfer();
            s.prepare(t);
            if (phase == msg::Phase::Cmt) {
                vote(s, t, msg::Kind::TPCPrepared);
            } else {
                s.at("n1").tick_coordinators(node::Clock::now() + std::chrono::seconds(3));
            }
            s.choose("n1", "n2");
            const auto kind = phase == msg::Phase::Cmt ? msg::Kind::TPCCommit : msg::Kind::TPCAbort;
            const auto initial = s.count(kind, "n1");
            REQUIRE(initial == 3);
            auto now = node::Clock::now();
            for (int i = 0; i < 25; ++i) {
                now += std::chrono::seconds(1);
                s.at("n1").tick_coordinators(now);
            }
            CHECK(s.count(kind, "n1") == initial + 25 * 3);
            vote(s, t, msg::Kind::TPCAck);
            const auto acked = s.count(kind, "n1");
            s.at("n1").tick_coordinators(now + std::chrono::hours(1));
            CHECK(s.count(kind, "n1") == acked);
        }
    }

    TEST_CASE("protocol regression: a view installs a learned decision after prepare already executed exactly once")
    {
        for (const bool election : {false, true}) {
            for (const auto phase : {msg::Phase::Cmt, msg::Phase::Abrt}) {
                CAPTURE(election);
                CAPTURE(msg::phase_name(phase));
                Schedule s;
                const auto t = transfer();
                s.prepare(t);
                if (phase == msg::Phase::Cmt) {
                    vote(s, t, msg::Kind::TPCPrepared);
                } else {
                    s.at("n1").tick_coordinators(node::Clock::now() + std::chrono::seconds(3));
                }
                s.choose("n1", "n3");
                // n2 executed P but missed the entire C/A round. It learns the
                // committed decision either in its own promise quorum or NV.
                if (election) {
                    s.elect("n2", "n1");
                } else {
                    s.elect("n3", "n1");
                    s.deliver(msg::Kind::NewView, "n3", "n2");
                }
                auto& learned = s.at("n2");
                const auto balance = phase == msg::Phase::Cmt ? 9 : 10;
                const auto status = phase == msg::Phase::Cmt ? msg::kStatusSuccess : msg::kStatusAborted;
                REQUIRE(learned.ca_log_.at(1).committed);
                CHECK(learned.last_exec_ == 1);
                CHECK(learned.db_->get(1) == balance);
                CHECK(learned.wal_.empty());
                CHECK(learned.locks_.empty());
                REQUIRE(learned.done_.contains(t.id));
                CHECK(learned.done_.at(t.id).status == status);
                CHECK(learned.ca_done_.contains(1));
                const auto accepts = s.count(msg::Kind::Accept, "n2");
                learned.tick_coordinators(node::Clock::now() + std::chrono::seconds(10));
                CHECK(s.count(msg::Kind::Accept, "n2") == accepts);
                CHECK(learned.ca_log_.at(1).phase == phase);
                msg::Message duplicate;
                duplicate.kind = msg::Kind::NewView;
                if (election) {
                    s.elect("n3", "n2");
                    s.deliver(msg::Kind::NewView, "n3", "n2");
                }
                duplicate.from = "n3";
                duplicate.ballot = learned.ballot_;
                duplicate.entries = learned.snapshot_entries();
                learned.handle(duplicate);
                CHECK(learned.db_->get(1) == balance);
                CHECK(learned.wal_.empty());
                CHECK(learned.locks_.empty());
                CHECK(learned.done_.at(t.id).status == status);
            }
        }
    }
}
