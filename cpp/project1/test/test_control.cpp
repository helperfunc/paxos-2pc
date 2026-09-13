#include <algorithm>
#include <atomic>
#include <map>
#include <mutex>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

#include "doctest/doctest.h"
#include "driver/runner.hpp"
#include "node/node.hpp"

using namespace pb;

namespace {

const std::vector<std::string> kNodes = {"n1", "n2", "n3", "n4", "n5"};

// Fail before applying a control request, or apply it and lose its reply.
// Protocol sends are counted independently from the simulated control plane.
class ControlCluster final : public driver::Cluster {
public:
    ControlCluster() {
        for (const auto& id : kNodes) {
            msg::NodeStatus st;
            st.id = id;
            st.live = true;
            st.is_leader = id == "n1";
            st.ballot = {1, 1};
            st.balances = {{"A", 10}, {"B", 10}};
            states[id] = st;
        }
    }

    std::vector<std::string> nodes() const override { return kNodes; }
    bool set_live(const std::string& id, bool live) override {
        changes.emplace_back(id, live);
        const bool fail = fail_live && *fail_live == std::pair{id, live} && failures_left != 0;
        if (!fail || apply_before_failure) states.at(id).live = live;
        if (fail && failures_left > 0) --failures_left;
        return !fail;
    }
    bool begin_set(const std::string& id, int set) override {
        begun.emplace_back(id, set);
        return id != fail_begin;
    }
    std::optional<msg::NodeStatus> status(const std::string& id) override {
        if (id == unavailable_status) return std::nullopt;
        return states.at(id);
    }
    std::optional<std::map<std::string, int>> db(const std::string& id) override {
        return states.at(id).balances;
    }
    std::optional<std::vector<msg::LogLine>> log_lines(const std::string&) override {
        return std::vector<msg::LogLine>{{1, {1, 1}, {"A", 7, {"A", "B", 1}, false},
                                         msg::kStatusAccepted, {}}};
    }
    std::optional<std::string> seq_status(const std::string&, int) override {
        return msg::kStatusAccepted;
    }
    std::optional<std::vector<msg::ViewRecord>> views(const std::string&) override {
        return std::vector<msg::ViewRecord>{};
    }
    std::optional<std::vector<msg::CheckpointRecord>> checkpoints(const std::string&) override {
        return std::vector<msg::CheckpointRecord>{};
    }
    void send(const std::string&, const msg::Envelope& e) override {
        ++sends;
        if (e.kind != msg::Kind::Request) return;
        {
            std::lock_guard lock(sent_mutex);
            requests[e.req.key()] = e.req;
        }
        msg::Envelope reply;
        reply.kind = msg::Kind::Reply;
        reply.from = "n1";
        reply.ballot = {1, 1};
        reply.client = e.req.client;
        reply.ts = e.req.ts;
        reply.result = msg::kResultSuccess;
        if (inbox) inbox->deliver(reply);
    }
    void set_inbox(std::shared_ptr<Inbox> in) override { inbox = std::move(in); }
    void close() override {}
    std::map<std::string, msg::Request> submitted() {
        std::lock_guard lock(sent_mutex);
        return requests;
    }

    std::map<std::string, msg::NodeStatus> states;
    std::vector<std::pair<std::string, bool>> changes;
    std::vector<std::pair<std::string, int>> begun;
    std::optional<std::pair<std::string, bool>> fail_live;
    int failures_left = -1;
    bool apply_before_failure = false;
    std::string fail_begin;
    std::string unavailable_status;
    std::atomic<int> sends{0};
    std::shared_ptr<Inbox> inbox;
    std::mutex sent_mutex;
    std::map<std::string, msg::Request> requests;
};

testcase::Set transfer_set(int number = 5) {
    testcase::Set s;
    s.number = number;
    s.live_nodes = {"n1", "n2"};
    testcase::Step transfer;
    transfer.txn = {"A", "B", 1};
    s.steps.push_back(transfer);
    return s;
}

driver::Options options(ControlCluster& cluster, std::ostringstream& output,
                        std::vector<testcase::Set> sets = {}) {
    driver::Options o;
    o.cluster = &cluster;
    o.clients = {"A", "B"};
    o.sets = std::move(sets);
    o.out = &output;
    o.client_timeout = Millis(20);
    o.max_sends = 1;
    o.settle_after_live = Millis(1);
    o.converge_timeout = Millis(1);
    return o;
}

std::size_t count(const std::string& text, const std::string& part) {
    std::size_t n = 0;
    for (auto pos = text.find(part); pos != std::string::npos; pos = text.find(part, pos + 1)) ++n;
    return n;
}

}  // namespace

TEST_SUITE("control") {

TEST_CASE("failed setup stops automatic execution before transactions or a completed report") {
    for (const bool reconnect : {false, true}) {
        ControlCluster cluster;
        cluster.fail_live = reconnect ? std::pair{"n1", true} : std::pair{"n3", false};
        std::ostringstream output;
        auto o = options(cluster, output, {transfer_set()});
        o.automatic = true;
        driver::Runner runner(std::move(o));
        std::istringstream in;
        CHECK_THROWS_AS(runner.run(in), std::runtime_error);
        CHECK(cluster.sends == 0);
        CHECK(runner.report().empty());
        CHECK(output.str().find("sets complete") == std::string::npos);
        CHECK(output.str().find("SET 5") == std::string::npos);
        CHECK(output.str().find("-- transactions --") == std::string::npos);
    }
}

TEST_CASE("a failed begin_set does not label or submit the case") {
    ControlCluster cluster;
    cluster.fail_begin = "n2";
    std::ostringstream output;
    driver::Runner runner(options(cluster, output));
    CHECK_THROWS_AS(runner.run_set(transfer_set()), std::runtime_error);
    CHECK(cluster.sends == 0);
    CHECK(cluster.changes.empty());
    CHECK(output.str().find("SET 5") == std::string::npos);
    CHECK(runner.report().empty());
    cluster.fail_begin.clear();
    CHECK_NOTHROW(runner.run_set(transfer_set()));
    REQUIRE(cluster.submitted().size() == 1);
    CHECK(output.str().find("SET 5") != std::string::npos);
}

TEST_CASE("failed set_live replies never determine PrintDB connectivity") {
    for (const bool applied : {false, true}) {
        ControlCluster cluster;
        cluster.fail_live = {"n3", false};
        cluster.apply_before_failure = applied;
        std::ostringstream output;
        driver::Runner runner(options(cluster, output));
        CHECK_THROWS_AS(runner.run_set(transfer_set()), std::runtime_error);
        runner.print_db();
        CHECK((output.str().find("n3* ") != std::string::npos) == applied);
        CHECK((output.str().find("n3  ") != std::string::npos) == !applied);
        CHECK(output.str().find("A=10") != std::string::npos);
        CHECK(cluster.sends == 0);
    }
}

TEST_CASE("unavailable status is reported without inventing offline state") {
    ControlCluster cluster;
    cluster.unavailable_status = "n3";
    std::ostringstream output;
    driver::Runner runner(options(cluster, output));
    runner.print_db();
    runner.print_log("n3");
    CHECK(output.str().find("n3: error: control call failed") != std::string::npos);
    CHECK(output.str().find("PrintLog n3 -- (status unavailable") != std::string::npos);
    CHECK(output.str().find("live=false") == std::string::npos);
    CHECK(output.str().find("n3*") == std::string::npos);
    CHECK(output.str().find("(A, B, 1)") != std::string::npos);
}

TEST_CASE("interactive setup failures retain the case and inspection prompt") {
    ControlCluster cluster;
    cluster.fail_live = {"n3", false};
    std::ostringstream output;
    driver::Runner runner(options(cluster, output, {transfer_set(), transfer_set(6)}));
    std::istringstream in("next\nprintdb\nprintlog n3\nprintstatus 1\nstate\nnext\nquit\n");
    CHECK_NOTHROW(runner.run(in));
    CHECK(count(output.str(), "set 5 is incomplete") == 2);
    CHECK(output.str().find("next: set 6") == std::string::npos);
    CHECK(output.str().find("-- PrintDB --") != std::string::npos);
    CHECK(output.str().find("-- PrintLog n3 --") != std::string::npos);
    CHECK(output.str().find("n3:A") != std::string::npos);
    CHECK(output.str().find("-- node state --") != std::string::npos);
    CHECK(cluster.sends == 0);
}

TEST_CASE("LF failure resumes the same target without repeating earlier transactions") {
    for (const bool applied : {false, true}) {
        ControlCluster cluster;
        cluster.fail_live = {"n1", false};
        cluster.apply_before_failure = applied;
        cluster.failures_left = 1;
        auto s = transfer_set();
        s.live_nodes = kNodes;
        testcase::Step lf;
        lf.fail_leader = true;
        s.steps.push_back(lf);
        testcase::Step after;
        after.txn = {"B", "A", 2};
        s.steps.push_back(after);
        std::ostringstream output;
        driver::Runner runner(options(cluster, output));
        CHECK_THROWS_AS(runner.run_set(s), std::runtime_error);
        REQUIRE(cluster.submitted().size() == 1);
        CHECK(runner.report().empty());
        CHECK(output.str().find("LF: failed the current leader") == std::string::npos);
        const auto controls_before_bench = cluster.changes.size();
        CHECK_THROWS_AS(runner.bench(driver::BenchOptions{}), std::runtime_error);
        CHECK(cluster.changes.size() == controls_before_bench);

        // A different leader can emerge while the user inspects the failure.
        // Retrying must still refer to the original LF request.
        cluster.states.at("n2").is_leader = true;
        cluster.states.at("n2").ballot = {2, 2};
        CHECK_NOTHROW(runner.run_set(s));
        CHECK(cluster.submitted().size() == 2);
        CHECK(runner.outcomes().size() == 2);
        CHECK(std::count(cluster.changes.begin(), cluster.changes.end(), std::pair<std::string, bool>{"n1", false}) == 2);
        CHECK(std::count(cluster.changes.begin(), cluster.changes.end(), std::pair<std::string, bool>{"n2", false}) == 0);
        CHECK(output.str().find("resuming set 5 at row 2") != std::string::npos);
    }
}

TEST_CASE("LF cannot silently continue when node status cannot be checked") {
    ControlCluster cluster;
    cluster.unavailable_status = "n3";
    auto s = transfer_set();
    s.live_nodes = kNodes;
    testcase::Step lf;
    lf.fail_leader = true;
    s.steps.insert(s.steps.begin(), lf);
    std::ostringstream output;
    driver::Runner runner(options(cluster, output));
    CHECK_THROWS_AS(runner.run_set(s), std::runtime_error);
    CHECK(cluster.sends == 0);
    CHECK(output.str().find("nothing to fail") == std::string::npos);
    CHECK(runner.report().empty());
}

TEST_CASE("an explicit skip clears the paused case and its LF target") {
    ControlCluster cluster;
    cluster.fail_live = {"n1", false};
    auto s = transfer_set(5);
    s.live_nodes = kNodes;
    testcase::Step lf;
    lf.fail_leader = true;
    s.steps.insert(s.steps.begin(), lf);
    auto next = transfer_set(6);
    next.live_nodes = kNodes;
    std::ostringstream output;
    driver::Runner runner(options(cluster, output, {s, next}));
    std::istringstream in("next\nskip\nnext\nquit\n");
    CHECK_NOTHROW(runner.run(in));
    CHECK(output.str().find("set 5 is incomplete") != std::string::npos);
    CHECK(output.str().find("skipping set 5") != std::string::npos);
    CHECK(output.str().find("SET 6") != std::string::npos);
    CHECK(cluster.submitted().size() == 1);
    CHECK_FALSE(runner.report().empty());
}

TEST_CASE("benchmark reconnect failure stops funding and preserves the prompt") {
    ControlCluster cluster;
    cluster.fail_live = {"n3", true};
    std::ostringstream output;
    driver::Runner runner(options(cluster, output));
    CHECK_THROWS_AS(runner.bench(driver::BenchOptions{}), std::runtime_error);
    std::istringstream in("bench\nprintdb\nquit\n");
    CHECK_NOTHROW(runner.run(in));
    CHECK(cluster.sends == 0);
    CHECK(output.str().find("benchmark setup") != std::string::npos);
    CHECK(output.str().find("benchmark: funding") == std::string::npos);
    CHECK(output.str().find("-- SmallBank benchmark --") == std::string::npos);
    CHECK(output.str().find("-- PrintDB --") != std::string::npos);
}

TEST_CASE("a disconnected node still answers control queries and freezes protocol state") {
    node::Config cfg;
    cfg.id = "n3";
    cfg.peers = kNodes;
    cfg.clients = {"A", "B"};
    cfg.tick = Millis(1);
    node::Node node(cfg);
    node.start();
    msg::Envelope e;
    e.kind = msg::Kind::Commit;
    e.from = "n1";
    e.ballot = {1, 1};
    e.seq = 1;
    e.req = {"A", 1, {"A", "B", 2}, false};
    node.deliver(e);
    e.kind = msg::Kind::Accept;
    e.seq = 2;
    e.req = {"B", 2, {"B", "A", 1}, false};
    node.deliver(e);
    REQUIRE(node.status().max_seq == 2);

    node::CtrlRequest control;
    control.op = node::CtrlOp::SetLive;
    control.live = false;
    REQUIRE(node.handle_ctrl(control).ok);
    const auto before_db = node.db();
    const auto before_log = node.log_lines();
    const auto before_status = node.status();
    REQUIRE_FALSE(before_status.live);
    REQUIRE(before_db.at("A") == 8);
    REQUIRE(before_log.size() == 2);

    e.seq = 3;
    e.ballot = {100, 1};
    e.req = {"A", 3, {"A", "B", 3}, false};
    e.entries = {{e.ballot, e.seq, e.req}};
    e.balances = {{"A", 0}, {"B", 20}};
    for (const auto kind : {msg::Kind::Request, msg::Kind::Prepare, msg::Kind::NewView,
                            msg::Kind::Accept, msg::Kind::Commit, msg::Kind::SyncResp,
                            msg::Kind::StateResp}) {
        e.kind = kind;
        node.deliver(e);
    }
    // Synchronous control calls also wait until queued protocol messages have
    // passed through the offline gate, so this does not depend on sleeps.
    control.op = node::CtrlOp::DB;
    CHECK(node.handle_ctrl(control).db == before_db);
    control.op = node::CtrlOp::Log;
    const auto after_log = node.handle_ctrl(control).lines;
    REQUIRE(after_log.size() == before_log.size());
    for (std::size_t i = 0; i < before_log.size(); ++i) CHECK(after_log[i].str() == before_log[i].str());
    control.op = node::CtrlOp::Status;
    const auto after = node.handle_ctrl(control).status;
    CHECK_FALSE(after.live);
    CHECK(after.ballot == before_status.ballot);
    CHECK(after.promised == before_status.promised);
    CHECK(after.last_exec == before_status.last_exec);
    CHECK(after.max_seq == before_status.max_seq);
    control.op = node::CtrlOp::SeqStatus;
    control.seq = 2;
    CHECK(node.handle_ctrl(control).seq_status == msg::kStatusAccepted);
    control.seq = 3;
    CHECK(node.handle_ctrl(control).seq_status == msg::kStatusNone);
}

}  // TEST_SUITE
