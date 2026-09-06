#include "doctest.h"

#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "driver/inproc.hpp"
#include "helpers.hpp"

// The two-phase commit termination protocol.
//
// A participant that has voted PREPARED is *in doubt*: the coordinator may
// already have committed, so deciding anything on its own would be unsafe.  It
// therefore blocks -- holding its locks and its prepared state -- and asks the
// coordinator cluster for the decision every --decision-retry until somebody
// answers.  These tests take the coordinator cluster away at exactly that
// moment and require the participant to survive it.
namespace {

using namespace std::chrono_literals;

// blocking_timers are the fast test timers with the coordinator's PREPARED
// deadline pushed out of reach.  Every test below has to get a participant
// into the in-doubt state and then take the whole coordinator cluster away
// *before* the coordinator resolves the transaction; a two-phase commit that
// timed out on its own would already know the answer and prove nothing.
node::Timers blocking_timers()
{
    node::Timers t = test::fast_timers();
    t.prepared = 30s;
    return t;
}

using Want = std::function<bool(const std::string&, const msg::Message&)>;

struct System {
    test::TempDir dir;
    std::ostringstream out;
    std::unique_ptr<driver::InProc> p;

    // held counts the messages the current filter is holding back, and seen
    // counts the ones it is only watching go past.
    std::mutex mu;
    int held = 0;
    int seen = 0;

    explicit System(node::Timers tm)
    {
        driver::InProcOptions o;
        o.clusters = 3;
        o.per_cluster = 3;
        o.items = 9000;
        o.dir = dir.str();
        o.out = &out;
        o.window = 16;
        o.timers = tm;
        o.retries = 4;
        o.timeout = 400ms;
        o.retry_locked = 8;
        o.admin_wait = 20s;
        auto made = driver::InProc::create(o);
        REQUIRE(made.has_value());
        p = std::move(*made);
    }

    ~System()
    {
        if (p) {
            p->net.set_filter(nullptr);
            p->close();
        }
    }

    client::Client& cl() { return *p->client; }

    std::vector<std::string> every_node() const { return p->client->all_nodes(); }

    // warm_up runs one transfer per cluster so that every cluster has elected
    // a leader before the interesting part of a test begins.
    void warm_up(const std::vector<std::pair<int, int>>& pairs)
    {
        std::map<std::string, bool> live;
        for (const auto& n : every_node()) {
            live[n] = true;
        }
        REQUIRE(p->driver->flush(live).has_value());
        for (const auto& [s, r] : pairs) {
            const auto res = cl().submit(s, r, 1, false);
            REQUIRE_MESSAGE(res.status == msg::kStatusSuccess,
                            "warm-up transfer (" << s << "," << r << ",1) = " << res.status << "\n"
                                                 << out.str());
        }
    }

    // hold installs a filter that keeps every message want selects out of the
    // network for good; the protocol has to cope without them.
    void hold(Want want)
    {
        held = 0;
        p->net.set_filter([this, want = std::move(want)](const std::string& to, const msg::Message& m) {
            if (!want(to, m)) {
                return true;
            }
            const std::lock_guard<std::mutex> g(mu);
            ++held;
            return false;
        });
    }

    // watch installs a filter that counts what want selects and delivers it
    // all the same: an observation hook, used to prove that a replica really
    // is sending the termination protocol's requests.
    void watch(Want want)
    {
        seen = 0;
        p->net.set_filter([this, want = std::move(want)](const std::string& to, const msg::Message& m) {
            (void)to;
            if (want(to, m)) {
                const std::lock_guard<std::mutex> g(mu);
                ++seen;
            }
            return true;
        });
    }

    void restore() { p->net.set_filter(nullptr); }

    int count(int System::* field)
    {
        const std::lock_guard<std::mutex> g(mu);
        return this->*field;
    }

    void wait_held(int want, std::chrono::milliseconds timeout)
    {
        wait_count(&System::held, want, timeout, "held back");
    }

    void wait_seen(int want, std::chrono::milliseconds timeout)
    {
        wait_count(&System::seen, want, timeout, "observed");
    }

    void wait_count(int System::* field, int want, std::chrono::milliseconds timeout, const char* what)
    {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        for (;;) {
            const int got = count(field);
            if (got >= want) {
                return;
            }
            if (std::chrono::steady_clock::now() > deadline) {
                FAIL(got << " message(s) " << what << ", want " << want << "\n" << out.str());
                return;
            }
            std::this_thread::sleep_for(5ms);
        }
    }

    void fail_nodes(const std::vector<std::string>& ids)
    {
        for (const auto& id : ids) {
            msg::Message m;
            m.kind = msg::Kind::AdminFail;
            REQUIRE(p->client->admin(id, m).has_value());
        }
        std::this_thread::sleep_for(150ms);
    }

    void recover_node(const std::string& id)
    {
        msg::Message m;
        m.kind = msg::Kind::AdminRecover;
        REQUIRE(p->client->admin(id, m).has_value());
    }

    msg::Message status(const std::string& id)
    {
        msg::Message m;
        m.kind = msg::Kind::AdminStatus;
        auto r = p->client->admin(id, std::move(m));
        REQUIRE_MESSAGE(r.has_value(), "status of " << id);
        return *r;
    }

    // max_ballot_round reports the highest ballot round any of the named
    // replicas is in.  A cluster that elects a leader raises it, which is how
    // the tests below show that an election happened.
    int max_ballot_round(const std::vector<std::string>& nodes)
    {
        int best = 0;
        for (const auto& n : nodes) {
            best = std::max(best, status(n).ballot.round);
        }
        return best;
    }

    // wait_leader waits until one of the named replicas reports that it is the
    // leader, and returns it.  Which replica that is has to be discovered
    // rather than assumed: leadership is demand-driven, and a scheduling
    // hiccup longer than the election timeout is enough to hand it to somebody
    // else.
    std::string wait_leader(std::chrono::milliseconds timeout, const std::vector<std::string>& nodes)
    {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        for (;;) {
            for (const auto& n : nodes) {
                if (status(n).ok) {
                    return n;
                }
            }
            if (std::chrono::steady_clock::now() > deadline) {
                FAIL("none of the replicas leads after the timeout\n" << out.str());
                return {};
            }
            std::this_thread::sleep_for(20ms);
        }
    }

    void want_balance(int item, std::int64_t want, const std::vector<std::string>& nodes)
    {
        for (const auto& n : nodes) {
            const auto got = p->balance(n, item);
            REQUIRE_MESSAGE(got.has_value(), n << " does not hold item " << item);
            CHECK_MESSAGE(*got == want,
                          n << ": item " << item << " = " << *got << ", want " << want << "\n" << out.str());
        }
    }

    bool holds(int item, std::int64_t want, const std::vector<std::string>& nodes)
    {
        for (const auto& n : nodes) {
            const auto got = p->balance(n, item);
            if (!got || *got != want) {
                return false;
            }
        }
        return true;
    }

    void wait_balance(int item, std::int64_t want, std::chrono::milliseconds timeout,
                      const std::vector<std::string>& nodes)
    {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        for (;;) {
            if (holds(item, want, nodes)) {
                return;
            }
            if (std::chrono::steady_clock::now() > deadline) {
                want_balance(item, want, nodes); // reports which replica disagrees
                return;
            }
            std::this_thread::sleep_for(10ms);
        }
    }

    void wait_lock_held(const std::string& node_id, int item, std::chrono::milliseconds timeout)
    {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        for (;;) {
            for (int id : p->locks(node_id)) {
                if (id == item) {
                    return;
                }
            }
            if (std::chrono::steady_clock::now() > deadline) {
                FAIL(node_id << " does not hold a lock on " << item << "\n" << out.str());
                return;
            }
            std::this_thread::sleep_for(10ms);
        }
    }

    void wait_locks_released_on(const std::string& node_id, std::chrono::milliseconds timeout)
    {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        for (;;) {
            if (p->locks(node_id).empty()) {
                return;
            }
            if (std::chrono::steady_clock::now() > deadline) {
                FAIL(node_id << " still holds locks\n" << out.str());
                return;
            }
            std::this_thread::sleep_for(10ms);
        }
    }

    void wait_locks_released(std::chrono::milliseconds timeout)
    {
        for (const auto& n : every_node()) {
            wait_locks_released_on(n, timeout);
        }
    }

    void check_invariants() { CHECK_MESSAGE(p->driver->verify(), out.str()); }
};

// prepare_then_isolate_the_coordinator drives a cross-shard transfer to the
// point where the participant cluster has voted PREPARED and then disconnects
// every replica of the coordinator cluster, so the participant is left in doubt
// with nobody to ask.
//
// The vote is held back on its way to the coordinator, so the coordinator never
// gets to decide; with blocking_timers it cannot fall back on its deadline
// either.  The client sees what the project says it should see from a dead
// coordinator -- nothing -- and the helper does not return until it has given
// up, so that everything the tests observe afterwards is the protocol's own
// doing and not a request the client was still retrying.
void prepare_then_isolate_the_coordinator(System& s)
{
    s.hold([](const std::string& to, const msg::Message& m) {
        return m.kind == msg::Kind::TPCPrepared && msg::node_index(to) <= 3;
    });

    auto done = std::async(std::launch::async, [&s] { return s.cl().submit(1005, 3005, 1, false); });

    // The participant has credited the receiver, written its WAL record and
    // taken the lock: it is prepared, and from here on only the coordinator may
    // decide the transaction.
    s.wait_balance(3005, 11, 4s, {"n4", "n5", "n6"});
    s.wait_lock_held("n4", 3005, 2s);
    s.wait_held(1, 2s);

    s.fail_nodes({"n1", "n2", "n3"});
    s.restore();

    REQUIRE_MESSAGE(done.wait_for(10s) == std::future_status::ready,
                    "the client never gave up on the dead coordinator\n" << s.out.str());
    const auto r = done.get();
    REQUIRE_MESSAGE(!r.replied, "(1005,3005,1) = " << r.status
                                                   << "; a dead coordinator cluster answers nothing\n"
                                                   << s.out.str());
}

} // namespace

TEST_SUITE("system")
{
    // The core of the termination protocol.  The participant has voted
    // PREPARED, so the coordinator may already have committed; deciding
    // anything on its own would be unsafe.  The old implementation aborted
    // unilaterally after three seconds, which is the deviation from textbook
    // 2PC this replaces.
    //
    // The participant must therefore hold its locks and its prepared state for
    // as long as the coordinator cluster is unreachable, and the inquiry it
    // keeps sending must be enough, all by itself, to make the recovered
    // coordinator cluster elect a leader and resolve the transaction -- no
    // client request ever arrives after the recovery.
    TEST_CASE("an in-doubt participant blocks until the coordinator comes back")
    {
        System s(blocking_timers());
        s.warm_up({{1001, 1002}, {3001, 3002}});
        prepare_then_isolate_the_coordinator(s);

        const int before = s.max_ballot_round({"n1", "n2", "n3"});

        // Three seconds of doubt: the participant must not resolve it.  Both
        // halves of the prepare round stay exactly as they were, which is also
        // why money is conserved throughout -- the coordinator's debit and the
        // participant's credit are both applied and both undoable.
        const auto deadline = std::chrono::steady_clock::now() + 3s;
        while (std::chrono::steady_clock::now() < deadline) {
            s.want_balance(3005, 11, {"n4", "n5", "n6"});
            s.want_balance(1005, 9, {"n1", "n2", "n3"});
            REQUIRE_MESSAGE(!s.p->locks("n4").empty(),
                            "the participant released its locks while in doubt\n" << s.out.str());
            std::this_thread::sleep_for(250ms);
        }
        s.check_invariants();

        // Nothing is submitted from here on: the only traffic that can reach
        // c1 is the participant's decision request.
        for (const auto& n : {"n1", "n2", "n3"}) {
            s.recover_node(n);
        }

        s.wait_balance(3005, 10, 6s, {"n4", "n5", "n6"});
        s.wait_balance(1005, 10, 6s, {"n1", "n2", "n3"});
        s.wait_locks_released(4s);

        const int after = s.max_ballot_round({"n1", "n2", "n3"});
        CHECK_MESSAGE(after > before, "the coordinator cluster did not elect a leader from the inquiry: "
                                          << "ballot round " << after << ", was " << before << "\n"
                                          << s.out.str());
        s.check_invariants();
    }

    // The other half, and the reason the unilateral abort was unsafe: here the
    // coordinator *did* commit -- its C entry reached a majority and the client
    // was told "success" -- and only the 2PC COMMIT message to the participant
    // went missing before the whole coordinator cluster disappeared.  A
    // participant that aborted on its own would undo a committed transfer and
    // lose a unit of money.
    //
    // The decision is answered out of the reply cache by a single recovered
    // replica, without an election: knowing the outcome does not take a quorum.
    TEST_CASE("an in-doubt participant learns a commit the coordinator already made")
    {
        System s(blocking_timers());
        s.warm_up({{1001, 1002}, {3001, 3002}});

        s.hold([](const std::string& to, const msg::Message& m) {
            const int i = msg::node_index(to);
            return m.kind == msg::Kind::TPCCommit && i >= 4 && i <= 6;
        });
        const auto r = s.cl().submit(1005, 3005, 1, false);
        REQUIRE_MESSAGE(r.status == msg::kStatusSuccess,
                        "(1005,3005,1) = " << r.status << "; the coordinator commits on its own cluster\n"
                                           << s.out.str());
        s.wait_held(1, 2s);
        s.fail_nodes({"n1", "n2", "n3"});
        s.restore();

        // The coordinator kept the debit; the participant is in doubt and keeps
        // the credit and the lock.
        s.want_balance(1005, 9, {"n1", "n2", "n3"});
        s.wait_balance(3005, 11, 4s, {"n4", "n5", "n6"});
        s.wait_lock_held("n4", 3005, 2s);

        std::this_thread::sleep_for(1s);
        REQUIRE_MESSAGE(!s.p->locks("n4").empty(),
                        "the participant released its locks with no coordinator to ask\n" << s.out.str());

        // One replica of the coordinator cluster is enough: it has the outcome
        // in its reply cache and answers the decision request directly.
        s.recover_node("n2");

        s.wait_locks_released_on("n4", 6s);
        s.wait_balance(3005, 11, 4s, {"n4", "n5", "n6"});
        s.want_balance(1005, 9, {"n1", "n2", "n3"});

        for (const auto& n : {"n1", "n3"}) {
            s.recover_node(n);
        }
        s.wait_locks_released(4s);
        s.check_invariants();
    }

    // Fail the in-doubt participant's own leader.  The prepared state and the
    // locks live in the replicated log, so the replica that takes over inherits
    // the doubt -- and must take over the inquiry with it, or the transaction
    // would be stranded even after the coordinator cluster came back.
    TEST_CASE("a new participant leader continues the termination protocol")
    {
        System s(blocking_timers());
        s.warm_up({{1001, 1002}, {3001, 3002}});
        prepare_then_isolate_the_coordinator(s);

        // Which replica of c2 leads has to be looked up, not assumed.
        const std::string lead = s.wait_leader(4s, {"n4", "n5", "n6"});
        std::vector<std::string> rest;
        for (const auto& n : {"n4", "n5", "n6"}) {
            if (n != lead) {
                rest.emplace_back(n);
            }
        }
        REQUIRE(rest.size() == 2);

        // Count the decision requests the *other* replicas of c2 send, and keep
        // delivering them: one of them can only send it after taking over.
        s.watch([&lead](const std::string&, const msg::Message& m) {
            return m.kind == msg::Kind::TPCDecisionReq && m.from != lead;
        });

        const int before = s.max_ballot_round(rest);
        s.fail_nodes({lead}); // the participant leader, mid-doubt

        // c2 elects a new leader, which inherits the prepared entry, keeps the
        // lock and picks the inquiry up where its predecessor left it.
        s.wait_seen(1, 6s);
        const int after = s.max_ballot_round(rest);
        CHECK_MESSAGE(after > before, "c2 did not elect a new leader: ballot round "
                                          << after << ", was " << before << "\n"
                                          << s.out.str());
        s.want_balance(3005, 11, rest);
        const std::size_t still_locked = s.p->locks(rest[0]).size() + s.p->locks(rest[1]).size();
        CHECK_MESSAGE(still_locked > 0,
                      "the new participant leader dropped the in-doubt locks\n" << s.out.str());
        s.restore();

        // The coordinator cluster comes back, is woken by the new leader's
        // inquiry, finds a prepare entry with no decision, and aborts it.
        for (const auto& n : {"n1", "n2", "n3"}) {
            s.recover_node(n);
        }
        s.wait_balance(3005, 10, 6s, rest);
        s.wait_balance(1005, 10, 6s, {"n1", "n2", "n3"});

        s.recover_node(lead); // catches up with the abort it slept through
        s.wait_balance(3005, 10, 4s, {lead});
        s.wait_locks_released(4s);
        s.check_invariants();
    }
}
