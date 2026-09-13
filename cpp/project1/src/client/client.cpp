#include "client/client.hpp"

#include <algorithm>
#include <chrono>
#include <format>
#include <utility>

namespace pb::client {

std::string Abandoned::str() const {
    return std::format("{} ts={} {} (issued in set {})", client, ts, txn.str(), set);
}

Hub::Hub(Config cfg) : cfg_(std::move(cfg)) {
    if (cfg_.timeout.count() == 0) cfg_.timeout = Millis(1000);
    if (cfg_.max_sends == 0) cfg_.max_sends = 5;
    for (const auto& c : cfg_.clients) {
        State s;
        s.id = c;
        clients_.emplace(c, std::move(s));
        hint_snapshot_[c] = kFirstLeader;
        abandoned_[c];
    }
}

Hub::~Hub() { close(); }

void Hub::start() {
    if (running_) return;
    running_ = true;
    loop_.start();
}

void Hub::close() {
    if (!running_) return;
    running_ = false;
    // Fail anything still outstanding so no caller waits on a broken promise.
    loop_.call([this] {
        for (auto& [id, c] : clients_) {
            if (c.busy) {
                Outcome o{c.id, c.req.txn, c.req.ts, kNoReply, 0,
                          std::chrono::microseconds(0), c.sends};
                c.done.set_value(o);
                c.busy = false;
            }
            while (!c.queue.empty()) {
                Job j = std::move(c.queue.front());
                c.queue.pop_front();
                j.done.set_value(
                    Outcome{c.id, j.txn, 0, kNoReply, 0, std::chrono::microseconds(0), 0});
            }
        }
    });
    loop_.stop();
    loop_.join();
}

std::future<Outcome> Hub::submit_as(const std::string& id, const msg::Txn& t) {
    std::promise<Outcome> pr;
    auto fut = pr.get_future();
    auto it = clients_.find(id);
    if (it == clients_.end()) {
        pr.set_value(Outcome{id, t, 0, "unknown client", 0, std::chrono::microseconds(0), 0});
        return fut;
    }
    auto job = std::make_shared<Job>(Job{t, std::move(pr)});
    loop_.post([this, id, job]() mutable {
        State& c = clients_.at(id);
        c.queue.push_back(std::move(*job));
        if (!c.busy) start_next(c);
    });
    return fut;
}

void Hub::start_next(State& c) {
    if (c.queue.empty()) {
        c.busy = false;
        return;
    }
    Job j = std::move(c.queue.front());
    c.queue.pop_front();
    c.busy = true;
    c.done = std::move(j.done);
    ++ts_;
    c.req = msg::Request{c.id, ts_, j.txn, false};
    c.sends = 1;
    {
        std::lock_guard lk(late_mu_);
        c.set = cur_set_;
    }
    c.start = Clock::now();
    transmit(c, /*broadcast=*/c.hint_leader.empty());
    arm_timer(c);
}

void Hub::transmit(State& c, bool broadcast) {
    msg::Envelope e;
    e.kind = msg::Kind::Request;
    e.from = msg::kClientID;
    e.req = c.req;
    if (!broadcast) {
        cfg_.send(c.hint_leader, e);
        return;
    }
    // The client does not know who is alive, so it broadcasts to every node.
    for (const auto& n : cfg_.nodes) cfg_.send(n, e);
}

void Hub::arm_timer(State& c) {
    const std::string id = c.id;
    const auto expected = c.req.ts;
    c.timer = loop_.after(cfg_.timeout, [this, id, expected] {
        auto it = clients_.find(id);
        if (it == clients_.end()) return;
        State& s = it->second;
        if (!s.busy || s.req.ts != expected) return;  // already finished
        on_timeout(id, s.timer);
    });
}

void Hub::on_timeout(const std::string& id, EventLoop::TimerId /*timer*/) {
    State& c = clients_.at(id);
    if (c.sends >= cfg_.max_sends) {
        // Give up, but remember the timestamp: the request may still commit
        // later, and the reply must not be thrown away when it finally
        // arrives.
        abandon(c);
        finish(c, kNoReply);
        return;
    }
    ++c.sends;
    transmit(c, /*broadcast=*/true);
    arm_timer(c);
}

void Hub::finish(State& c, const std::string& result, int value) {
    const auto latency =
        std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - c.start);
    Outcome o{c.id, c.req.txn, c.req.ts, result, value, latency, c.sends};
    loop_.cancel(c.timer);
    c.busy = false;
    c.done.set_value(o);
    start_next(c);
}

// ------------------------------------------------- abandoned requests

void Hub::begin_set(int n) {
    std::lock_guard lk(late_mu_);
    cur_set_ = n;
}

// abandon records the request its client has just given up on.
void Hub::abandon(const State& c) {
    std::lock_guard lk(late_mu_);
    auto tbl = abandoned_.find(c.id);
    if (tbl == abandoned_.end()) return;
    tbl->second[c.req.ts] =
        AbandonedReq{Abandoned{c.id, c.req.txn, c.req.ts, c.set, c.sends}, Clock::now(), {}};
}

// note_late attributes a reply to an abandoned request, if there is one with
// that timestamp whose outcome is still unknown. It is idempotent: the first
// reply for a timestamp wins, so the same late outcome is never reported twice,
// no matter how many copies of the reply arrive.
void Hub::note_late(const msg::Envelope& e) {
    if (e.kind != msg::Kind::Reply || e.client.empty()) return;
    std::lock_guard lk(late_mu_);
    auto tbl = abandoned_.find(e.client);
    if (tbl == abandoned_.end()) return;
    auto it = tbl->second.find(e.ts);
    if (it == tbl->second.end() || !it->second.result.empty()) return;
    it->second.result = e.result;
    late_.push_back(LateOutcome{
        it->second.req, e.result,
        std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - it->second.gave_up)});
}

std::vector<LateOutcome> Hub::take_late() {
    std::lock_guard lk(late_mu_);
    std::vector<LateOutcome> out;
    out.swap(late_);
    return out;
}

std::vector<Abandoned> Hub::unresolved() const {
    std::lock_guard lk(late_mu_);
    std::vector<Abandoned> out;
    for (const auto& [id, tbl] : abandoned_) {
        for (const auto& [ts, a] : tbl) {
            if (a.result.empty()) out.push_back(a.req);
        }
    }
    std::ranges::sort(out, [](const Abandoned& a, const Abandoned& b) { return a.ts < b.ts; });
    return out;
}

void Hub::note_leader(State& c, const msg::Ballot& b) {
    if (b.is_zero()) return;
    const std::string leader = b.leader_id();
    if (leader.empty()) return;
    // A ballot lower than the one the client already knows about is ignored: a
    // lagging replica must not send a client back to a replaced leader.
    if (b.cmp(c.hint_ballot) < 0) return;
    c.hint_leader = leader;
    c.hint_ballot = b;
    std::lock_guard lk(hint_mu_);
    hint_snapshot_[c.id] = leader;
    recent_ = leader;
}

void Hub::deliver(const msg::Envelope& e) {
    if (e.kind != msg::Kind::Reply && e.kind != msg::Kind::Nack) return;
    loop_.post([this, e] {
        // A reply for a timestamp its client has given up on is recorded here,
        // because that client may well be idle - or busy with a later request -
        // when it arrives, and would otherwise drop it as stale.
        note_late(e);
        auto it = clients_.find(e.client);
        if (it == clients_.end()) return;
        State& c = it->second;
        if (e.kind == msg::Kind::Nack) {
            // A backup we addressed telling us who the leader is. Update the
            // hint and keep waiting for the real reply.
            note_leader(c, e.high);
            return;
        }
        note_leader(c, e.ballot);
        if (!c.busy || e.ts != c.req.ts) return;  // stale reply: ignore
        finish(c, e.result, e.value);
    });
}

std::shared_ptr<Inbox> Hub::inbox() {
    return std::make_shared<InboxFn>([this](const msg::Envelope& e) { deliver(e); });
}

std::string Hub::leader() const {
    std::lock_guard lk(hint_mu_);
    return recent_;
}

std::map<std::string, std::string> Hub::hints() const {
    std::lock_guard lk(hint_mu_);
    return hint_snapshot_;
}

}  // namespace pb::client
