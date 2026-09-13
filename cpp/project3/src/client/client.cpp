#include "client/client.hpp"

#include <algorithm>
#include <random>
#include <thread>

namespace client {
namespace {

std::mt19937_64& rng()
{
    static thread_local std::mt19937_64 gen{std::random_device{}()};
    return gen;
}

constexpr Duration kMinBackoff = std::chrono::milliseconds(10);
constexpr Duration kMaxBackoff = std::chrono::milliseconds(200);

} // namespace

Duration backoff(int n)
{
    Duration d = kMinBackoff;
    for (int i = 1; i < n && d < kMaxBackoff; ++i) {
        d *= 2;
    }
    if (d > kMaxBackoff) {
        d = kMaxBackoff;
    }
    const auto count = static_cast<std::uint64_t>(d.count());
    std::uniform_int_distribution<std::uint64_t> dist(0, count > 0 ? count - 1 : 0);
    return d / 2 + Duration(static_cast<Duration::rep>(dist(rng())));
}

Client::Client(Options o) : opts_(std::move(o)), cfg_(opts_.config)
{
    if (opts_.fresh_incarnation) { incarnation_ = std::to_string(rng()()) + ":" + std::to_string(rng()()) + ":"; }
    if (opts_.retries <= 0) {
        opts_.retries = 4;
    }
    if (opts_.timeout.count() == 0) {
        opts_.timeout = std::chrono::seconds(1);
    }
    if (opts_.admin_wait.count() == 0) {
        opts_.admin_wait = std::chrono::seconds(3);
    }
    reset_leaders();
}

Client::~Client() { stop(); }

void Client::start()
{
    if (started_) {
        return;
    }
    started_ = true;
    loop_.start(std::chrono::nanoseconds(0), nullptr);
}

void Client::stop()
{
    if (!started_) {
        return;
    }
    started_ = false;
    loop_.stop();
}

void Client::deliver(msg::Message&& m)
{
    loop_.post([this, m = std::move(m)]() mutable { handle(m); });
}

void Client::handle(const msg::Message& m)
{
    switch (m.kind) {
    case msg::Kind::Reply: {
        std::shared_ptr<Pend> p;
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (m.epoch != cfg_.epoch) {
                return;
            }
            // A sequential or eventual read is answered by whichever replica
            // was asked, so its sender says nothing about who leads.  Learning
            // a leader from it would point every later write at a follower.
            if (!m.txn.stale()) {
                if (!m.leader.empty()) {
                    if (const int cl = msg::cluster_of_node(msg::node_index(m.leader), cfg_.per_cluster);
                        cl > 0) {
                        leaders_[cl] = m.leader;
                    }
                } else if (!m.from.empty() && m.status != msg::kStatusNotLeader) {
                    if (const int cl = msg::cluster_of_node(msg::node_index(m.from), cfg_.per_cluster);
                        cl > 0) {
                        leaders_[cl] = m.from;
                    }
                }
            }
            if (auto it = pends_.find(m.txn.id); it != pends_.end()) {
                p = it->second;
            }
        }
        if (!p) {
            return;
        }
        {
            std::lock_guard<std::mutex> lock(p->mu);
            if (m.status == msg::kStatusNotLeader) {
                p->hints++;
            } else if (!p->reply) {
                p->reply = m;
            }
        }
        p->cv.notify_all();
        break;
    }
    case msg::Kind::AdminReply: {
        std::shared_ptr<AdminSlot> slot;
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (auto it = admins_.find(m.req_id); it != admins_.end()) {
                slot = it->second;
            }
        }
        if (!slot) {
            return;
        }
        {
            std::lock_guard<std::mutex> lock(slot->mu);
            if (!slot->reply) {
                slot->reply = m;
            }
        }
        slot->cv.notify_all();
        break;
    }
    default:
        break;
    }
}

msg::Config Client::config() const
{
    std::lock_guard<std::mutex> lock(mu_);
    return cfg_;
}

void Client::set_config(const msg::Config& cfg)
{
    {
        std::lock_guard<std::mutex> lock(mu_);
        cfg_ = cfg;
    }
    reset_leaders();
}

void Client::add_overrides(const std::map<int, int>& ov)
{
    std::lock_guard<std::mutex> lock(mu_);
    for (const auto& [item, cl] : ov) {
        cfg_.overrides[item] = cl;
    }
}

// The driver may describe failures, but client routing must discover them by
// timeout. Keep this driver API without using its information for requests.
void Client::set_live(const std::map<std::string, bool>& live)
{
    (void)live;
}

int Client::cluster_of(int id) const
{
    std::lock_guard<std::mutex> lock(mu_);
    return cfg_.cluster_of(id);
}

std::vector<std::string> Client::all_nodes() const
{
    std::lock_guard<std::mutex> lock(mu_);
    std::vector<std::string> out;
    const int n = cfg_.clusters * cfg_.per_cluster;
    out.reserve(static_cast<std::size_t>(n));
    for (int i = 1; i <= n; ++i) {
        out.push_back(msg::node_id(i));
    }
    return out;
}

std::vector<std::string> Client::candidates(int cl) const
{
    return msg::nodes_of(cl, cfg_.per_cluster);
}

// reset_leaders points every cluster back at its first node, which is where
// the project requires the client to send at the start of each test set.
void Client::reset_leaders()
{
    std::lock_guard<std::mutex> lock(mu_);
    for (int cl = 1; cl <= cfg_.clusters; ++cl) {
        leaders_[cl] = msg::node_id((cl - 1) * cfg_.per_cluster + 1);
        rr_[cl] = 0;
    }
}

void Client::reset_stats()
{
    {
        std::lock_guard<std::mutex> lock(stat_mu_);
        latencies_.clear();
        commits_ = 0;
        accepted_ = 0;
        total_ = 0;
    }
    reset_leaders();
}

msg::Txn Client::next_txn(int sender, int receiver, std::int64_t amount, bool read_only)
{
    return next_txn_at(sender, receiver, amount, read_only, "");
}

msg::Txn Client::next_txn_at(int sender, int receiver, std::int64_t amount, bool read_only,
                             const std::string& level)
{
    const std::int64_t ts = ++seq_;
    msg::Txn t;
    t.id = std::string(kEndpoint) + ":" + incarnation_ + std::to_string(ts);
    t.sender = sender;
    t.receiver = receiver;
    t.amount = amount;
    t.read_only = read_only;
    t.client = kEndpoint;
    t.ts = ts;
    t.level = msg::norm_level(level);
    return t;
}

Result Client::do_txn(const msg::Txn& t)
{
    Result r = attempt(t);
    record(r);
    return r;
}

Result Client::submit(int sender, int receiver, std::int64_t amount, bool read_only)
{
    return submit_at(sender, receiver, amount, read_only, "");
}

Result Client::submit_at(int sender, int receiver, std::int64_t amount, bool read_only,
                         const std::string& level)
{
    const TimePoint start = Clock::now();
    Result r = attempt(next_txn_at(sender, receiver, amount, read_only, level));
    while (r.retries < opts_.retry_locked && r.locked_out()) {
        const int tries = r.retries + 1;
        std::this_thread::sleep_for(backoff(tries));
        r = attempt(next_txn_at(sender, receiver, amount, read_only, level));
        r.retries = tries;
    }
    r.sent = start;
    r.latency = r.done - start;
    record(r);
    return r;
}

// attempt sends one request and waits for its reply, retargeting on leader
// hints and timeouts.  It records no statistics; do_txn and submit do.
Result Client::attempt(const msg::Txn& t)
{
    auto p = std::make_shared<Pend>();
    std::string target;
    std::string first;
    int cl = 0;
    {
        std::lock_guard<std::mutex> lock(mu_);
        pends_[t.id] = p;
        cl = cfg_.cluster_of(t.sender);
        first = msg::node_id((cl - 1) * cfg_.per_cluster + 1);
        target = leaders_.contains(cl) ? leaders_[cl] : first;
        if (t.stale()) {
            // A sequential or eventual read goes to any replica of the
            // cluster, picked round robin so the load spreads and so that
            // consecutive reads of a set genuinely visit different replicas.
            rr_[cl]++;
            const auto nodes = candidates(cl);
            target = nodes[static_cast<std::size_t>(rr_[cl]) % nodes.size()];
        }
    }
    struct Cleanup {
        Client* c;
        std::string id;
        ~Cleanup()
        {
            std::lock_guard<std::mutex> lock(c->mu_);
            c->pends_.erase(id);
        }
    } cleanup{this, t.id};

    const TimePoint start = Clock::now();
    Result res;
    res.txn = t;
    res.sent = start;
    int hints_seen = 0;
    int attempts = 0;
    bool broadcast_retry = false;
    while (attempts < opts_.retries) {
        if (target.empty()) {
            target = first;
        }
        if (tr_ != nullptr) {
            msg::Message req;
            req.kind = msg::Kind::Request;
            req.from = kEndpoint;
            req.to = target;
            req.txn = t;
            {
                std::lock_guard<std::mutex> lock(mu_);
                req.epoch = cfg_.epoch;
            }
            if (broadcast_retry) {
                std::vector<std::string> peers;
                {
                    std::lock_guard<std::mutex> lock(mu_);
                    peers = candidates(cl);
                }
                for (const auto& peer : peers) {
                    req.to = peer;
                    tr_->send(peer, req);
                }
            } else {
                tr_->send(target, std::move(req));
            }
            broadcast_retry = false;
        }
        std::optional<msg::Message> reply;
        bool hinted = false;
        {
            std::unique_lock<std::mutex> lock(p->mu);
            const int seen = hints_seen;
            const bool got = p->cv.wait_for(lock, opts_.timeout,
                                            [&] { return p->reply.has_value() || p->hints > seen; });
            if (got && p->reply) {
                reply = p->reply;
            } else if (got) {
                hinted = true;
                hints_seen = p->hints;
            }
        }
        if (reply) {
            res.status = reply->status;
            res.reason = reply->reason;
            res.balance = reply->balance;
            res.from = reply->from;
            res.done = Clock::now();
            res.latency = res.done - start;
            res.replied = true;
            return res;
        }
        if (hinted) {
            // The node told us who the leader is; retarget without burning an
            // attempt (bounded so a leaderless cluster still terminates).
            if (hints_seen > 8) {
                attempts++;
            }
            std::lock_guard<std::mutex> lock(mu_);
            target = leaders_[cl];
            continue;
        }
        attempts++;
        broadcast_retry = !t.read_only;
        {
            std::lock_guard<std::mutex> lock(mu_);
            rr_[cl]++;
            const auto nodes = candidates(cl);
            target = nodes[static_cast<std::size_t>(rr_[cl]) % nodes.size()];
            if (!t.stale()) {
                // A stale read is meant to visit an arbitrary replica, so the
                // one it moves on to must not be recorded as the leader.
                leaders_[cl] = target;
            }
        }
    }
    res.done = Clock::now();
    res.latency = res.done - start;
    return res;
}

void Client::record(const Result& r)
{
    std::lock_guard<std::mutex> lock(stat_mu_);
    total_++;
    if (r.replied) {
        latencies_.push_back(r.latency);
    }
    if (r.committed()) {
        commits_++;
    }
    if (r.accepted()) {
        accepted_++;
    }
    history_.push_back(r.txn);
}

std::vector<msg::Txn> Client::history() const
{
    std::lock_guard<std::mutex> lock(stat_mu_);
    return history_;
}

void Client::clear_history()
{
    std::lock_guard<std::mutex> lock(stat_mu_);
    history_.clear();
}

Stats Client::snapshot(Duration wall) const
{
    std::vector<Duration> lat;
    Stats s;
    {
        std::lock_guard<std::mutex> lock(stat_mu_);
        lat = latencies_;
        s.total = total_;
        s.commits = commits_;
        s.accepted = accepted_;
    }
    s.replied = static_cast<int>(lat.size());
    s.wall = wall;
    if (lat.empty()) {
        return s;
    }
    std::sort(lat.begin(), lat.end());
    Duration sum{};
    for (const auto& d : lat) {
        sum += d;
    }
    s.mean = sum / static_cast<Duration::rep>(lat.size());
    s.median = lat[lat.size() / 2];
    s.p99 = lat[(lat.size() * 99) / 100];
    s.max = lat.back();
    if (wall.count() > 0) {
        s.throughput = static_cast<double>(s.commits + s.accepted)
                       / std::chrono::duration_cast<std::chrono::duration<double>>(wall).count();
    }
    return s;
}

// ------------------------------------------------------------ admin channel

std::expected<msg::Message, std::string> Client::admin(const std::string& node, msg::Message m)
{
    const std::int64_t id = ++req_id_;
    auto slot = std::make_shared<AdminSlot>();
    {
        std::lock_guard<std::mutex> lock(mu_);
        admins_[id] = slot;
    }
    struct Cleanup {
        Client* c;
        std::int64_t id;
        ~Cleanup()
        {
            std::lock_guard<std::mutex> lock(c->mu_);
            c->admins_.erase(id);
        }
    } cleanup{this, id};

    m.req_id = id;
    m.from = kEndpoint;
    m.to = node;
    if (tr_ == nullptr) {
        return std::unexpected("client: no transport");
    }
    tr_->send(node, std::move(m));
    std::unique_lock<std::mutex> lock(slot->mu);
    if (!slot->cv.wait_for(lock, opts_.admin_wait, [&] { return slot->reply.has_value(); })) {
        return std::unexpected("client: admin request to " + node + " timed out");
    }
    return *slot->reply;
}

std::map<std::string, msg::Message> Client::admin_all(
    const std::vector<std::string>& nodes, const std::function<msg::Message(const std::string&)>& mk)
{
    std::mutex out_mu;
    std::map<std::string, msg::Message> out;
    std::vector<std::thread> threads;
    threads.reserve(nodes.size());
    for (const auto& id : nodes) {
        threads.emplace_back([&, id] {
            auto r = admin(id, mk(id));
            if (!r) {
                return;
            }
            std::lock_guard<std::mutex> lock(out_mu);
            out[id] = std::move(*r);
        });
    }
    for (auto& t : threads) {
        t.join();
    }
    return out;
}

} // namespace client
