#include "driver/inproc.hpp"

namespace driver {

std::expected<std::unique_ptr<InProc>, std::string> InProc::create(const InProcOptions& in)
{
    InProcOptions o = in;
    if (o.clusters == 0) {
        o.clusters = 3;
    }
    if (o.per_cluster == 0) {
        o.per_cluster = 3;
    }
    if (o.items == 0) {
        o.items = 9000;
    }
    msg::Config cfg;
    cfg.clusters = o.clusters;
    cfg.per_cluster = o.per_cluster;
    cfg.items = o.items;
    cfg.start = 10;

    auto p = std::unique_ptr<InProc>(new InProc());
    const int total = o.clusters * o.per_cluster;
    for (int i = 1; i <= total; ++i) {
        const std::string id = msg::node_id(i);
        node::Options no;
        no.id = id;
        no.dir = o.dir;
        no.verbose = o.verbose;
        no.timers = o.timers;
        no.config = cfg;
        auto n = node::Node::create(no);
        if (!n) {
            return std::unexpected(n.error());
        }
        node::Node* raw = n->get();
        auto tr = transport::Mem::create(p->net, id, [raw](msg::Message&& m) { raw->deliver(std::move(m)); });
        if (!tr) {
            return std::unexpected(tr.error());
        }
        raw->set_transport(tr->get());
        raw->start();
        p->nodes.push_back(std::move(*n));
        p->transports_.push_back(std::move(*tr));
    }

    client::Options co;
    co.config = cfg;
    co.retries = o.retries;
    co.timeout = o.timeout;
    co.retry_locked = o.retry_locked;
    if (o.admin_wait > client::Duration{}) {
        co.admin_wait = o.admin_wait;
    }
    p->client = std::make_unique<client::Client>(co);
    client::Client* craw = p->client.get();
    auto ctr = transport::Mem::create(p->net, client::kEndpoint,
                                      [craw](msg::Message&& m) { craw->deliver(std::move(m)); });
    if (!ctr) {
        return std::unexpected(ctr.error());
    }
    craw->set_transport(ctr->get());
    craw->start();
    p->transports_.push_back(std::move(*ctr));

    Options dopts;
    dopts.cl = craw;
    dopts.out = o.out;
    dopts.window = o.window;
    dopts.serial = o.serial;
    dopts.verbose = o.verbose;
    dopts.consistency = o.consistency;
    dopts.summary = o.summary;
    p->driver = std::make_unique<Driver>(dopts);
    return p;
}

InProc::~InProc() { close(); }

void InProc::close()
{
    if (closed_) {
        return;
    }
    closed_ = true;
    // Transports first: closing one guarantees no handler of its endpoint is
    // still running, so the replicas can then be stopped and destroyed.
    for (auto& t : transports_) {
        t->close();
    }
    if (client) {
        client->stop();
    }
    for (auto& n : nodes) {
        n->stop();
    }
    driver.reset();
    nodes.clear();
    client.reset();
    transports_.clear();
}

std::optional<std::int64_t> InProc::balance(const std::string& node_id, int item)
{
    msg::Message m;
    m.kind = msg::Kind::AdminPrintBalance;
    m.items = {item};
    auto r = client->admin(node_id, std::move(m));
    if (!r || !r->ok) {
        return std::nullopt;
    }
    return r->balance;
}

std::vector<int> InProc::locks(const std::string& node_id)
{
    msg::Message m;
    m.kind = msg::Kind::AdminStatus;
    auto r = client->admin(node_id, std::move(m));
    if (!r) {
        return {};
    }
    return r->items;
}

} // namespace driver
