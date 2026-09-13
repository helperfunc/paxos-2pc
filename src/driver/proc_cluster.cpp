#include "driver/proc_cluster.hpp"

#include <format>
#include <utility>

namespace pb::driver {
namespace {

std::vector<std::byte> encode_request(const node::CtrlRequest& req) {
    Writer w;
    req.encode(w);
    return w.take();
}

}  // namespace

ProcCluster::~ProcCluster() { close(); }

std::expected<void, std::string> ProcCluster::start(ProcOptions opts) {
    opts_ = std::move(opts);
    if (opts_.exe.empty()) {
        auto exe = executable_path();
        if (!exe) return std::unexpected(exe.error());
        opts_.exe = *exe;
    }
    for (const auto& [id, addr] : opts_.node_addrs) order_.push_back(id);

    std::string peers;
    for (const auto& id : order_) {
        if (!peers.empty()) peers += ',';
        peers += std::format("{}={}", id, opts_.node_addrs.at(id));
    }

    // The client endpoint that receives REPLY and NACK messages.
    auto client_addr = net::parse_address(opts_.client_addr);
    if (!client_addr) return std::unexpected(client_addr.error());
    if (auto r = server_.start(*client_addr, inbox_, nullptr); !r) {
        return std::unexpected(
            std::format("listen on client address {}: {}", opts_.client_addr, r.error()));
    }

    std::map<std::string, std::string> addrs = opts_.node_addrs;
    addrs[msg::kClientID] = opts_.client_addr;
    transport_ = std::make_unique<TcpTransport>(std::string(msg::kClientID), addrs);

    for (const auto& id : order_) {
        std::vector<std::string> args{"node",     "--id",  id,
                                      "--listen", opts_.node_addrs.at(id),
                                      "--peers",  peers,
                                      "--client", opts_.client_addr};
        if (opts_.verbose) args.emplace_back("--verbose");
        if (opts_.checkpoint_period != 0) {
            args.emplace_back("--checkpoint-period");
            args.push_back(std::to_string(opts_.checkpoint_period));
        }
        if (auto r = procs_.spawn(opts_.exe, args); !r) {
            close();
            return std::unexpected(std::format("start {}: {}", id, r.error()));
        }
    }

    for (const auto& id : order_) {
        auto addr = net::parse_address(opts_.node_addrs.at(id));
        if (!addr) return std::unexpected(addr.error());
        auto cl = std::make_unique<CtrlClient>();
        if (auto r = cl->connect(*addr, Millis(10000)); !r) {
            close();
            return std::unexpected(std::format("connect to {}: {}", id, r.error()));
        }
        ctrl_.emplace(id, std::move(cl));
    }
    return {};
}

std::optional<node::CtrlReply> ProcCluster::call(const std::string& id,
                                                 const node::CtrlRequest& req) {
    auto it = ctrl_.find(id);
    if (it == ctrl_.end()) return std::nullopt;
    auto payload = encode_request(req);
    auto raw = it->second->call(payload);
    if (!raw) return std::nullopt;
    Reader r(*raw);
    auto rep = node::CtrlReply::decode(r);
    if (!r.ok() || !rep.ok) return std::nullopt;
    return rep;
}

bool ProcCluster::set_live(const std::string& id, bool live) {
    node::CtrlRequest req;
    req.op = node::CtrlOp::SetLive;
    req.live = live;
    return call(id, req).has_value();
}

bool ProcCluster::begin_set(const std::string& id, int set) {
    node::CtrlRequest req;
    req.op = node::CtrlOp::BeginSet;
    req.set = set;
    return call(id, req).has_value();
}

std::optional<msg::NodeStatus> ProcCluster::status(const std::string& id) {
    node::CtrlRequest req;
    req.op = node::CtrlOp::Status;
    auto rep = call(id, req);
    if (!rep) return std::nullopt;
    return rep->status;
}

std::optional<std::map<std::string, int>> ProcCluster::db(const std::string& id) {
    node::CtrlRequest req;
    req.op = node::CtrlOp::DB;
    auto rep = call(id, req);
    if (!rep) return std::nullopt;
    return rep->db;
}

std::optional<std::vector<msg::LogLine>> ProcCluster::log_lines(const std::string& id) {
    node::CtrlRequest req;
    req.op = node::CtrlOp::Log;
    auto rep = call(id, req);
    if (!rep) return std::nullopt;
    return rep->lines;
}

std::optional<std::string> ProcCluster::seq_status(const std::string& id, int seq) {
    node::CtrlRequest req;
    req.op = node::CtrlOp::SeqStatus;
    req.seq = seq;
    auto rep = call(id, req);
    if (!rep) return std::nullopt;
    return rep->seq_status;
}

std::optional<std::vector<msg::ViewRecord>> ProcCluster::views(const std::string& id) {
    node::CtrlRequest req;
    req.op = node::CtrlOp::Views;
    auto rep = call(id, req);
    if (!rep) return std::nullopt;
    return rep->views;
}

std::optional<std::vector<msg::CheckpointRecord>> ProcCluster::checkpoints(
    const std::string& id) {
    node::CtrlRequest req;
    req.op = node::CtrlOp::Checkpoints;
    auto rep = call(id, req);
    if (!rep) return std::nullopt;
    return rep->checkpoints;
}

void ProcCluster::send(const std::string& id, const msg::Envelope& e) {
    if (transport_) transport_->send(id, e);
}

void ProcCluster::close() {
    if (closed_) return;
    closed_ = true;
    // Ask the replicas to exit cleanly, then make sure with the job object.
    node::CtrlRequest bye;
    bye.op = node::CtrlOp::Shutdown;
    auto payload = encode_request(bye);
    for (auto& [id, cl] : ctrl_) {
        (void)cl->call(payload);
        cl->close();
    }
    ctrl_.clear();
    procs_.kill_all();
    if (transport_) transport_->close();
    transport_.reset();
    server_.stop();
}

}  // namespace pb::driver
