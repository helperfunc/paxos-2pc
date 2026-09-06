#include "node/node.hpp"

#include <utility>

namespace pb::node {

void CtrlRequest::encode(Writer& w) const {
    w.u8(static_cast<std::uint8_t>(op));
    w.boolean(live);
    w.i32(set);
    w.i32(seq);
}

CtrlRequest CtrlRequest::decode(Reader& r) {
    CtrlRequest q;
    const std::uint8_t op = r.u8();
    if (op > static_cast<std::uint8_t>(CtrlOp::Shutdown)) {
        r.fail();
        return q;
    }
    q.op = static_cast<CtrlOp>(op);
    q.live = r.boolean();
    q.set = r.i32();
    q.seq = r.i32();
    return q;
}

void CtrlReply::encode(Writer& w) const {
    w.boolean(ok);
    status.encode(w);
    w.count(db.size());
    for (const auto& [k, v] : db) {
        w.str(k);
        w.i32(v);
    }
    w.count(lines.size());
    for (const auto& l : lines) l.encode(w);
    w.str(seq_status);
    w.count(views.size());
    for (const auto& v : views) v.encode(w);
    w.count(checkpoints.size());
    for (const auto& c : checkpoints) c.encode(w);
}

CtrlReply CtrlReply::decode(Reader& r) {
    CtrlReply rep;
    rep.ok = r.boolean();
    rep.status = msg::NodeStatus::decode(r);
    std::size_t n = r.count();
    for (std::size_t i = 0; i < n && r.ok(); ++i) {
        std::string k = r.str();
        const int v = r.i32();
        if (r.ok()) rep.db[k] = v;
    }
    n = r.count();
    for (std::size_t i = 0; i < n && r.ok(); ++i) rep.lines.push_back(msg::LogLine::decode(r));
    rep.seq_status = r.str();
    n = r.count();
    for (std::size_t i = 0; i < n && r.ok(); ++i) rep.views.push_back(msg::ViewRecord::decode(r));
    n = r.count();
    for (std::size_t i = 0; i < n && r.ok(); ++i) {
        rep.checkpoints.push_back(msg::CheckpointRecord::decode(r));
    }
    return rep;
}

Node::Node(Config cfg) : id_(cfg.id), tick_(cfg.tick), replica_(std::move(cfg)) {
    if (tick_.count() == 0) tick_ = Millis(20);
}

Node::~Node() { stop(); }

void Node::set_transport(std::shared_ptr<Transport> t) {
    transport_ = std::move(t);
    Transport* raw = transport_.get();
    replica_.set_sender([raw](const std::string& to, const msg::Envelope& e) {
        if (raw != nullptr) raw->send(to, e);
    });
}

void Node::schedule_tick() {
    loop_.after(tick_, [this] {
        replica_.tick(Clock::now());
        if (!loop_.stopped()) schedule_tick();
    });
}

void Node::start() {
    if (running_) return;
    running_ = true;
    schedule_tick();
    loop_.start();
}

void Node::stop() {
    if (!running_) return;
    running_ = false;
    loop_.stop();
    loop_.join();
}

void Node::deliver(const msg::Envelope& e) {
    loop_.post([this, e] { replica_.deliver(e, Clock::now()); });
}

std::shared_ptr<Inbox> Node::inbox() {
    return std::make_shared<InboxFn>([this](const msg::Envelope& e) { deliver(e); });
}

void Node::set_live(bool live) {
    loop_.call([this, live] { replica_.set_live(live, Clock::now()); });
}

void Node::begin_set(int set) {
    loop_.call([this, set] { replica_.begin_set(set); });
}

msg::NodeStatus Node::status() {
    return loop_.call([this] { return replica_.status(); });
}

std::map<std::string, int> Node::db() {
    return loop_.call([this] { return replica_.db(); });
}

std::vector<msg::LogLine> Node::log_lines() {
    return loop_.call([this] { return replica_.log_lines(); });
}

std::string Node::seq_status(int seq) {
    return loop_.call([this, seq] { return replica_.seq_status(seq); });
}

std::vector<msg::ViewRecord> Node::views() {
    return loop_.call([this] { return replica_.views(); });
}

std::vector<msg::CheckpointRecord> Node::checkpoints() {
    return loop_.call([this] { return replica_.checkpoints(); });
}

CtrlReply Node::handle_ctrl(const CtrlRequest& req) {
    CtrlReply rep;
    switch (req.op) {
        case CtrlOp::SetLive: set_live(req.live); break;
        case CtrlOp::BeginSet: begin_set(req.set); break;
        case CtrlOp::Status: rep.status = status(); break;
        case CtrlOp::DB: rep.db = db(); break;
        case CtrlOp::Log: rep.lines = log_lines(); break;
        case CtrlOp::SeqStatus: rep.seq_status = seq_status(req.seq); break;
        case CtrlOp::Views: rep.views = views(); break;
        case CtrlOp::Checkpoints: rep.checkpoints = checkpoints(); break;
        case CtrlOp::Shutdown: break;  // handled by the caller, which owns the process
    }
    return rep;
}

}  // namespace pb::node
