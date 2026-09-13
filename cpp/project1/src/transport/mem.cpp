#include "transport/mem.hpp"

namespace pb {
namespace {

class MemView final : public Transport {
public:
    MemView(MemNet* net, std::string self) : net_(net), self_(std::move(self)) {}
    void send(const std::string& to, const msg::Envelope& e) override {
        if (to == self_) return;
        net_->send(to, e);
    }

private:
    MemNet* net_;
    std::string self_;
};

}  // namespace

void MemNet::register_inbox(const std::string& id, std::shared_ptr<Inbox> in) {
    std::lock_guard lk(mu_);
    boxes_[id] = std::move(in);
}

std::shared_ptr<Inbox> MemNet::box(const std::string& to) const {
    std::lock_guard lk(mu_);
    if (closed_) return nullptr;
    auto it = boxes_.find(to);
    if (it == boxes_.end()) return nullptr;  // unknown destination: drop
    return it->second;
}

void MemNet::send(const std::string& to, const msg::Envelope& e) {
    Hook hook;
    {
        std::lock_guard lk(mu_);
        hook = hook_;
    }
    auto in = box(to);
    if (!in) return;
    if (hook && !hook(to, e)) return;
    in->deliver(e);
}

void MemNet::set_hook(Hook h) {
    std::lock_guard lk(mu_);
    hook_ = std::move(h);
}

void MemNet::inject(const std::string& to, const msg::Envelope& e) {
    if (auto in = box(to)) in->deliver(e);
}

std::shared_ptr<Transport> MemNet::view(const std::string& self) {
    return std::make_shared<MemView>(this, self);
}

void MemNet::close() {
    std::lock_guard lk(mu_);
    closed_ = true;
    boxes_.clear();
    hook_ = nullptr;
}

}  // namespace pb
