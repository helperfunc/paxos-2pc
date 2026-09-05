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

void MemNet::send(const std::string& to, const msg::Envelope& e) {
    std::shared_ptr<Inbox> in;
    {
        std::lock_guard lk(mu_);
        if (closed_) return;
        auto it = boxes_.find(to);
        if (it == boxes_.end()) return;  // unknown destination: drop
        in = it->second;
    }
    in->deliver(e);
}

std::shared_ptr<Transport> MemNet::view(const std::string& self) {
    return std::make_shared<MemView>(this, self);
}

void MemNet::close() {
    std::lock_guard lk(mu_);
    closed_ = true;
    boxes_.clear();
}

}  // namespace pb
