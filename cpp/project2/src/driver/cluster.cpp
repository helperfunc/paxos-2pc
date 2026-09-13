#include "driver/cluster.hpp"

#include <chrono>
#include <format>
#include <thread>

namespace driver {

std::map<std::string, std::string> default_addrs() {
  std::map<std::string, std::string> m;
  int port = 9401;
  for (const auto& id : msg::node_ids()) m[id] = std::format("127.0.0.1:{}", port++);
  return m;
}

std::vector<std::string> every_addr() {
  std::vector<std::string> out{kClientAddr};
  for (const auto& [id, a] : default_addrs()) out.push_back(a);
  return out;
}

// ---------------------------------------------------------------------------
// In-process cluster
// ---------------------------------------------------------------------------

MemCluster::MemCluster(bool verbose) {
  for (const auto& id : msg::node_ids()) {
    auto tr = net_.endpoint(id);
    auto n = std::make_unique<node::Node>(id, tr, verbose);
    n->start();
    nodes_.emplace(id, std::move(n));
  }
  client_ = net_.endpoint(msg::kClientEndpoint);
}

MemCluster::~MemCluster() { close(); }

ControlResult MemCluster::control(const std::string& id, const msg::ControlReq& req) {
  const auto it = nodes_.find(id);
  if (it == nodes_.end()) return std::unexpected(std::format("unknown node {}", id));
  return it->second->control(req);
}

node::Node* MemCluster::node_for(const std::string& id) {
  const auto it = nodes_.find(id);
  return it == nodes_.end() ? nullptr : it->second.get();
}

void MemCluster::close() {
  if (closed_) return;
  closed_ = true;
  net_.close();
  for (auto& [id, n] : nodes_) n->shutdown();
  nodes_.clear();
  client_.reset();
}

// ---------------------------------------------------------------------------
// Process cluster
// ---------------------------------------------------------------------------

std::expected<std::unique_ptr<ProcCluster>, std::string> ProcCluster::start(const std::string& exe, bool verbose) {
  const auto addrs = default_addrs();
  std::map<std::string, std::string> peers = addrs;

  auto client_tr = transport::TcpTransport::create(msg::kClientEndpoint, kClientAddr, peers, nullptr);
  if (!client_tr)
    return std::unexpected(std::format(
        "client endpoint on {}: {} (another run may still be going, or an earlier one left its replicas "
        "behind: stop every 'pbftbank_cpp node' process and try again)",
        kClientAddr, client_tr.error()));

  auto c = std::unique_ptr<ProcCluster>(new ProcCluster());
  c->client_ = *client_tr;

  std::string peer_list;
  for (const auto& id : msg::node_ids()) {
    if (!peer_list.empty()) peer_list += ",";
    peer_list += id + "=" + addrs.at(id);
  }
  for (const auto& id : msg::node_ids()) {
    std::vector<std::string> args{"node",    "--id",     id,       "--listen", addrs.at(id),
                                  "--peers", peer_list,  "--client", kClientAddr, "--exit-with-parent"};
    if (verbose) args.emplace_back("--verbose");
    auto ok = c->procs_.spawn(exe, args);
    if (!ok) return std::unexpected(std::format("starting {}: {}", id, ok.error()));
  }

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(20);
  for (const auto& id : msg::node_ids()) {
    auto client = std::make_unique<transport::ControlClient>(addrs.at(id));
    for (;;) {
      // The port answers a little before the replica behind it exists; a blank
      // node field means it is not there yet.
      auto resp = client->call(msg::ControlReq{msg::kOpPrintDB, {}, 0}, 500);
      if (resp && resp->node == id) break;
      if (std::chrono::steady_clock::now() > deadline)
        return std::unexpected(std::format("replica {} did not come up on {} (its own error, if any, was printed "
                                           "above)",
                                           id, addrs.at(id)));
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    c->ctrl_.emplace(id, std::move(client));
  }
  return c;
}

ProcCluster::~ProcCluster() { close(); }

ControlResult ProcCluster::control(const std::string& id, const msg::ControlReq& req) {
  const auto it = ctrl_.find(id);
  if (it == ctrl_.end()) return std::unexpected(std::format("no control channel to {}", id));
  auto resp = it->second->call(req);
  if (!resp) return std::unexpected(std::format("{} on {}", resp.error(), id));
  return resp;
}

void ProcCluster::close() {
  if (closed_) return;
  closed_ = true;
  for (auto& [id, c] : ctrl_) c->close();
  ctrl_.clear();
  procs_.terminate();
  if (client_) {
    client_->close();
    client_.reset();
  }
}

}  // namespace driver
