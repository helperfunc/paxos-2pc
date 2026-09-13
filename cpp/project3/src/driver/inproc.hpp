// A whole deployment running inside one process on the in-memory transport.
//
// Real runs use one operating-system process per replica; this variant exists
// so the test suite can drive the very same driver, client and node code
// deterministically and without binding TCP ports.
#pragma once

#include <expected>
#include <memory>
#include <optional>
#include <ostream>
#include <string>
#include <vector>

#include "client/client.hpp"
#include "driver/driver.hpp"
#include "node/node.hpp"
#include "transport/transport.hpp"

namespace driver {

struct InProcOptions {
    int clusters = 3;
    int per_cluster = 3;
    int items = 9000;
    std::string dir = "data";
    std::ostream* out = nullptr;
    int window = 16;
    bool serial = false;
    bool verbose = false;
    node::Timers timers;
    int retries = 4;
    client::Duration timeout = std::chrono::seconds(1);
    int retry_locked = 0;
    // consistency is the default level for commands that name none.  Empty
    // means msg::kUnspecified: the behaviour the specification asks for.
    std::string consistency;

    // summary is --summary: the short report in auto mode.
    bool summary = false;

    // admin_wait bounds an administrative round trip.  It is worth raising
    // well above the client's default in tests: a flush recreates every
    // replica's database file and fsyncs it, so the first flush of a
    // deployment is nine parallel fsyncs, which on a busy machine takes far
    // longer than any protocol step and has nothing to do with what the test
    // is measuring.  Zero keeps the client's own default.
    client::Duration admin_wait{};
};

class InProc {
public:
    static std::expected<std::unique_ptr<InProc>, std::string> create(const InProcOptions& o);
    ~InProc();

    void close();

    // balance reads one item out of a replica's database over the admin
    // channel, bypassing the protocol.
    std::optional<std::int64_t> balance(const std::string& node_id, int item);
    // locks lists the items a replica currently holds a lock on.
    std::vector<int> locks(const std::string& node_id);

    transport::MemNet net;
    std::vector<std::unique_ptr<node::Node>> nodes;
    std::unique_ptr<client::Client> client;
    std::unique_ptr<Driver> driver;

private:
    std::vector<std::unique_ptr<transport::Transport>> transports_;
    bool closed_ = false;
};

} // namespace driver
