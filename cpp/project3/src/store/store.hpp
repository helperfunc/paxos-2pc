// The embedded key/value DBMS each replica stores its shard in: one SQLite
// database file per node under the data directory, holding the single table
//
//     balances(id INTEGER PRIMARY KEY, balance INTEGER)
//
// Every method runs on its node's loop thread only, so the store needs no
// locking of its own.  An in-memory image of the shard answers reads without
// touching SQLite; administrative reads query SQLite directly. Writes publish
// the cached image only after a checked database transaction commits.
#pragma once

#include <cstdint>
#include <cstddef>
#include <expected>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <vector>

struct sqlite3;
struct sqlite3_stmt;

namespace store {

class Error : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

struct TestAccess;

class Store {
public:
    // open creates (or truncates) the database file for node id in dir.
    static std::expected<std::unique_ptr<Store>, std::string> open(const std::string& dir, const std::string& id,
                                                               bool durable = false, bool resume = false);

    Store(const Store&) = delete;
    Store& operator=(const Store&) = delete;
    ~Store();

    // reset wipes the table and re-seeds every owned item with start units.
    // It is the FLUSH operation required between test sets.
    void reset(int items, std::int64_t start, const std::function<bool(int)>& owned);

    // get returns the balance of an item, or nullopt when this node does not
    // hold it under the current shard mapping.
    std::optional<std::int64_t> get(int id) const;

    // Administrative inspection reads the DBMS, not the protocol's cache.
    // Database errors throw Error; a missing item is represented by nullopt.
    std::optional<std::int64_t> read(int id) const;
    std::map<int, std::int64_t> snapshot() const;

    // apply adds the given deltas and records the items as modified; one
    // SQLite transaction per call, so a committed entry costs one write batch.
    void apply(const std::map<int, std::int64_t>& deltas);

    // put overwrites balances outright (the resharding import path).
    void put(const std::map<int, std::int64_t>& values);

    // del removes items from this node's shard (the resharding export path).
    void del(const std::vector<int>& ids);

    // modified lists the ids written since the last reset, sorted.
    std::vector<int> modified() const;

    std::int64_t total() const;

    const std::string& path() const { return path_; }
    void begin_event();
    void commit_event(const std::string& id, const std::vector<std::byte>& state, bool changed = true);
    void rollback_event();
    std::vector<std::byte> load_state(const std::string& id);
    void restore_modified(const std::vector<int>& ids);

private:
    friend struct TestAccess;
    friend struct DurableTestAccess;
    Store() = default;

    void exec(const char* sql);
    void check(int code, int expected, const char* operation) const;
    void transaction(const std::function<void()>& action);
    void write_row(int id, std::int64_t value);
    void write_rows(const std::map<int, std::int64_t>& rows);

    sqlite3* db_ = nullptr;
    sqlite3_stmt* put_ = nullptr;
    sqlite3_stmt* del_ = nullptr;
    std::string path_;
    std::unordered_map<int, std::int64_t> cache_;
    std::set<int> modified_;
    bool event_active_ = false;
    std::unordered_map<int, std::int64_t> before_cache_;
    std::set<int> before_modified_;
};

} // namespace store
