#include "store/store.hpp"

#include <filesystem>

#include "sqlite3.h"

namespace store {

std::expected<std::unique_ptr<Store>, std::string> Store::open(const std::string& dir, const std::string& id,
                                                           bool durable, bool resume)
{
    std::error_code ec;
    std::filesystem::create_directories(dir, ec);
    if (ec) {
        return std::unexpected("store: creating data directory: " + ec.message());
    }
    const std::string path = (std::filesystem::path(dir) / (id + ".db")).string();
    if (!resume) {
        for (const auto& suffix : {"", "-wal", "-shm"}) {
            std::filesystem::remove(path + suffix, ec);
            if (ec) { return std::unexpected("store: resetting " + path + ": " + ec.message()); }
        }
    } else if (!std::filesystem::is_regular_file(path)) {
        return std::unexpected("store: resume database does not exist: " + path);
    }

    std::unique_ptr<Store> s(new Store());
    s->path_ = path;
    if (sqlite3_open_v2(path.c_str(), &s->db_, SQLITE_OPEN_READWRITE | (resume ? 0 : SQLITE_OPEN_CREATE), nullptr) != SQLITE_OK) {
        const std::string err = s->db_ != nullptr ? sqlite3_errmsg(s->db_) : "out of memory";
        return std::unexpected("store: opening " + path + ": " + err);
    }
    try {
        // Durability is opt-in; defaults retain the assignment F/R model.
        s->exec(durable || resume ? "PRAGMA journal_mode=WAL;" : "PRAGMA journal_mode=MEMORY;");
        s->exec(durable || resume ? "PRAGMA synchronous=FULL;" : "PRAGMA synchronous=OFF;");
        s->exec("PRAGMA locking_mode=EXCLUSIVE;");
        s->exec("PRAGMA temp_store=MEMORY;");
        if (!resume) {
            s->exec("CREATE TABLE balances(id INTEGER PRIMARY KEY, balance INTEGER NOT NULL);");
            if (durable) { s->exec("CREATE TABLE durable_state(slot INTEGER PRIMARY KEY CHECK(slot=1), node TEXT NOT NULL, version INTEGER NOT NULL, state BLOB NOT NULL, checksum TEXT NOT NULL);"); }
        }
        s->check(sqlite3_prepare_v2(s->db_, "INSERT INTO balances(id, balance) VALUES(?1, ?2) "
                                          "ON CONFLICT(id) DO UPDATE SET balance=excluded.balance;",
                                   -1, &s->put_, nullptr), SQLITE_OK, "preparing write");
        s->check(sqlite3_prepare_v2(s->db_, "DELETE FROM balances WHERE id=?1;", -1, &s->del_, nullptr),
                 SQLITE_OK, "preparing delete");
        if (resume) {
            for (const auto& [item, value] : s->snapshot()) { s->cache_[item] = value; }
        }
    } catch (const Error& e) {
        return std::unexpected(e.what());
    }
    return s;
}

Store::~Store()
{
    // Destruction is best-effort cleanup; every operational step is checked.
    if (put_ != nullptr) { sqlite3_finalize(put_); }
    if (del_ != nullptr) { sqlite3_finalize(del_); }
    if (db_ != nullptr) { sqlite3_close(db_); }
}

void Store::check(int code, int expected, const char* operation) const
{
    if (code != expected) {
        throw Error(std::string("store: ") + operation + ": " + sqlite3_errmsg(db_)
                    + " (SQLite " + std::to_string(code) + ")");
    }
}

void Store::exec(const char* sql)
{
    check(sqlite3_exec(db_, sql, nullptr, nullptr, nullptr), SQLITE_OK, sql);
}

void Store::transaction(const std::function<void()>& action)
{
    if (event_active_) { action(); return; }
    exec("BEGIN;");
    try {
        action();
        exec("COMMIT;");
    } catch (const std::exception& error) {
        const std::string cause = error.what();
        // Reset releases a failed statement and clears its previous error.
        // Its return code repeats the already reported sqlite3_step failure.
        sqlite3_reset(put_);
        sqlite3_reset(del_);
        if (!sqlite3_get_autocommit(db_)) {
            const int rollback = sqlite3_exec(db_, "ROLLBACK;", nullptr, nullptr, nullptr);
            if (rollback != SQLITE_OK) {
                throw Error(cause + "; rollback failed: " + sqlite3_errmsg(db_));
            }
        }
        throw;
    }
}

void Store::write_row(int id, std::int64_t value)
{
    check(sqlite3_reset(put_), SQLITE_OK, "resetting write");
    check(sqlite3_bind_int64(put_, 1, id), SQLITE_OK, "binding item");
    check(sqlite3_bind_int64(put_, 2, value), SQLITE_OK, "binding balance");
    check(sqlite3_step(put_), SQLITE_DONE, "writing balance");
    check(sqlite3_reset(put_), SQLITE_OK, "finishing write");
}

void Store::write_rows(const std::map<int, std::int64_t>& rows)
{
    if (rows.empty()) { return; }
    transaction([&] {
        for (const auto& [id, value] : rows) { write_row(id, value); }
    });
}

void Store::reset(int items, std::int64_t start, const std::function<bool(int)>& owned)
{
    std::unordered_map<int, std::int64_t> next;
    for (int i = 1; i <= items; ++i) {
        if (!owned || owned(i)) { next[i] = start; }
    }
    transaction([&] {
        exec("DELETE FROM balances;");
        for (const auto& [id, value] : next) { write_row(id, value); }
    });
    cache_.swap(next);
    modified_.clear();
}

std::optional<std::int64_t> Store::get(int id) const
{
    if (auto it = cache_.find(id); it != cache_.end()) { return it->second; }
    return std::nullopt;
}

std::optional<std::int64_t> Store::read(int id) const
{
    sqlite3_stmt* raw = nullptr;
    const int prepared = sqlite3_prepare_v2(db_, "SELECT balance FROM balances WHERE id=?1;", -1, &raw, nullptr);
    std::unique_ptr<sqlite3_stmt, decltype(&sqlite3_finalize)> query(raw, sqlite3_finalize);
    check(prepared, SQLITE_OK, "preparing read");
    check(sqlite3_bind_int64(raw, 1, id), SQLITE_OK, "binding read item");
    const int step = sqlite3_step(raw);
    if (step == SQLITE_DONE) { return std::nullopt; }
    check(step, SQLITE_ROW, "reading balance");
    return sqlite3_column_int64(raw, 0);
}

std::map<int, std::int64_t> Store::snapshot() const
{
    sqlite3_stmt* raw = nullptr;
    const int prepared = sqlite3_prepare_v2(db_, "SELECT id, balance FROM balances;", -1, &raw, nullptr);
    std::unique_ptr<sqlite3_stmt, decltype(&sqlite3_finalize)> query(raw, sqlite3_finalize);
    check(prepared, SQLITE_OK, "preparing snapshot");
    std::map<int, std::int64_t> rows;
    int step;
    while ((step = sqlite3_step(raw)) == SQLITE_ROW) {
        rows[sqlite3_column_int(raw, 0)] = sqlite3_column_int64(raw, 1);
    }
    check(step, SQLITE_DONE, "reading snapshot");
    return rows;
}

void Store::apply(const std::map<int, std::int64_t>& deltas)
{
    std::map<int, std::int64_t> rows;
    for (const auto& [id, delta] : deltas) { rows[id] = get(id).value_or(0) + delta; }
    write_rows(rows);
    for (const auto& [id, value] : rows) {
        cache_[id] = value;
        modified_.insert(id);
    }
}

void Store::put(const std::map<int, std::int64_t>& values)
{
    write_rows(values);
    for (const auto& [id, value] : values) {
        cache_[id] = value;
        modified_.insert(id);
    }
}

void Store::del(const std::vector<int>& ids)
{
    if (ids.empty()) { return; }
    transaction([&] {
        for (int id : ids) {
            check(sqlite3_reset(del_), SQLITE_OK, "resetting delete");
            check(sqlite3_bind_int64(del_, 1, id), SQLITE_OK, "binding delete item");
            check(sqlite3_step(del_), SQLITE_DONE, "deleting balance");
            check(sqlite3_reset(del_), SQLITE_OK, "finishing delete");
        }
    });
    for (int id : ids) {
        cache_.erase(id);
        modified_.erase(id);
    }
}

std::vector<int> Store::modified() const { return {modified_.begin(), modified_.end()}; }

std::int64_t Store::total() const
{
    std::int64_t sum = 0;
    for (const auto& [id, value] : cache_) {
        (void)id;
        sum += value;
    }
    return sum;
}

namespace {
std::string checksum(const std::vector<std::byte>& bytes)
{
    std::uint64_t value = 14695981039346656037ULL;
    for (const auto byte : bytes) { value = (value ^ std::to_integer<unsigned char>(byte)) * 1099511628211ULL; }
    return std::to_string(value);
}
}

void Store::begin_event()
{
    if (event_active_) { throw Error("nested durable event"); }
    before_cache_ = cache_;
    before_modified_ = modified_;
    exec("BEGIN IMMEDIATE;");
    event_active_ = true;
}

void Store::commit_event(const std::string& id, const std::vector<std::byte>& state, bool changed)
{
    if (!event_active_) { throw Error("no durable event"); }
    if (state.empty() || state.size() > 64 * 1024 * 1024) { throw Error("invalid durable state size"); }
    if (changed) {
        sqlite3_stmt* raw = nullptr;
        const int prepared = sqlite3_prepare_v2(db_, "INSERT INTO durable_state VALUES(1,?1,1,?2,?3) ON CONFLICT(slot) DO UPDATE SET node=excluded.node,version=excluded.version,state=excluded.state,checksum=excluded.checksum;", -1, &raw, nullptr);
        std::unique_ptr<sqlite3_stmt, decltype(&sqlite3_finalize)> query(raw, sqlite3_finalize);
        check(prepared, SQLITE_OK, "preparing durable state");
        const auto sum = checksum(state);
        check(sqlite3_bind_text(raw, 1, id.c_str(), -1, SQLITE_TRANSIENT), SQLITE_OK, "binding durable identity");
        check(sqlite3_bind_blob64(raw, 2, state.data(), state.size(), SQLITE_TRANSIENT), SQLITE_OK, "binding durable state");
        check(sqlite3_bind_text(raw, 3, sum.c_str(), -1, SQLITE_TRANSIENT), SQLITE_OK, "binding durable checksum");
        check(sqlite3_step(raw), SQLITE_DONE, "writing durable state");
    }
    exec("COMMIT;");
    event_active_ = false;
    before_cache_.clear();
    before_modified_.clear();
}

void Store::rollback_event()
{
    if (!event_active_) { return; }
    sqlite3_reset(put_);
    sqlite3_reset(del_);
    const int result = sqlite3_get_autocommit(db_) ? SQLITE_OK : sqlite3_exec(db_, "ROLLBACK;", nullptr, nullptr, nullptr);
    cache_.swap(before_cache_);
    modified_.swap(before_modified_);
    event_active_ = false;
    check(result, SQLITE_OK, "rolling back durable event");
}

std::vector<std::byte> Store::load_state(const std::string& id)
{
    sqlite3_stmt* raw = nullptr;
    const int prepared = sqlite3_prepare_v2(db_, "SELECT node,version,state,checksum FROM durable_state WHERE slot=1;", -1, &raw, nullptr);
    std::unique_ptr<sqlite3_stmt, decltype(&sqlite3_finalize)> query(raw, sqlite3_finalize);
    check(prepared, SQLITE_OK, "preparing resume state");
    check(sqlite3_step(raw), SQLITE_ROW, "reading resume state");
    if (sqlite3_column_type(raw, 0) != SQLITE_TEXT || sqlite3_column_type(raw, 2) != SQLITE_BLOB
        || sqlite3_column_type(raw, 3) != SQLITE_TEXT || sqlite3_column_int(raw, 1) != 1
        || id != reinterpret_cast<const char*>(sqlite3_column_text(raw, 0))) {
        throw Error("durable state identity/version is invalid");
    }
    const int length = sqlite3_column_bytes(raw, 2);
    if (length <= 0 || length > 64 * 1024 * 1024) { throw Error("invalid durable state size"); }
    const auto* bytes = static_cast<const std::byte*>(sqlite3_column_blob(raw, 2));
    std::vector<std::byte> state(bytes, bytes + length);
    if (checksum(state) != reinterpret_cast<const char*>(sqlite3_column_text(raw, 3))) {
        throw Error("durable state checksum mismatch");
    }
    return state;
}

void Store::restore_modified(const std::vector<int>& ids)
{
    modified_ = {ids.begin(), ids.end()};
}

} // namespace store
