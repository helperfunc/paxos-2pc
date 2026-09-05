#include "store/store.hpp"

#include <filesystem>

#include "sqlite3.h"

namespace store {

std::expected<std::unique_ptr<Store>, std::string> Store::open(const std::string& dir, const std::string& id)
{
    std::error_code ec;
    std::filesystem::create_directories(dir, ec);
    const std::string path = (std::filesystem::path(dir) / (id + ".db")).string();
    std::filesystem::remove(path, ec);

    std::unique_ptr<Store> s(new Store());
    s->path_ = path;
    if (sqlite3_open(path.c_str(), &s->db_) != SQLITE_OK) {
        const std::string err = s->db_ != nullptr ? sqlite3_errmsg(s->db_) : "out of memory";
        return std::unexpected("store: opening " + path + ": " + err);
    }
    // Durability is traded for throughput exactly as the Go implementation
    // does with bbolt's NoSync: the assignment's failure model is fail-stop
    // with in-memory recovery and the system is flushed between test sets, so
    // nothing depends on surviving an operating-system crash.
    s->exec("PRAGMA synchronous=OFF;");
    s->exec("PRAGMA journal_mode=MEMORY;");
    s->exec("PRAGMA locking_mode=EXCLUSIVE;");
    s->exec("PRAGMA temp_store=MEMORY;");
    s->exec("CREATE TABLE IF NOT EXISTS balances(id INTEGER PRIMARY KEY, balance INTEGER NOT NULL);");
    if (sqlite3_prepare_v2(s->db_, "INSERT INTO balances(id, balance) VALUES(?1, ?2) "
                                   "ON CONFLICT(id) DO UPDATE SET balance=excluded.balance;",
                           -1, &s->put_, nullptr)
        != SQLITE_OK) {
        return std::unexpected(std::string("store: preparing the write statement: ") + sqlite3_errmsg(s->db_));
    }
    if (sqlite3_prepare_v2(s->db_, "DELETE FROM balances WHERE id=?1;", -1, &s->del_, nullptr) != SQLITE_OK) {
        return std::unexpected(std::string("store: preparing the delete statement: ") + sqlite3_errmsg(s->db_));
    }
    return s;
}

Store::~Store()
{
    if (put_ != nullptr) {
        sqlite3_finalize(put_);
    }
    if (del_ != nullptr) {
        sqlite3_finalize(del_);
    }
    if (db_ != nullptr) {
        sqlite3_close(db_);
    }
}

void Store::exec(const char* sql)
{
    if (db_ == nullptr) {
        return;
    }
    char* err = nullptr;
    sqlite3_exec(db_, sql, nullptr, nullptr, &err);
    if (err != nullptr) {
        sqlite3_free(err);
    }
}

void Store::write_rows(const std::map<int, std::int64_t>& rows)
{
    if (db_ == nullptr || rows.empty()) {
        return;
    }
    exec("BEGIN;");
    for (const auto& [id, value] : rows) {
        sqlite3_reset(put_);
        sqlite3_bind_int64(put_, 1, id);
        sqlite3_bind_int64(put_, 2, value);
        sqlite3_step(put_);
    }
    sqlite3_reset(put_);
    exec("COMMIT;");
}

void Store::reset(int items, std::int64_t start, const std::function<bool(int)>& owned)
{
    cache_.clear();
    modified_.clear();
    if (db_ == nullptr) {
        return;
    }
    exec("BEGIN;");
    exec("DELETE FROM balances;");
    for (int i = 1; i <= items; ++i) {
        if (owned && !owned(i)) {
            continue;
        }
        cache_[i] = start;
        sqlite3_reset(put_);
        sqlite3_bind_int64(put_, 1, i);
        sqlite3_bind_int64(put_, 2, start);
        sqlite3_step(put_);
    }
    sqlite3_reset(put_);
    exec("COMMIT;");
}

std::optional<std::int64_t> Store::get(int id) const
{
    if (auto it = cache_.find(id); it != cache_.end()) {
        return it->second;
    }
    return std::nullopt;
}

void Store::apply(const std::map<int, std::int64_t>& deltas)
{
    std::map<int, std::int64_t> rows;
    for (const auto& [id, delta] : deltas) {
        const std::int64_t value = cache_[id] + delta;
        cache_[id] = value;
        modified_.insert(id);
        rows[id] = value;
    }
    write_rows(rows);
}

void Store::put(const std::map<int, std::int64_t>& values)
{
    for (const auto& [id, value] : values) {
        cache_[id] = value;
        modified_.insert(id);
    }
    write_rows(values);
}

void Store::del(const std::vector<int>& ids)
{
    for (int id : ids) {
        cache_.erase(id);
        modified_.erase(id);
    }
    if (db_ == nullptr || ids.empty()) {
        return;
    }
    exec("BEGIN;");
    for (int id : ids) {
        sqlite3_reset(del_);
        sqlite3_bind_int64(del_, 1, id);
        sqlite3_step(del_);
    }
    sqlite3_reset(del_);
    exec("COMMIT;");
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

} // namespace store
