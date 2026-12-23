/*
** CNRS LPP PROJECT, 2025
** Cache
** File description:
** time related functions
*/

#pragma once

#include "sciqlop_cache/utils/concepts.hpp"
#include "sciqlop_cache/utils/time.hpp"
#include "sciqlop_cache/Profiling.hpp"
#include <algorithm>
#include <thread>
#include <random>
#include <cpp_utils/lifetime/scope_leaving_guards.hpp>
#include <cpp_utils/types/detectors.hpp>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <memory>
#include <optional>
#include <sqlite3.h>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

struct SQLiteDeleter
{
    void operator()(sqlite3* db) const
    {
        if (db)
            sqlite3_close(db);
    }
};

void sql_bind(const auto& stmt, int col, TimePoint auto&& value)
{
    sqlite3_bind_double(stmt, col, time_point_to_epoch(value));
}

void sql_bind(const auto& stmt, int col, Bytes auto&& value)
{
    sqlite3_bind_blob(stmt, col, std::data(value), static_cast<int>(std::size(value)),
                      SQLITE_STATIC);
}

// Keys may contain NUL bytes (the Python layer encodes non-str keys behind a
// leading NUL), so text is always bound and read with an explicit length.
void sql_bind(const auto& stmt, int col, const std::string& value)
{
    sqlite3_bind_text(stmt, col, value.data(), static_cast<int>(value.size()), SQLITE_STATIC);
}

template <std::size_t N>
void sql_bind(const auto& stmt, int col, const char (&value)[N])
{
    sqlite3_bind_text(stmt, col, value, static_cast<int>(N - 1), SQLITE_STATIC);
}

inline std::string sql_column_string(sqlite3_stmt* stmt, int col)
{
    const auto* v = reinterpret_cast<const char*>(sqlite3_column_text(stmt, col));
    return v ? std::string(v, static_cast<std::size_t>(sqlite3_column_bytes(stmt, col)))
             : std::string {};
}

void sql_bind(const auto& stmt, int col, const std::size_t value)
{
    sqlite3_bind_int64(stmt, col, value);
}

void sql_bind(const auto& stmt, int col, const std::optional<double>& value)
{
    if (value)
        sqlite3_bind_double(stmt, col, *value);
    else
        sqlite3_bind_null(stmt, col);
}

void sql_bind(const auto& stmt, int col, const std::optional<std::string>& value)
{
    if (value)
        sqlite3_bind_text(stmt, col, value->data(), static_cast<int>(value->size()), SQLITE_STATIC);
    else
        sqlite3_bind_null(stmt, col);
}

void sql_bind_all(const auto& stm, auto&&... values)
{
    int i = 1;
    ((sql_bind(stm, i++, std::forward<decltype(values)>(values))), ...);
}

struct busy_error : std::runtime_error
{
    using std::runtime_error::runtime_error;
};

// The file is damaged, or is no SQLite database: trying again won't help.
struct corrupted_error : std::runtime_error
{
    using std::runtime_error::runtime_error;
};

// Client data of a connection: a bool, set by a failure that may come from a
// damaged database (see _Store::_repair_open_database).
inline constexpr const char* suspect_flag_name = "sciqlop_suspect";

[[noreturn]] inline void throw_sqlite_error(sqlite3* db, int rc, const std::string& msg)
{
    const int primary = rc & 0xff;
    // SQLITE_ERROR: a missing table, if the process repairing it died half-way.
    if (primary == SQLITE_CORRUPT || primary == SQLITE_NOTADB || primary == SQLITE_ERROR)
        if (auto* suspect = static_cast<bool*>(sqlite3_get_clientdata(db, suspect_flag_name)))
            *suspect = true;
    if (primary == SQLITE_CORRUPT || primary == SQLITE_NOTADB)
        throw corrupted_error(msg);
    if (primary == SQLITE_BUSY || primary == SQLITE_LOCKED)
        throw busy_error(msg);
    throw std::runtime_error(msg);
}

// Seconds since the epoch (ms resolution), from the clock SQLite's own date
// functions use: on Windows SQLite reads the coarse (~15 ms)
// GetSystemTimeAsFileTime while std::chrono uses the precise one, so mixing the
// two would let an expire=0 entry live for a few ms.
inline double sqlite_unix_now()
{
    constexpr sqlite3_int64 unix_epoch_julian_ms = 210866760000000;
    static sqlite3_vfs* const vfs = sqlite3_vfs_find(nullptr);
    sqlite3_int64 julian_ms = 0;
    if (vfs && vfs->iVersion >= 2 && vfs->xCurrentTimeInt64
        && vfs->xCurrentTimeInt64(vfs, &julian_ms) == SQLITE_OK)
        return static_cast<double>(julian_ms - unix_epoch_julian_ms) / 1000.0;
    return std::chrono::duration<double>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}

// SQL function unix_now(). Why not unixepoch('now', 'subsec'): it parses its
// arguments on every execution, +0.12 us per get(). But unixepoch() runs once per
// statement and this once per row, so statements that scan use unixepoch().
// Never use it in the schema: other tools open these files.
inline void register_unix_now(sqlite3* db)
{
    const int rc = sqlite3_create_function_v2(
        db, "unix_now", 0, SQLITE_UTF8, nullptr,
        [](sqlite3_context* ctx, int, sqlite3_value**)
        { sqlite3_result_double(ctx, sqlite_unix_now()); },
        nullptr, nullptr, nullptr);
    if (rc != SQLITE_OK)
        throw_sqlite_error(db, rc, "Failed to register unix_now()");
}

template <typename rtype>
auto sql_get(const auto& stmt, int col)
{
    PROFILE_HERE_N(std::source_location::current().function_name());
    static_assert(cpp_utils::types::detectors::is_any_of_v<rtype, std::vector<char>, std::string,
                                                           std::filesystem::path, bool, std::size_t,
                                                           std::vector<std::string>,
                                                           std::optional<double>,
                                                           std::optional<std::string>>
                      || TimePoint<rtype>,
                  "Unsupported return type for sql_get");

    if constexpr (std::is_same_v<rtype, std::vector<char>>)
    {
        const void* blob = sqlite3_column_blob(stmt, col);
        int size = sqlite3_column_bytes(stmt, col);
        if (blob && size > 0)
        {
            const char* start = static_cast<const char*>(blob);
            return std::vector<char>(start, start + size);
        }
        else
        {
            return std::vector<char> {};
        }
    }
    else if constexpr (std::is_same_v<rtype, std::string>)
    {
        return sql_column_string(stmt, col);
    }
    else if constexpr (std::is_same_v<rtype, std::filesystem::path>)
    {
        const char* v = reinterpret_cast<const char*>(sqlite3_column_text(stmt, col));
        if (v)
            return std::filesystem::path(v);
        else
            return std::filesystem::path {};
    }
    else if constexpr (TimePoint<rtype>)
    {
        double v = sqlite3_column_double(stmt, col);
        return epoch_to_time_point(v);
    }
    else if constexpr (std::is_same_v<rtype, std::optional<double>>)
    {
        if (sqlite3_column_type(stmt, col) == SQLITE_NULL)
            return std::optional<double> {};
        return std::optional<double> { sqlite3_column_double(stmt, col) };
    }
    else if constexpr (std::is_same_v<rtype, std::optional<std::string>>)
    {
        if (sqlite3_column_type(stmt, col) == SQLITE_NULL)
            return std::optional<std::string> {};
        return std::optional<std::string> { sql_column_string(stmt, col) };
    }
    else if constexpr (std::is_same_v<rtype, bool>)
    {
        return true;
    }
    else if constexpr (std::is_same_v<rtype, std::size_t>)
    {
        return static_cast<std::size_t>(sqlite3_column_int64(stmt, col));
    }
    else if constexpr (std::is_same_v<rtype, std::vector<std::string>>)
    {
        std::vector<std::string> result;
        do
        {
            if (const auto* v = reinterpret_cast<const char*>(sqlite3_column_text(stmt, col)))
                result.emplace_back(v, static_cast<std::size_t>(sqlite3_column_bytes(stmt, col)));
        } while (sqlite3_step(stmt) == SQLITE_ROW);
        return result;
    }
    else
        return nullptr;
}

template <typename... rtypes, std::size_t... Is>
std::tuple<rtypes...> _sql_get_all(const auto& stmt, std::index_sequence<Is...>)
{
    return std::tuple { sql_get<rtypes>(stmt, Is)... };
}

template <typename... rtypes>
auto sql_get_all(const auto& stm)
{
    return _sql_get_all<rtypes...>(stm, std::index_sequence_for<rtypes...> {});
}

class BindedCompiledStatement
{
    sqlite3_stmt* stmt;

public:
    BindedCompiledStatement() : stmt(nullptr) { }

    BindedCompiledStatement(sqlite3_stmt* s) : stmt(s) { }

    ~BindedCompiledStatement()
    {
        PROFILE_HERE;
        if (stmt)
            sqlite3_reset(stmt);
    }

    [[nodiscard]] inline bool valid() const { return stmt != nullptr; }

    [[nodiscard]] inline sqlite3_stmt* get() const { return stmt; }
};

class CompiledStatement
{
    sqlite3_stmt* stmt;
    std::string source_sql;

public:
    CompiledStatement(const std::string& sql) : stmt(nullptr), source_sql(std::move(sql)) { }

    CompiledStatement(sqlite3* db, const std::string& sql) : stmt(nullptr), source_sql(sql)
    {
        compile(db);
    }

    ~CompiledStatement() { finalize(); }

    inline bool compile(sqlite3* db)
    {
        PROFILE_HERE;
        finalize();
        if (const int rc = sqlite3_prepare_v2(db, source_sql.c_str(), -1, &stmt, nullptr);
            rc != SQLITE_OK)
        {
            auto msg = std::string("Failed to prepare SQL statement: ")
                + sqlite3_errmsg(db);
            stmt = nullptr;
            throw_sqlite_error(db, rc, msg);
        }
        return true;
    }

    inline bool finalize()
    {
        bool result = true;
        if (stmt)
        {
            if (sqlite3_finalize(stmt) != SQLITE_OK)
            {
                std::cerr << "Error finalizing statement: "
                          << sqlite3_errmsg(sqlite3_db_handle(stmt)) << std::endl;
                result = false;
                sqlite3_reset(stmt);
            }
            else
            {
                result = true;
            }
            stmt = nullptr;
        }
        return result;
    }

    [[nodiscard]] inline bool valid() const { return stmt != nullptr; }

    [[nodiscard]] inline sqlite3_stmt* get() const { return stmt; }

    [[nodiscard]] inline BindedCompiledStatement bind_all(const auto&... values) const
    {
        PROFILE_HERE_N(std::source_location::current().function_name());
        if (valid())
        {
            sql_bind_all(stmt, values...);
            return BindedCompiledStatement(stmt);
        }
        return BindedCompiledStatement();
    }
};

class Transaction
{
    sqlite3* db;
    bool committed;
    static inline constexpr auto _begin_sql = "BEGIN TRANSACTION;";
    static inline constexpr auto _begin_exclusive_sql = "BEGIN EXCLUSIVE TRANSACTION;";

public:
    Transaction(sqlite3* database, bool exclusive = false)
            : db(database), committed(false)
    {
        if (db)
        {
            PROFILE_HERE;
            char* errMsg = nullptr;
            auto begin = exclusive ? _begin_exclusive_sql : _begin_sql;

                int rc = sqlite3_exec(db, begin, nullptr, nullptr, &errMsg);
                if (rc != SQLITE_OK)
                {
                    auto msg = std::string("Failed to begin transaction: ")
                        + (errMsg ? errMsg : "unknown error");
                    if (errMsg)
                        sqlite3_free(errMsg);
                    throw_sqlite_error(std::exchange(db, nullptr), rc, msg);
                }
        }
    }

    Transaction(const Transaction&) = delete;
    Transaction& operator=(const Transaction&) = delete;

    Transaction(Transaction&& other) noexcept : db(other.db), committed(other.committed)
    {
        other.db = nullptr;
        other.committed = true;
    }

    Transaction& operator=(Transaction&& other) = delete;

    // Roll back on destruction unless commit() was explicitly called. Auto-
    // commit on scope exit is dangerous: an exception mid-transaction would
    // commit a partial state. RAII transactions follow the rollback-by-default
    // convention.
    ~Transaction() { try_rollback(); }

    [[nodiscard]] inline bool rollback() noexcept { return try_rollback(); }

    // The connection is gone (closed, or replaced in a forked child), and the
    // transaction with it: never touch it again.
    inline void abandon() noexcept { db = nullptr; }

    inline bool try_rollback() noexcept
    {
        if (db && !committed)
        {
            char* errMsg = nullptr;
            if (sqlite3_exec(db, "ROLLBACK;", nullptr, nullptr, &errMsg) != SQLITE_OK)
            {
                std::cerr << "Error rolling back transaction: "
                          << (errMsg ? errMsg : "unknown error") << std::endl;
                if (errMsg)
                    sqlite3_free(errMsg);
                return false;
            }
            committed = true;
            return true;
        }
        return false;
    }

    inline bool try_commit() noexcept
    {
        PROFILE_HERE;
        if (db && !committed)
        {
            char* errMsg = nullptr;
            if (sqlite3_exec(db, "COMMIT;", nullptr, nullptr, &errMsg) != SQLITE_OK)
            {
                std::cerr << "Error committing transaction: " << (errMsg ? errMsg : "unknown error")
                          << std::endl;
                if (errMsg)
                    sqlite3_free(errMsg);
                return false;
            }
            committed = true;
            return true;
        }
        return false;
    }

    inline bool commit()
    {
        PROFILE_HERE;
        if (db && !committed)
        {
            char* errMsg = nullptr;
            int rc = sqlite3_exec(db, "COMMIT;", nullptr, nullptr, &errMsg);
            if (rc != SQLITE_OK)
            {
                auto msg = std::string("Failed to commit transaction: ")
                    + (errMsg ? errMsg : "unknown error");
                if (errMsg)
                    sqlite3_free(errMsg);
                throw_sqlite_error(db, rc, msg);
            }
            committed = true;
            return true;
        }
        return false;
    }
};

// Replaces sqlite3_busy_timeout(), whose waits grow to 0.1 s: a process that
// writes in a loop frees the lock for microseconds, and the others missed it for
// as long as the loop ran. Short random waits find such a gap within a few ms;
// a try costs a few system calls.
class BusyWait
{
    using clock = std::chrono::steady_clock;
    std::chrono::milliseconds _timeout { 0 };
    clock::time_point _begin;

    static int _wait(void* self, int tries)
    {
        auto& busy = *static_cast<BusyWait*>(self);
        if (tries == 0)
            busy._begin = clock::now();
        if (clock::now() - busy._begin >= busy._timeout)
            return 0;
        thread_local std::minstd_rand random { std::random_device {}() };
        const int longest = std::min(100 << std::min(tries, 5), 2000);
        std::this_thread::sleep_for(std::chrono::microseconds(
            std::uniform_int_distribution<int>(longest / 4, longest)(random)));
        return 1;
    }

public:
    int install(sqlite3* db, int timeout_ms)
    {
        _timeout = std::chrono::milliseconds(timeout_ms);
        return sqlite3_busy_handler(db, &_wait, this);
    }

    // Runs `f` with a shorter timeout.
    void at_most(std::chrono::milliseconds timeout, auto&& f)
    {
        static_assert(noexcept(f()), "the usual timeout would not come back");
        const auto usual = std::exchange(_timeout, std::min(_timeout, timeout));
        f();
        _timeout = usual;
    }
};

class Database
{
private:
    BusyWait _busy_wait; // the connection points to it
    bool _suspect = false; // same
    std::unique_ptr<sqlite3, SQLiteDeleter> db;

    void _ensure_parent_directory(const std::filesystem::path& db_path)
    {
        auto parent_path = db_path.parent_path();
        if (!std::filesystem::exists(parent_path))
        {
            std::filesystem::create_directories(parent_path);
        }
    }

    CompiledStatement BEGIN_STMT { "BEGIN TRANSACTION;" };
    CompiledStatement COMMIT_STMT { "COMMIT;" };

public:
    Database() : db(nullptr, SQLiteDeleter()) { ; }

    ~Database() { close(); }

    inline bool open(const std::filesystem::path& db_path, const auto init_sql,
                     int busy_timeout_ms = 600'000)
    {
        open(db_path, busy_timeout_ms);
        for (const auto& sql : init_sql)
            (void)exec(sql);
        BEGIN_STMT.compile(db.get());
        COMMIT_STMT.compile(db.get());
        return true;
    }

    inline bool open(const std::filesystem::path& db_path, int busy_timeout_ms = 600'000)
    {
        PROFILE_HERE;
        sqlite3* tmp_db = nullptr;
        auto db_path_str = db_path.string();
        _ensure_parent_directory(db_path);
        int check = sqlite3_open_v2(
            db_path_str.c_str(), &tmp_db,
            SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_NOMUTEX, nullptr);

        if (tmp_db && check == SQLITE_OK)
        {
            if (_busy_wait.install(tmp_db, busy_timeout_ms) != SQLITE_OK)
            {
                auto msg = std::string("Failed to set busy timeout: ")
                    + sqlite3_errmsg(tmp_db);
                sqlite3_close(tmp_db);
                throw std::runtime_error(msg);
            }
            db.reset(tmp_db);
            _suspect = false;
            if (sqlite3_set_clientdata(tmp_db, suspect_flag_name, &_suspect, nullptr) != SQLITE_OK)
                throw std::bad_alloc();
            register_unix_now(tmp_db);
        }
        else
        {
            auto msg = std::string("Failed to open database: ")
                + (tmp_db ? sqlite3_errmsg(tmp_db) : "unknown error");
            if (tmp_db)
                sqlite3_close(tmp_db);
            throw std::runtime_error(msg);
        }
        return true;
    }

    BusyWait& busy_wait() noexcept { return _busy_wait; }

    inline bool close()
    {
        bool result = true;
        if (db)
        {
            // BEGIN_STMT/COMMIT_STMT are prepared once in open() and reused
            // for every transaction. sqlite3_close_v2() only fully releases
            // the connection -- including its OS file handle -- once every
            // statement prepared against it is finalized; otherwise it
            // becomes a "zombie" that lingers until this Database object's
            // own destructor finalizes them. On Windows that left the .db
            // file's handle open after an explicit close(), so a caller's
            // immediate shutil.rmtree() of the cache directory failed
            // (issue #13); Linux masked it because unlinking an open file
            // succeeds there regardless.
            BEGIN_STMT.finalize();
            COMMIT_STMT.finalize();
            result = sqlite3_close_v2(db.get()) == SQLITE_OK;
            if (!result)
            {
                std::cerr << "Error closing database: " << sqlite3_errmsg(db.get()) << std::endl;
                result = false;
            }
            // sqlite3_close_v2() has already fully torn down (and freed) the
            // connection now that every statement is finalized -- release()
            // instead of reset() so the SQLiteDeleter does NOT call
            // sqlite3_close() again on that now-dangling pointer. Before
            // BEGIN_STMT/COMMIT_STMT were finalized here, close_v2() always
            // left a live "zombie" connection for this second close to
            // (harmlessly) hit; now it doesn't, and reset() was a
            // heap-use-after-free (caught by ASan: ../subprojects/sqlite-
            // amalgamation-*/sqlite3.c sqlite3SafetyCheckSickOrOk).
            (void)db.release();
        }
        return result;
    }

    [[nodiscard]] inline sqlite3* get() const { return db.get(); }

    [[nodiscard]] inline bool opened() const { return db != nullptr; }

    // True once after a failure that may come from a damaged database.
    [[nodiscard]] inline bool take_suspicion() { return std::exchange(_suspect, false); }
    [[nodiscard]] inline bool suspect() const { return _suspect; }

    [[nodiscard]] inline bool exec(const std::string& sql)
    {
        PROFILE_HERE_N(std::source_location::current().function_name());
        char* errMsg = nullptr;

        int rc = sqlite3_exec(db.get(), sql.c_str(), nullptr, nullptr, &errMsg);
        if (rc != SQLITE_OK)
        {
            auto msg = std::string("SQL error: ") + (errMsg ? errMsg : "unknown error")
                + " while executing: " + sql;
            if (errMsg)
                sqlite3_free(errMsg);
            throw_sqlite_error(db.get(), rc, msg);
        }
        return true;
    }

    [[nodiscard]] inline CompiledStatement prepare(const char* sql)
    {
        return CompiledStatement(db.get(), sql);
    }

    template <typename... rtypes>
    consteval auto exec_return_type()
    {
        if constexpr (sizeof...(rtypes) == 0)
            return bool {};
        else if constexpr (sizeof...(rtypes) == 1)
            return std::optional<rtypes...> {};
        else
            return std::optional<std::tuple<rtypes...>> {};
    }

    template <typename... rtypes>
    auto step(const BindedCompiledStatement& stmt) -> decltype(exec_return_type<rtypes...>())
    {
        PROFILE_HERE_N(std::source_location::current().function_name());
        int rc = sqlite3_step(stmt.get());
        if (rc == SQLITE_ROW)
        {
            if constexpr (sizeof...(rtypes) == 1)
            {
                return sql_get<rtypes...>(stmt.get(), 0);
            }
            if constexpr (sizeof...(rtypes) > 1)
            {
                return sql_get_all<rtypes...>(stmt.get());
            }
        }
        else if (rc == SQLITE_CONSTRAINT)
        { // handle when trying to insert a duplicate key
            if constexpr (sizeof...(rtypes) == 0)
                return false;
            else
                return std::nullopt;
        }
        else if (rc == SQLITE_DONE)
        {
            if constexpr (sizeof...(rtypes) == 0)
                return true;
            else
                return std::nullopt;
        }
        {
            std::string msg = "SQLite step unexpected return code " + std::to_string(rc);
            if (stmt.get())
            {
                auto* dbh = sqlite3_db_handle(stmt.get());
                if (dbh) msg += std::string(": ") + sqlite3_errmsg(dbh);
            }
            throw_sqlite_error(db.get(), rc, msg);
        }
    }

    template <typename... rtypes>
    auto exec(const CompiledStatement& stmt, const auto&... values)
        -> decltype(exec_return_type<rtypes...>())
    {
        PROFILE_HERE_N(std::source_location::current().function_name());
        using namespace cpp_utils::lifetime;
        if (stmt.valid())
        {
            auto binded = stmt.bind_all(std::forward<decltype(values)>(values)...);
            return step<rtypes...>(binded);
        }
        if constexpr (sizeof...(rtypes) == 0)
            return false;
        else
            return std::nullopt;
    }

    template <typename... rtypes>
    auto exec(const std::string& sql, const auto&... values)
        -> decltype(exec_return_type<rtypes...>())
    {
        PROFILE_HERE_N(std::source_location::current().function_name());
        return exec<rtypes...>(CompiledStatement { db.get(), sql },
                               std::forward<decltype(values)>(values)...);
    }

    Transaction begin_transaction(bool exclusive = false) { return Transaction(db.get(),exclusive); }
};
