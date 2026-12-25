#pragma once

#include "database.hpp"
#include "disk_storage.hpp"
#include "policies.hpp"
#include "utils/concepts.hpp"
#include <system_error>
#include <deque>
#include <cpp_utils/io/memory_mapped_file.hpp>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <functional>
#include <iostream>
#include <optional>
#include <span>
#include <sqlite3.h>
#include <atomic>
#include <chrono>
#include <cmath>
#include <vector>
#include <condition_variable>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_set>
#include <utility>
#include <cstdint>
#include <new>
#ifdef _WIN32
#include <process.h>
inline int _sq_getpid() { return _getpid(); }
using _sq_pid_t = int;
#else
#include <pthread.h>
#include <unistd.h>
inline pid_t _sq_getpid() { return getpid(); }
using _sq_pid_t = pid_t;
#endif


// --- Fork safety -----------------------------------------------------------
// A live Store owns a background checkpoint thread that periodically holds the
// store's mutex AND allocates / runs SQLite. POSIX fork() clones only the
// calling thread, so a child forked while that thread is active inherits not
// just the store mutex but libc-level locks (malloc, the WAL shared-memory
// connection) in a locked state with no thread to release them — touching the
// inherited store would then deadlock. A child cannot reset libc's locks, so
// recovery-after-the-fact is impossible; instead we quiesce the store *before*
// every fork via pthread_atfork handlers and rebuild it afterwards.
//
// All live stores register in a process-global set. The handlers run for every
// fork in the process (the cost is paid only at fork time):
//   prepare (parent, pre-fork): stop+join each checkpoint thread (closing its
//       connection) and take each store mutex, so the forking thread is the
//       only one running and no background lock is held.
//   parent  (post-fork): release each mutex and restart each checkpoint thread.
//   child   (post-fork): reset each mutex, reopen each SQLite connection and
//       restart each checkpoint thread on a clean slate.
class _ForkAware
{
public:
    virtual ~_ForkAware() = default;
    virtual void _fork_prepare() = 0;
    virtual void _fork_parent() = 0;
    virtual void _fork_child() = 0;
    virtual bool _fork_try_lock() = 0;
    virtual void _fork_unlock() = 0;
};

// Recursive: a hook of the application may open a store in the forking thread.
inline std::recursive_mutex& _fork_registry_mutex()
{
    static std::recursive_mutex m;
    return m;
}

inline std::unordered_set<_ForkAware*>& _fork_registry()
{
    static std::unordered_set<_ForkAware*> set;
    return set;
}

// Runs a function that may wait for a store mutex. A host whose threads hold a
// lock of their own while they use a store (Python's GIL) installs a version that
// releases it meanwhile: the thread owning the mutex may need it to finish.
using _WaitWrapper = void (*)(const std::function<void()>&);
inline _WaitWrapper wait_without_host_lock = [](const std::function<void()>& wait) { wait(); };

// Before a fork, the forking thread takes every store mutex (recursive, so the
// handlers below then never wait). It keeps none while it waits: a transaction
// may need a second store.
inline std::vector<_ForkAware*>& _fork_held()
{
    thread_local std::vector<_ForkAware*> held;
    return held;
}

// Under the registry mutex.
inline bool _try_lock_stores()
{
    auto& held = _fork_held();
    for (auto* store : _fork_registry())
    {
        if (!store->_fork_try_lock())
        {
            for (auto* locked : held)
                locked->_fork_unlock();
            held.clear();
            return false;
        }
        held.push_back(store);
    }
    return true;
}

inline int& _fork_registry_locks()
{
    thread_local int locks = 0;
    return locks;
}

// Until resume_after_fork(), no other thread can use, open or destroy a store.
// A host with a lock of its own calls it before the fork, without that lock: in
// the handler below, CPython holds more locks than the GIL when it comes from
// os.fork(), so waiting there could deadlock. It has nothing to wait for then.
// subprocess can fork without running Python's hooks, nor taking those locks.
inline void _ensure_atfork_registered();

inline void quiesce_for_fork()
{
    // Even without any store: only the child's handler frees the registry there.
    _ensure_atfork_registered();
    _fork_registry_mutex().lock();
    while (!_try_lock_stores())
    {
        _fork_registry_mutex().unlock();
        wait_without_host_lock([] { std::this_thread::sleep_for(std::chrono::milliseconds(1)); });
        _fork_registry_mutex().lock();
    }
    ++_fork_registry_locks();
}

// In the parent. Undoes every quiesce_for_fork() of this thread.
inline void resume_after_fork()
{
    for (auto* store : _fork_held())
        store->_fork_unlock();
    _fork_held().clear();
    for (auto& locks = _fork_registry_locks(); locks > 0; --locks)
        _fork_registry_mutex().unlock();
}

inline void _before_fork()
{
    quiesce_for_fork();
    for (auto* s : _fork_registry())
        s->_fork_prepare();
}

inline void _after_fork_in_parent()
{
    for (auto* s : _fork_registry())
        s->_fork_parent();
    resume_after_fork();
}

// The mutexes locked before the fork can't be unlocked here, see _fork_child().
inline void _after_fork_in_child()
{
    new (&_fork_registry_mutex()) std::recursive_mutex();
    _fork_registry_locks() = 0;
    _fork_held().clear();
    for (auto* s : _fork_registry())
        s->_fork_child();
}

inline void _ensure_atfork_registered()
{
#ifndef _WIN32
    // Not std::call_once: after an exception, some platforms hang on the next call.
    [[maybe_unused]] static const bool registered = [] {
        if (int rc = pthread_atfork(_before_fork, _after_fork_in_parent, _after_fork_in_child))
            throw std::system_error(rc, std::generic_category(), "pthread_atfork");
        return true;
    }();
#endif
}

inline void _register_fork_aware(_ForkAware* s)
{
    _ensure_atfork_registered();
    std::lock_guard<std::recursive_mutex> g(_fork_registry_mutex());
    _fork_registry().insert(s);
}

inline void _unregister_fork_aware(_ForkAware* s)
{
    std::lock_guard<std::recursive_mutex> g(_fork_registry_mutex());
    _fork_registry().erase(s);
}

template <typename Storage, typename... Policies>
class _Store : private Policies..., private _ForkAware
{
    static constexpr bool has_expiration = has_policy_v<WithExpiration, Policies...>;
    static constexpr bool has_eviction = has_policy_v<WithEviction, Policies...>;
    static constexpr bool has_tags = has_policy_v<WithTags, Policies...>;
    static constexpr bool has_stats = has_policy_v<WithStats, Policies...>;
    // A store that evicts entries may lose them: a damaged one starts again
    // empty, and its commits don't wait for the disk.
    static constexpr bool _disposable = has_eviction;

    // Timed: two threads, each in a transaction, can wait for each other's store.
    using _Mutex = std::recursive_timed_mutex;

    std::filesystem::path cache_path;
    // Atomic: the background thread reads it without taking _mtx.
    std::atomic<std::size_t> max_size;
    std::unique_ptr<Storage> storage;
    // Values up to this size are stored in the database, bigger ones as files.
    // Atomic: set paths read it before taking _mtx.
    std::atomic<std::size_t> _file_size_threshold { 8 * 1024 };

    std::thread _checkpoint_thread;
    std::atomic<bool> _stop_checkpoint { false };
    std::mutex _checkpoint_mutex;
    std::condition_variable _checkpoint_cv;
    _sq_pid_t _owner_pid;
    mutable Database _db;
    int _busy_timeout_ms = 600'000;
    mutable _Mutex _mtx;
    // Depth counter for nested transactions. Only the outermost level
    // (depth 0→1) issues an actual SQLite BEGIN/COMMIT; nested levels are
    // logical no-ops. Always read/written under _mtx.
    std::size_t _txn_depth = 0;
    // True while get_many() reads inside its snapshot. Under _mtx.
    bool _in_read_snapshot = false;
    // Value files written inside the current transaction, when it spans several
    // operations. A rollback removes them: no row ever referenced them. Under _mtx.
    std::vector<std::filesystem::path> _txn_files;
    // Identifies the current user transaction, see txn_serial(). Under _mtx.
    std::uint64_t _txn_serial = 0;

    // --- SQL building helpers (derived from policy fold expressions) ---

    // For statements reading one row: see register_unix_now().
    static std::string _where_valid()
    {
        return (Policies::where_valid("unix_now()") + ... + std::string {});
    }

    // For statements walking many rows: SQLite evaluates this clock only once.
    static std::string _where_valid_scan()
    {
        return (Policies::where_valid("unixepoch('now', 'subsec')") + ... + std::string {});
    }

    static std::string _extra_schema_columns()
    {
        return (Policies::extra_columns() + ... + std::string {});
    }

    static std::string _extra_schema_indexes()
    {
        return (Policies::extra_indexes() + ... + std::string {});
    }

    static std::string _insert_extra_cols()
    {
        return (Policies::insert_columns() + ... + std::string {});
    }

    static std::string _insert_extra_placeholders()
    {
        return (Policies::insert_placeholders() + ... + std::string {});
    }

    static std::string _upsert_extra_set()
    {
        return (Policies::upsert_set() + ... + std::string {});
    }

    // --- Compiled statements (SQL built from policies) ---

    CompiledStatement KEYS_STMT {
        std::string("SELECT key FROM cache WHERE 1=1") + _where_valid_scan() + ";"
    };
    CompiledStatement EXISTS_STMT {
        std::string("SELECT 1 FROM cache WHERE key = ?") + _where_valid() + " LIMIT 1;"
    };
    CompiledStatement GET_STMT {
        std::string("SELECT value, path FROM cache WHERE key = ?") + _where_valid() + ";"
    };
    // Overwrites update the row in place (upsert), not REPLACE: REPLACE deletes
    // then inserts, firing every delete and insert counter trigger (4 meta
    // UPDATEs plus the trash check) where an update fires the size/path ones.
    // Overwrite 4.6 -> 2.2 us/row (sqlite3 replay of this schema, NVMe).
    static std::string _upsert_sql(const std::string& column, const std::string& other_column,
                                   const std::string& extra_set, const std::string& condition = "")
    {
        return "INSERT INTO cache (key, " + column + ", size" + _insert_extra_cols() + ", "
            + other_column + ") VALUES (?, ?, ?" + _insert_extra_placeholders() + ", NULL)"
            + " ON CONFLICT(key) DO UPDATE SET " + column + " = excluded." + column
            + ", size = excluded.size, " + other_column + " = NULL" + extra_set + condition + ";";
    }
    CompiledStatement REPLACE_VALUE_STMT { _upsert_sql("value", "path", _upsert_extra_set()) };
    CompiledStatement REPLACE_PATH_STMT { _upsert_sql("path", "value", _upsert_extra_set()) };
    // overwrite_value(): the row keeps its expiry and tag.
    static std::string _upsert_recency_set()
    {
        return has_eviction ? ", last_use = excluded.last_use" : "";
    }
    CompiledStatement OVERWRITE_VALUE_STMT { _upsert_sql("value", "path", _upsert_recency_set()) };
    CompiledStatement OVERWRITE_PATH_STMT { _upsert_sql("path", "value", _upsert_recency_set()) };
    // add(): an expired row the bg thread has not deleted yet is absent, as for
    // get(), so the upsert overwrites only such a row (never one on an Index).
    // One statement, so two processes adding over it can't both win.
    static std::string _only_if_expired() { return " WHERE NOT (1=1" + _where_valid() + ")"; }
    CompiledStatement INSERT_VALUE_STMT {
        _upsert_sql("value", "path", _upsert_extra_set(), _only_if_expired())
    };
    CompiledStatement INSERT_PATH_STMT {
        _upsert_sql("path", "value", _upsert_extra_set(), _only_if_expired())
    };
    static std::string _edge_key_sql(const std::string& order)
    {
        return "SELECT key FROM cache WHERE 1=1" + _where_valid() + " ORDER BY key " + order + " LIMIT 1;";
    }
    CompiledStatement FIRST_KEY_STMT { _edge_key_sql("ASC") };
    CompiledStatement LAST_KEY_STMT { _edge_key_sql("DESC") };
    // del(): removes the row even when expired, but reports only a live one.
    CompiledStatement DELETE_LIVE_STMT {
        std::string("DELETE FROM cache WHERE key = ? RETURNING 1=1") + _where_valid() + ";"
    };
    static constexpr const char* SET_META_SQL = "INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?);";
    CompiledStatement SET_META_STMT { SET_META_SQL };
    CompiledStatement GET_META_STMT { "SELECT value FROM meta WHERE key = ?;" };
    CompiledStatement META_SIZE_STMT { "SELECT value FROM meta WHERE key = 'size';" };
    CompiledStatement META_COUNT_STMT { "SELECT value FROM meta WHERE key = 'count';" };
    CompiledStatement META_FILE_SIZE_STMT { "SELECT value FROM meta WHERE key = 'file_size';" };

    // Incr/decr statements
    CompiledStatement INCR_GET_STMT {
        std::string("SELECT value FROM cache WHERE key = ?") + _where_valid() + ";"
    };
    static std::string _incr_update_sql()
    {
        std::string sql = "UPDATE cache SET value = ?, size = ?";
        if constexpr (has_eviction) sql += ", last_use = ?";
        sql += ", path = NULL WHERE key = ?;";
        return sql;
    }
    CompiledStatement INCR_UPDATE_STMT { _incr_update_sql() };

    // unixepoch() and not unix_now(): the background connection runs it too.
    static constexpr const char* _DELETE_EXPIRED_SQL
        = "DELETE FROM cache WHERE expire IS NOT NULL AND expire <= unixepoch('now', 'subsec');";

    // Placeholder for conditional statements — accepts any initializer, does nothing
    struct NoStmt
    {
        constexpr NoStmt() = default;
        constexpr NoStmt(const char*) {}
        constexpr NoStmt(const std::string&) {}
        bool compile(sqlite3*) { return true; }
        bool finalize() { return true; }
    };

    [[no_unique_address]] std::conditional_t<has_expiration, CompiledStatement, NoStmt>
        TOUCH_STMT { std::string("UPDATE cache SET expire = ? WHERE key = ?") + _where_valid() + ";" };
    [[no_unique_address]] std::conditional_t<has_expiration && has_tags, CompiledStatement, NoStmt>
        EXPIRE_TAG_STMT { std::string("SELECT expire, tag FROM cache WHERE key = ?") + _where_valid() + ";" };
    [[no_unique_address]] std::conditional_t<has_expiration && has_tags, CompiledStatement, NoStmt>
        GET_WITH_META_STMT { std::string("SELECT value, path, expire, tag FROM cache WHERE key = ?") + _where_valid() + ";" };
    [[no_unique_address]] std::conditional_t<has_expiration, CompiledStatement, NoStmt>
        EVICT_EXPIRED_STMT { _DELETE_EXPIRED_SQL };

    [[no_unique_address]] std::conditional_t<has_tags, CompiledStatement, NoStmt>
        EVICT_TAG_STMT { "DELETE FROM cache WHERE tag = ?;" };

    [[no_unique_address]] std::conditional_t<has_tags, CompiledStatement, NoStmt>
        KEYS_WITH_TAG_STMT { std::string("SELECT key FROM cache WHERE tag = ?") + _where_valid_scan() + ";" };

    auto _all_statements()
    {
        std::vector<CompiledStatement*> stmts = {
            &KEYS_STMT, &EXISTS_STMT, &GET_STMT,
            &REPLACE_VALUE_STMT, &REPLACE_PATH_STMT,
            &OVERWRITE_VALUE_STMT, &OVERWRITE_PATH_STMT, &FIRST_KEY_STMT, &LAST_KEY_STMT,
            &INSERT_VALUE_STMT, &INSERT_PATH_STMT, &DELETE_LIVE_STMT,
            &SET_META_STMT, &GET_META_STMT, &META_SIZE_STMT, &META_COUNT_STMT,
            &META_FILE_SIZE_STMT,
            &INCR_GET_STMT, &INCR_UPDATE_STMT
        };
        if constexpr (has_expiration)
        {
            stmts.push_back(&TOUCH_STMT);
            stmts.push_back(&EVICT_EXPIRED_STMT);
        }
        if constexpr (has_expiration && has_tags)
        {
            stmts.push_back(&EXPIRE_TAG_STMT);
            stmts.push_back(&GET_WITH_META_STMT);
        }
        if constexpr (has_tags)
        {
            stmts.push_back(&EVICT_TAG_STMT);
            stmts.push_back(&KEYS_WITH_TAG_STMT);
        }
        return stmts;
    }

    inline bool _compile_statements() const
    {
        auto& self = const_cast<_Store&>(*this);
        bool result = true;
        for (auto* stmt : self._all_statements())
            result &= stmt->compile(_db.get());
        return result;
    }

    inline bool _finalize_statements()
    {
        bool result = true;
        for (auto* stmt : _all_statements())
            result &= stmt->finalize();
        return result;
    }

    // --- Schema ---

    // The UPDATE counter triggers. set() overwrites a key in place (upsert), so
    // they run on every overwrite; the WHEN guards skip the UPDATE on meta when
    // the counter would not change (same size, blob to blob): an identical
    // overwrite 2.20 -> 1.57 us/row (sqlite3 replay). The fsize guard is the
    // counter's own delta, so blob<->file transitions (incr() rewriting a file
    // entry to a blob, a set() switching storage) still count. Stores created
    // before these guards get them swapped in by _guard_update_triggers().
    static constexpr const char* _SIZE_UPDATE_TRIGGER =
        "cache_size_update AFTER UPDATE OF size ON cache"
        "   WHEN NEW.size <> OLD.size BEGIN"
        "   UPDATE meta SET value = value + NEW.size - OLD.size WHERE key = 'size'; END;";
    static constexpr const char* _FSIZE_UPDATE_TRIGGER =
        "cache_fsize_update AFTER UPDATE OF size, path ON cache"
        "   WHEN (CASE WHEN OLD.path IS NOT NULL THEN OLD.size ELSE 0 END)"
        "     <> (CASE WHEN NEW.path IS NOT NULL THEN NEW.size ELSE 0 END) BEGIN"
        "   UPDATE meta SET value = value"
        "     - (CASE WHEN OLD.path IS NOT NULL THEN OLD.size ELSE 0 END)"
        "     + (CASE WHEN NEW.path IS NOT NULL THEN NEW.size ELSE 0 END)"
        "   WHERE key = 'file_size'; END;";

    static std::string _schema_sql()
    {
        return std::string(
            "CREATE TABLE IF NOT EXISTS cache ("
            "key TEXT PRIMARY KEY NOT NULL,"
            "path TEXT DEFAULT NULL,"
            "value BLOB DEFAULT NULL,"
            "size INT NOT NULL DEFAULT 0")
            + _extra_schema_columns()
            + ") WITHOUT ROWID;"
            + " CREATE TABLE IF NOT EXISTS meta ("
              "key TEXT PRIMARY KEY, value);"
              // A value file is never unlinked inline. The cache_trash_*
              // triggers below queue it here in the same transaction as the
              // row change, and the background thread unlinks it after a
              // grace period. That one mechanism covers:
              // - a reader in another process still between "SELECT path" and
              //   open() (docs/known-issues/pool-reuse-fork-safety-gap.md);
              // - a delete inside a user transact() that later rolls back;
              // - Windows refusing to delete a file a live Buffer maps.
              " CREATE TABLE IF NOT EXISTS trash ("
              "path TEXT PRIMARY KEY NOT NULL,"
              "ts INT NOT NULL) WITHOUT ROWID;"
              " INSERT OR IGNORE INTO meta (key, value) VALUES ('size', 0);"
              " INSERT OR IGNORE INTO meta (key, value) VALUES ('count', 0);"
              " INSERT OR IGNORE INTO meta (key, value) VALUES ('file_size', 0);"
              " CREATE TRIGGER IF NOT EXISTS cache_count_insert AFTER INSERT ON cache BEGIN"
              "   UPDATE meta SET value = value + 1 WHERE key = 'count'; END;"
              " CREATE TRIGGER IF NOT EXISTS cache_count_delete AFTER DELETE ON cache BEGIN"
              "   UPDATE meta SET value = value - 1 WHERE key = 'count'; END;"
              " CREATE TRIGGER IF NOT EXISTS cache_size_insert AFTER INSERT ON cache BEGIN"
              "   UPDATE meta SET value = value + NEW.size WHERE key = 'size'; END;"
              " CREATE TRIGGER IF NOT EXISTS " + std::string(_SIZE_UPDATE_TRIGGER) +
              " CREATE TRIGGER IF NOT EXISTS cache_size_delete AFTER DELETE ON cache BEGIN"
              "   UPDATE meta SET value = value - OLD.size WHERE key = 'size'; END;"
              " CREATE TRIGGER IF NOT EXISTS cache_fsize_insert AFTER INSERT ON cache"
              "   WHEN NEW.path IS NOT NULL BEGIN"
              "   UPDATE meta SET value = value + NEW.size WHERE key = 'file_size'; END;"
              " CREATE TRIGGER IF NOT EXISTS cache_fsize_delete AFTER DELETE ON cache"
              "   WHEN OLD.path IS NOT NULL BEGIN"
              "   UPDATE meta SET value = value - OLD.size WHERE key = 'file_size'; END;"
              " CREATE TRIGGER IF NOT EXISTS " + std::string(_FSIZE_UPDATE_TRIGGER) +
              // DELETE also covers REPLACE (recursive_triggers=ON fires it as
              // DELETE+INSERT); UPDATE covers incr() rewriting a file to a blob.
              " CREATE TRIGGER IF NOT EXISTS cache_trash_delete AFTER DELETE ON cache"
              "   WHEN OLD.path IS NOT NULL AND OLD.path <> '' BEGIN"
              "   INSERT OR REPLACE INTO trash (path, ts) VALUES (OLD.path, unixepoch('now')); END;"
              " CREATE TRIGGER IF NOT EXISTS cache_trash_update AFTER UPDATE OF path ON cache"
              "   WHEN OLD.path IS NOT NULL AND OLD.path <> '' AND OLD.path IS NOT NEW.path BEGIN"
              "   INSERT OR REPLACE INTO trash (path, ts) VALUES (OLD.path, unixepoch('now')); END;"
            + _extra_schema_indexes();
    }

    static inline constexpr auto _PRAGMA_SQL =
        R"(
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=NORMAL;
            PRAGMA cache_size=10000;
            PRAGMA temp_store=MEMORY;
            PRAGMA mmap_size=268435456;
            PRAGMA analysis_limit=1000;
            PRAGMA recursive_triggers=ON;
        )";

    void _init_db()
    {
        using clock = std::chrono::steady_clock;
        const auto deadline = clock::now() + std::chrono::milliseconds(std::max(_busy_timeout_ms, 1000));
        auto init_stmts = { std::string(_PRAGMA_SQL) };
        for (int attempt = 0; attempt < 5; ++attempt)
        {
            try
            {
                _db.open(this->cache_path / db_fname, init_stmts, _busy_timeout_ms);
                _run_own_checkpoints();
                _create_or_upgrade_schema();
                _compile_statements();
                _seed_access_seq();
                _load_settings();
                return;
            }
            catch (const corrupted_error&)
            {
                const bool again = attempt < 4 && _repair_closed_database();
                _db.close();
                if (!again) throw;
            }
            catch (const std::runtime_error&)
            {
                _db.close();
                // An attempt may have waited for the whole busy timeout already.
                if (attempt == 4 || clock::now() >= deadline) throw;
                std::this_thread::sleep_for(std::chrono::milliseconds(50 * (1 << attempt)));
            }
        }
    }

    void _create_or_upgrade_schema()
    {
        if (_schema_is_current())
            return;
        _add_missing_columns();
        (void)_db.exec("BEGIN IMMEDIATE;" + _schema_sql() + "COMMIT;");
        _migrate_schema();
        _db.exec(SET_META_SQL, std::string("schema_v"), _schema_version());
    }

    // --- Syncs ---

    using _Clock = std::chrono::steady_clock;

    static constexpr int _checkpoint_pages = 4000;
    static constexpr int _big_wal_pages = 4 * _checkpoint_pages; // 64 MB

    // Of one connection: the main one's under _mtx, or the background thread's.
    struct _CheckpointState
    {
        BusyWait& busy;
        _Clock::time_point next {}, next_catch_up {};
    };

    _CheckpointState _main_checkpoints { _db.busy_wait() };

    // synchronous=NORMAL syncs the WAL header, under the write lock, at the first
    // commit after each checkpoint (FULL, SQLite's default, syncs every commit):
    // with a busy disk every other process waits. So commits don't sync, but
    // checkpoints do, which is what protects the database file. Without that
    // header sync, a power cut within about a second of a checkpoint can still
    // damage it, if the disk reorders writes: hence only for a store that can
    // start again.
    static void _set_commit_syncs(sqlite3* db)
    {
        sqlite3_exec(db, _disposable ? "PRAGMA synchronous=OFF;" : "PRAGMA synchronous=NORMAL;",
                     nullptr, nullptr, nullptr);
    }

    // Not TRUNCATE, which holds the write lock while it syncs.
    static void _checkpoint(sqlite3* db, _CheckpointState& state)
    {
        int pages = 0; // in the WAL, -1 if another connection is at it
        sqlite3_exec(db, "PRAGMA synchronous=NORMAL;", nullptr, nullptr, nullptr);
        sqlite3_wal_checkpoint_v2(db, nullptr, SQLITE_CHECKPOINT_PASSIVE, &pages, nullptr);
        _set_commit_syncs(db);
        if (pages > _big_wal_pages && _Clock::now() >= state.next_catch_up)
            _catch_up(db, state);
    }

    // While others write, a PASSIVE checkpoint never reaches the end of the WAL, so
    // no writer can start it again: it grew by 150 MB/s with 3 processes. A FULL one
    // takes the write lock to copy what they added meanwhile (a few ms). With the
    // lock it also waits for older reads to end: briefly, and rarely if one is long.
    //
    // For a store that can start again it doesn't sync: every writer would wait for
    // the disk. We do it right after, since the WAL can now start again and no
    // longer protects what was copied. A power cut in between would damage an Index,
    // so there it syncs, but we first sync what the PASSIVE one copied: that leaves
    // little to do under the lock.
    static void _catch_up(sqlite3* db, _CheckpointState& state)
    {
        using namespace std::chrono_literals;
        int pages = -1, copied = -1; // still -1 after if another connection runs a checkpoint
        if (!_disposable)
            _sync_database(db);
        state.busy.at_most(50ms, [&]() noexcept {
            sqlite3_wal_checkpoint_v2(db, nullptr, SQLITE_CHECKPOINT_FULL, &pages, &copied);
        });
        // Not when a long transaction or another checkpoint was: those are soon over.
        // copied is also 0 if another process has just started the WAL again.
        const bool a_read_was_in_the_way = copied < pages && _wal_pages(db) > _big_wal_pages;
        if (a_read_was_in_the_way)
            state.next_catch_up = _Clock::now() + 5s;
        // Even if it returned BUSY: without the write lock it still copies, as a PASSIVE one.
        // Even if copied is 0: another process that starts the WAL again resets it.
        if (_disposable && pages > 0)
            _sync_database(db);
    }

    static int _wal_pages(sqlite3* db)
    {
        int pages = 0;
        sqlite3_wal_checkpoint_v2(db, nullptr, SQLITE_CHECKPOINT_NOOP, &pages, nullptr);
        return pages;
    }

    // Takes no lock.
    static void _sync_database(sqlite3* db)
    {
        sqlite3_file* file = nullptr;
        if (sqlite3_file_control(db, "main", SQLITE_FCNTL_FILE_POINTER, &file) == SQLITE_OK && file && file->pMethods)
            file->pMethods->xSync(file, SQLITE_SYNC_NORMAL);
    }

    // The background thread's checkpoints alone can't let the WAL start again while
    // this connection keeps writing (8.9 GB measured): it finishes them itself.
    void _run_own_checkpoints()
    {
        _set_commit_syncs(_db.get());
        // Replaces wal_autocheckpoint, which tries again at every commit and, for a
        // store that can start again, would not sync.
        sqlite3_wal_hook(_db.get(), &_checkpoint_big_wal, this);
    }

    // After a commit, once the write lock is released. While other processes write,
    // a checkpoint often can't finish, and every commit would try again and wait
    // for the disk: pause for as long as the last one took.
    static int _checkpoint_big_wal(void* self, sqlite3* db, const char*, int pages)
    {
        auto& state = static_cast<_Store*>(self)->_main_checkpoints;
        if (pages < _checkpoint_pages)
            return SQLITE_OK;
        if (const auto start = _Clock::now(); start >= state.next)
        {
            _checkpoint(db, state);
            const auto end = _Clock::now();
            state.next = end + (end - start);
        }
        return SQLITE_OK;
    }

    // --- Damaged database ---

    // The meta rows that aren't about the entries: what a store starting again
    // must keep. Under _mtx.
    std::map<std::string, std::string> _settings;

    static constexpr const char* _SETTINGS_SQL =
        "SELECT key, value FROM meta WHERE key NOT IN"
        " ('size', 'count', 'file_size', 'counters_v', 'schema_v');";

    // Keeps what it can read.
    void _load_settings()
    {
        if constexpr (_disposable)
        {
            sqlite3_stmt* stmt = nullptr;
            if (sqlite3_prepare_v2(_db.get(), _SETTINGS_SQL, -1, &stmt, nullptr) == SQLITE_OK)
                while (sqlite3_step(stmt) == SQLITE_ROW)
                    _settings.insert_or_assign(sql_column_string(stmt, 0), sql_column_string(stmt, 1));
            sqlite3_finalize(stmt);
        }
    }

    // Held while a damaged database is checked, emptied and set up again: a second
    // process then finds it repaired. A SQLite lock on a file of its own, since
    // VACUUM can't run in a transaction; it goes away with its process.
    struct _RepairLock
    {
        Database db;
        std::optional<Transaction> txn;

        _RepairLock(const std::filesystem::path& cache_path, int timeout_ms)
        {
            db.open(cache_path / (std::string(db_fname) + "-repair"), timeout_ms);
            txn.emplace(db.get(), true);
        }
        ~_RepairLock() { txn.reset(); }
    };

    // Before anything is thrown away: another process may have repaired it.
    bool _is_damaged()
    {
        try
        {
            const auto result = _db.exec<std::string>(std::string("PRAGMA integrity_check(1);"));
            return !result || *result != "ok";
        }
        catch (const corrupted_error&)
        {
            return true;
        }
    }

    // Empties the database through SQLite's own locking, so other processes using
    // it see an empty store. Deleting the file would leave them on the old one.
    // https://www.sqlite.org/c3ref/c_dbconfig_defensive.html#sqlitedbconfigresetdatabase
    void _empty_database()
    {
        _load_settings();
        sqlite3_db_config(_db.get(), SQLITE_DBCONFIG_RESET_DATABASE, 1, nullptr);
        const int rc = sqlite3_exec(_db.get(), "VACUUM;", nullptr, nullptr, nullptr);
        sqlite3_db_config(_db.get(), SQLITE_DBCONFIG_RESET_DATABASE, 0, nullptr);
        if (rc != SQLITE_OK)
            throw_sqlite_error(_db.get(), rc, std::string("Failed to reset a damaged database: ")
                                                  + sqlite3_errmsg(_db.get()));
    }

    void _restore_settings()
    {
        for (const auto& [key, value] : _settings)
            _db.exec("INSERT OR IGNORE INTO meta (key, value) VALUES (?, ?);", key, value);
    }

    // Returns whether it was damaged. Under a _RepairLock.
    bool _repair()
    {
        const bool damaged = _is_damaged();
        if (damaged)
            _empty_database();
        (void)_db.exec(std::string("PRAGMA journal_mode=WAL;"));
        _create_or_upgrade_schema();
        _restore_settings();
        (void)_db.take_suspicion(); // raised by the check
        return damaged;
    }

    // Nobody asked for it, unlike clear() and check(): never touch a file that
    // the user, or a store in a subfolder, put there.
    void _remove_old_value_files()
    {
        storage->clear_mmap_cache();
        DbGuard db { _db, std::unique_lock(_mtx) };
        auto files = _unknown_files(_known_files(db));
        std::erase_if(files, [&](const auto& file) { return !_is_own_value_file(file); });
        _remove_orphans(db, std::move(files), true);
    }

    bool _is_own_value_file(const std::filesystem::path& file) const
    {
        const auto name = file.filename().string();
        return Storage::is_value_file_name(name)
            && file.lexically_relative(cache_path) == Storage::relative_path(name);
    }

    // While opening. False if the store can't start again.
    bool _repair_closed_database()
    {
        if constexpr (_disposable)
        {
            _db.close();
            try
            {
                _RepairLock lock(cache_path, _busy_timeout_ms);
                // Another process holding the damaged file open can keep us out.
                _db.open(cache_path / db_fname, std::min(_busy_timeout_ms, 5000));
                if (_repair())
                    _remove_old_value_files();
                return true;
            }
            catch (const busy_error&) {}
        }
        return false;
    }

    // After an operation failed on a store in use: the next one starts it again.
    // Outside any transaction, under _mtx.
    // If it can't, the store stays suspect and the next operation tries again.
    void _repair_open_database()
    {
        bool damaged = false;
        {
            _RepairLock lock(cache_path, _busy_timeout_ms);
            damaged = _repair();
        }
        if (damaged)
            _remove_old_value_files();
    }

    // Bump the number when _schema_sql() or _migrate_schema() changes.
    static std::string _schema_version() { return "1" + _insert_extra_cols(); }

    // Creating or migrating takes the write lock, so an up-to-date store must
    // skip it: opening would wait for any running transaction, forever in a
    // child forked inside a transact() that its parent keeps open.
    // The triggers are checked too: an old library version may have put its
    // own back since the version was recorded.
    bool _schema_is_current()
    {
        if (!_db.exec<std::size_t>("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'meta';"))
            return false;
        return _db.exec<std::size_t>(
            "SELECT 1 FROM meta WHERE key = 'schema_v' AND value = ? AND NOT EXISTS ("
            " SELECT 1 FROM sqlite_master WHERE type = 'trigger' AND (name IN"
            " ('cache_insert_meta', 'cache_delete_meta', 'cache_update_size')"
            " OR (name = 'cache_size_update' AND sql NOT LIKE '%WHEN%')));",
            _schema_version()).has_value();
    }

    void _seed_access_seq()
    {
        // last_use is the monotonic access counter. Resume it above the
        // persisted maximum so entries written after a reopen are ranked
        // more-recently-used than older ones (otherwise the counter restarts
        // at 0 and LRU eviction order is inverted across restarts).
        if constexpr (has_eviction)
        {
            if (auto r = _db.exec<std::size_t>(
                    "SELECT COALESCE(MAX(last_use), -1) + 1 FROM cache;"))
                WithEviction::_access_seq.store(*r, std::memory_order_relaxed);
        }
    }

    // Swaps the UPDATE counter triggers of a store created before their WHEN
    // guards (CREATE TRIGGER IF NOT EXISTS keeps old ones). Same counts either
    // way, so older library versions sharing the store are unaffected. DROP IF
    // EXISTS: two processes migrating at once each swap whichever they find.
    void _guard_update_triggers()
    {
        if (!_db.exec<std::size_t>("SELECT 1 FROM sqlite_master WHERE type = 'trigger'"
                                   " AND name = 'cache_size_update' AND sql NOT LIKE '%WHEN%';"))
            return;
        (void)_db.exec(std::string("BEGIN IMMEDIATE;"
                                   " DROP TRIGGER IF EXISTS cache_size_update;"
                                   " DROP TRIGGER IF EXISTS cache_fsize_update;"
                                   " CREATE TRIGGER ")
                       + _SIZE_UPDATE_TRIGGER + " CREATE TRIGGER " + _FSIZE_UPDATE_TRIGGER
                       + " COMMIT;");
    }

    // Before _schema_sql(), which creates an index on the column.
    void _add_missing_columns()
    {
        if constexpr (has_tags)
        {
            const auto missing = [this] {
                return _db.exec<std::size_t>("SELECT 1 FROM (SELECT SUM(name = 'tag') AS tags"
                                             " FROM pragma_table_info('cache')) WHERE tags = 0;").has_value();
            };
            if (!missing())
                return;
            Transaction txn(_db.get(), true);
            if (missing()) // no other process added it meanwhile
                (void)_db.exec(std::string("ALTER TABLE cache ADD COLUMN tag TEXT DEFAULT NULL;"));
            txn.commit();
        }
    }

    // Errors must not be ignored: the upgrade is recorded as done afterwards.
    void _migrate_schema()
    {
        // These are trigger names from a pre-0.1 schema that recomputed
        // SUM(size) per write; if they survived on a DB opened with an old
        // binary they would double-count alongside the new incremental
        // triggers above, so drop them unconditionally on every open.
        (void)_db.exec(std::string("DROP TRIGGER IF EXISTS cache_insert_meta;"
                                   "DROP TRIGGER IF EXISTS cache_delete_meta;"
                                   "DROP TRIGGER IF EXISTS cache_update_size;"));
        _guard_update_triggers();
        // One-time reconciliation for DBs whose maintained counters predate
        // the current counters_v (guarded by that marker row so each
        // reconciliation runs once per DB, not once per open): recompute
        // every counter from the cache table directly. This is the only O(N)
        // scan; every write after this point is kept current incrementally
        // by the triggers in _schema_sql. v1 -> v2 added 'file_size'
        // (0.1.6 DBs have counters_v='1' but no file_size row yet), so a
        // missing marker or one below the current version both trigger it.
        auto counters_v = _db.exec<std::size_t>("SELECT value FROM meta WHERE key = 'counters_v';");
        if (!counters_v || *counters_v < 2)
        {
            (void)_db.exec("BEGIN IMMEDIATE;"
                "UPDATE meta SET value = (SELECT COUNT(*) FROM cache) WHERE key = 'count';"
                "UPDATE meta SET value = (SELECT COALESCE(SUM(size), 0) FROM cache) WHERE key = 'size';"
                "UPDATE meta SET value = (SELECT COALESCE(SUM(size), 0) FROM cache WHERE path IS NOT NULL) "
                "WHERE key = 'file_size';"
                "INSERT OR REPLACE INTO meta (key, value) VALUES ('counters_v', '2');"
                "COMMIT;");
        }
    }

    // --- Fork safety (pthread_atfork hooks; see _ForkAware above) ---

    void _stop_checkpoint_thread()
    {
        _stop_checkpoint.store(true, std::memory_order_relaxed);
        _checkpoint_cv.notify_one();
        if (_checkpoint_thread.joinable())
            _checkpoint_thread.join();
    }

    void _start_checkpoint_thread()
    {
        _stop_checkpoint.store(false, std::memory_order_relaxed);
        _checkpoint_thread = std::thread(&_Store::_checkpoint_loop, this);
    }

    // An exception must not leave a fork handler: it would end the process. The
    // usual cause, a thread limit, is also why a fork() fails.
    // simplify: the store then runs without background work (eviction, trash) until
    // the next fork or reopening; upgrade: retry from the write path.
    void _restart_checkpoint_thread() noexcept
    {
        try { _start_checkpoint_thread(); } catch (const std::system_error&) {}
    }

    // The forking thread holds _mtx in these three.

    // prepare: stop the checkpoint thread (it closes its own connection), so at
    // fork the forking thread is the only one running and no background lock —
    // store, libc malloc, or WAL — is held by a vanished thread.
    void _fork_prepare() override { _stop_checkpoint_thread(); }

    // parent: a store the user closed has no background thread to resume.
    void _fork_parent() override
    {
        if (_db.opened())
            _restart_checkpoint_thread();
    }

    // A free mutex may still be missed while other threads use the store, so
    // keep trying for a while: their operations take microseconds.
    bool _fork_try_lock() override
    {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(1);
        while (!_mtx.try_lock())
        {
            if (std::chrono::steady_clock::now() > deadline)
                return false;
            std::this_thread::yield();
        }
        return true;
    }

    void _fork_unlock() override { _mtx.unlock(); }

    // child: the forking thread holds _mtx, but a recursive_mutex records the
    // owning thread id, which differs in the child — it cannot be unlocked, so
    // reinitialise it in place (no destructor: that is undefined while locked).
    // The inherited SQLite connection is reopened on a clean slate; prepare
    // already closed the checkpoint connection, so nothing else is open here.
    void _fork_child() override
    {
        new (&_mtx) _Mutex();
        _txn_depth = 0;
        _in_read_snapshot = false;
        _txn_files.clear(); // the parent's transaction owns them
        _owner_pid = _sq_getpid();
        // fork() cloned the blob-filename PRNG state verbatim; without a
        // reseed, parent and children generate lockstep-identical UUID
        // sequences and file-backed values for different keys collide on the
        // same on-disk path. (The pid in the filename is the structural
        // backstop; this removes the root cause.)
        // An exception would end the child. The store stays closed, and says so
        // when used.
        try
        {
            const bool open = _db.opened();
            _finalize_statements();
            _db.close();
            storage->reseed();
            if (!open)
                return;
            _init_db();
        }
        catch (const std::exception&) { return; }
        _restart_checkpoint_thread();
    }

    // --- Background checkpoint / eviction ---

    // MAX: a set() after the get() already wrote a newer seq. Caller owns the
    // transaction.
    static bool _write_uses(sqlite3* db, const WithEviction::Uses& uses)
        requires (has_eviction)
    {
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(db,
                "UPDATE cache SET last_use = MAX(last_use, ?), "
                "access_count_since_last_update = access_count_since_last_update + 1 "
                "WHERE key = ?;", -1, &stmt, nullptr) != SQLITE_OK)
            return false;
        bool ok = true;
        for (auto it = uses.begin(); ok && it != uses.end(); ++it)
        {
            sqlite3_bind_int64(stmt, 1, static_cast<sqlite3_int64>(it->second));
            sqlite3_bind_text(stmt, 2, it->first.data(), static_cast<int>(it->first.size()),
                              SQLITE_STATIC);
            ok = sqlite3_step(stmt) == SQLITE_DONE;
            sqlite3_reset(stmt);
        }
        sqlite3_finalize(stmt);
        return ok;
    }

    // A busy DB keeps the uses for the next tick.
    void _bg_flush_uses(sqlite3* bg_db)
        requires (has_eviction)
    {
        auto uses = WithEviction::_take_uses();
        if (uses.empty())
            return;
        if (sqlite3_exec(bg_db, "BEGIN IMMEDIATE;", nullptr, nullptr, nullptr) == SQLITE_OK)
        {
            if (_write_uses(bg_db, uses)
                && sqlite3_exec(bg_db, "COMMIT;", nullptr, nullptr, nullptr) == SQLITE_OK)
                return;
            sqlite3_exec(bg_db, "ROLLBACK;", nullptr, nullptr, nullptr);
        }
        WithEviction::_restore_uses(uses);
    }

    // Rows deleted per write transaction by an eviction: one transaction per row
    // costs twice as much, one for everything makes other writers wait for it.
    static constexpr std::size_t _evict_batch = 1000;

    // Deletes least-recently-used rows until the values fit `target` bytes, at
    // most _evict_batch of them. Returns how many, or nullopt on a SQLite error.
    // Caller owns the write transaction, so no row can be used or replaced
    // between its selection and its deletion. Files are queued in trash by the
    // cache_trash_delete trigger.
    static std::optional<std::size_t> _delete_lru(sqlite3* conn, std::size_t target)
        requires (has_eviction)
    {
        CompiledStatement size_stmt { "SELECT value FROM meta WHERE key = 'size';" };
        CompiledStatement lru_stmt { "SELECT key, size FROM cache ORDER BY last_use ASC LIMIT ?;" };
        CompiledStatement delete_stmt { "DELETE FROM cache WHERE key = ?;" };
        try
        {
            for (auto* stmt : { &size_stmt, &lru_stmt, &delete_stmt })
                stmt->compile(conn);
        }
        catch (const std::runtime_error&)
        {
            return std::nullopt;
        }
        if (sqlite3_step(size_stmt.get()) != SQLITE_ROW)
            return std::nullopt;
        auto current_size = sql_get<std::size_t>(size_stmt.get(), 0);

        std::vector<std::string> keys;
        sql_bind(lru_stmt.get(), 1, _evict_batch);
        while (current_size > target && sqlite3_step(lru_stmt.get()) == SQLITE_ROW)
        {
            keys.push_back(sql_column_string(lru_stmt.get(), 0));
            current_size -= std::min(current_size, sql_get<std::size_t>(lru_stmt.get(), 1));
        }
        sqlite3_reset(lru_stmt.get());

        for (const auto& key : keys)
        {
            sql_bind(delete_stmt.get(), 1, key);
            if (sqlite3_step(delete_stmt.get()) != SQLITE_DONE)
                return std::nullopt;
            sqlite3_reset(delete_stmt.get());
        }
        return keys.size();
    }

    static constexpr std::size_t _evict_target(std::size_t max_size) { return max_size * 9 / 10; }

    // Gives up on a busy database (the next tick retries) and when the store
    // closes, so close() never waits for a long eviction.
    void _bg_evict_lru(sqlite3* bg_db)
        requires (has_eviction)
    {
        const std::size_t limit = max_size.load(std::memory_order_relaxed);
        if (limit == 0 || _bg_stored_size(bg_db) <= limit)
            return;
        while (!_stop_checkpoint.load(std::memory_order_relaxed))
        {
            if (sqlite3_exec(bg_db, "BEGIN IMMEDIATE;", nullptr, nullptr, nullptr) != SQLITE_OK)
                return;
            const auto deleted = _delete_lru(bg_db, _evict_target(limit));
            if (!deleted
                || sqlite3_exec(bg_db, "COMMIT;", nullptr, nullptr, nullptr) != SQLITE_OK)
            {
                sqlite3_exec(bg_db, "ROLLBACK;", nullptr, nullptr, nullptr);
                return;
            }
            if (*deleted < _evict_batch)
                return;
        }
    }

    static std::size_t _bg_stored_size(sqlite3* bg_db)
    {
        std::size_t size = 0;
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(bg_db, "SELECT value FROM meta WHERE key = 'size';", -1, &stmt,
                               nullptr) == SQLITE_OK
            && sqlite3_step(stmt) == SQLITE_ROW)
            size = static_cast<std::size_t>(sqlite3_column_int64(stmt, 0));
        sqlite3_finalize(stmt);
        return size;
    }

    void _bg_evict([[maybe_unused]] sqlite3* bg_db)
    {
        if constexpr (has_expiration)
            sqlite3_exec(bg_db, _DELETE_EXPIRED_SQL, nullptr, nullptr, nullptr);
        if constexpr (has_eviction)
            _bg_evict_lru(bg_db);
    }

    void _checkpoint_loop()
    {
        auto db_path = (cache_path / db_fname).string();
        sqlite3* cp_db = nullptr;

        while (!_stop_checkpoint.load(std::memory_order_relaxed))
        {
            if (sqlite3_open_v2(db_path.c_str(), &cp_db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_NOMUTEX,
                                nullptr)
                == SQLITE_OK)
                break;
            if (cp_db)
            {
                sqlite3_close(cp_db);
                cp_db = nullptr;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }

        if (!cp_db)
            return;

        // A connection that has never read the DB has no WAL handle, and
        // sqlite3_wal_checkpoint_v2 on it is a silent no-op returning
        // SQLITE_OK (with *pnLog left at -1).
        sqlite3_exec(cp_db, "SELECT count(*) FROM sqlite_master;", nullptr, nullptr, nullptr);

        // _bg_evict's DELETEs contend with the writer's BEGIN EXCLUSIVE; a
        // short bounded wait avoids an immediate SQLITE_BUSY (which would
        // otherwise leave the row in place while we go on to unlink its
        // file). Never applies to the writer's own connection/path.
        BusyWait busy;
        busy.install(cp_db, 250);
        _CheckpointState checkpoints { busy };
        _set_commit_syncs(cp_db);
        sqlite3_wal_autocheckpoint(cp_db, 0); // it would not sync: _checkpoint() does

        bool trash_backlog = false;
        while (!_stop_checkpoint.load(std::memory_order_relaxed))
        {
            std::unique_lock lock(_checkpoint_mutex);
            if (!trash_backlog)
                _checkpoint_cv.wait_for(lock, std::chrono::seconds(1));
            if (_stop_checkpoint.load(std::memory_order_relaxed))
                break;
            _checkpoint(cp_db, checkpoints);
            if constexpr (has_eviction)
                _bg_flush_uses(cp_db);
            if constexpr (has_expiration || has_eviction)
                _bg_evict(cp_db);
            trash_backlog = _drain_trash(cp_db);
        }

        // Final drain so a short-lived process doesn't leave past-grace trash
        // behind; still-in-grace entries are left for the next open's thread.
        _drain_trash(cp_db);
        _checkpoint(cp_db, checkpoints);
        sqlite3_close(cp_db);
    }

    // --- DbGuard ---

    struct DbGuard
    {
        Database& ref;
        std::unique_lock<_Mutex> lock;
        Database* operator->() { return &ref; }
        Database& operator*() { return ref; }
    };

    // Raw access, no open-state check: used only by close()/opened(), which
    // must work correctly regardless of whether the store is already closed.
    DbGuard _raw_db() const { return { _db, std::unique_lock(_mtx) }; }

    // Every data operation goes through this. Using the store after close()
    // must fail loudly instead of silently returning empty/None results.
    DbGuard db() const
    {
        DbGuard g { _db, _wait_for_store() };
        if (!g->opened())
            throw std::runtime_error("sciqlop_cache: operation on a closed store");
        if constexpr (_disposable)
            if (_db.suspect() && _txn_depth == 0)
                const_cast<_Store*>(this)->_repair_open_database();
        return g;
    }

    // Waits for the transactions of other threads, as long as for those of other
    // processes, but at least a second: with a tiny timeout, two threads using the
    // store at the same moment must not fail.
    std::unique_lock<_Mutex> _wait_for_store() const
    {
        std::unique_lock lock(_mtx, std::try_to_lock);
        if (!lock && !lock.try_lock_for(std::chrono::milliseconds(std::max(_busy_timeout_ms, 1000))))
            throw busy_error("sciqlop_cache: another thread keeps this store in a transaction");
        return lock;
    }

    void _end_txn_files(bool committed) noexcept
    {
        if (!committed)
            for (const auto& file : _txn_files)
                storage->remove(file);
        _txn_files.clear();
    }

    // RAII helper for internal C++ paths that need an EXCLUSIVE transaction.
    // At depth 0 it issues a real BEGIN EXCLUSIVE; at depth>0 it's a logical
    // no-op (the surrounding outermost txn is the boundary). commit() and
    // rollback() only hit SQLite at the outermost level. Always constructed
    // under _mtx (callers hold the DbGuard).
    struct _NestedTxn
    {
        _Store& store;
        std::optional<Transaction> txn;
        bool finished = false;
        bool outermost;

        // exclusive=false is a deferred BEGIN: a read snapshot that doesn't
        // block writers (WAL), used by get_many() and check().
        explicit _NestedTxn(_Store& s, bool exclusive = true)
            : store(s), outermost(s._txn_depth == 0)
        {
            if (outermost)
                txn.emplace(s._db.get(), exclusive);
            ++store._txn_depth;
        }
        _NestedTxn(const _NestedTxn&) = delete;
        _NestedTxn& operator=(const _NestedTxn&) = delete;
        ~_NestedTxn() { rollback(); }
        // A failed COMMIT throws before anything is marked finished, so the
        // destructor rolls back.
        void commit()
        {
            if (finished) return;
            if (outermost)
                txn->commit();
            _finish(true);
        }
        void rollback() noexcept
        {
            if (finished) return;
            if (outermost)
                (void)txn->rollback();
            _finish(false);
        }

    private:
        void _finish(bool committed) noexcept
        {
            finished = true;
            if (store._txn_depth > 0) --store._txn_depth;
            if (outermost)
                store._end_txn_files(committed);
        }
    };

public:
    // Snapshot iterator: pulls all keys into memory under the store mutex at
    // construction, then iterates lock-free. Trade-off: O(N) memory at start,
    // but no lock contention for other threads while the user iterates.
    // Snapshot semantics: keys added after iter starts are not seen — same as
    // calling keys() then iterating the returned vector.
    class KeyCursor
    {
        std::vector<std::string> _keys;
        std::size_t _pos = 0;

    public:
        KeyCursor(_Mutex& mtx, sqlite3* db, const std::string& sql)
        {
            std::lock_guard lk { mtx };
            sqlite3_stmt* stmt = nullptr;
            int rc = sqlite3_prepare_v2(db, sql.c_str(), -1, &stmt, nullptr);
            if (rc != SQLITE_OK)
                throw_sqlite_error(db, rc, std::string("Failed to prepare key iterator: ") + sqlite3_errmsg(db));
            while ((rc = sqlite3_step(stmt)) == SQLITE_ROW)
                _keys.push_back(sql_column_string(stmt, 0));
            sqlite3_finalize(stmt);
            if (rc != SQLITE_DONE)
                throw_sqlite_error(db, rc, std::string("Failed to list the keys: ") + sqlite3_errmsg(db));
        }

        KeyCursor(const KeyCursor&) = delete;
        KeyCursor& operator=(const KeyCursor&) = delete;
        KeyCursor(KeyCursor&&) noexcept = default;

        std::optional<std::string> next()
        {
            if (_pos >= _keys.size()) return std::nullopt;
            return std::move(_keys[_pos++]);
        }
    };

    // User-facing transaction guard. Reentrant: nested same-thread
    // begin_user_transaction() is allowed (depth-counted); only the
    // outermost level issues a real SQLite BEGIN/COMMIT. Inner commit()
    // appears to succeed but is logically owned by the outer scope (an
    // outer rollback discards inner work — same semantics as diskcache,
    // which uses an RLock + depth, not real savepoints).
    class TransactionGuard
    {
        _Store& _store;
        std::unique_lock<_Mutex> _lock;
        std::optional<Transaction> _txn;
        bool _finished = false;
        bool _outermost;
        _sq_pid_t _pid;
        bool _committed = false;

    public:
        TransactionGuard(_Store& store)
            : _store(store)
            , _lock(store._wait_for_store())
            , _outermost(store._txn_depth == 0)
            , _pid(store._owner_pid)
        {
            // Transaction(nullptr) is a silent no-op, so without this check a
            // closed store would enter the `with` block instead of raising:
            // the first data op inside still raises via db(), but only then.
            if (!store.opened())
                throw std::runtime_error("sciqlop_cache: operation on a closed store");
            if (_outermost)
            {
                (void)store.db(); // starts a damaged store again
                _txn.emplace(store._db.get(), true);
                ++store._txn_serial;
            }
            ++store._txn_depth;
        }

        TransactionGuard(const TransactionGuard&) = delete;
        TransactionGuard& operator=(const TransactionGuard&) = delete;
        TransactionGuard(TransactionGuard&& other) noexcept
            : _store(other._store)
            , _lock(std::move(other._lock))
            , _txn(std::move(other._txn))
            , _finished(other._finished)
            , _outermost(other._outermost)
            , _pid(other._pid)
            , _committed(other._committed)
        {
            other._finished = true;
        }

        ~TransactionGuard()
        {
            if (!_finished)
                rollback();
        }

        bool commit()
        {
            _committed = true;
            return _end([](Transaction& txn) { return txn.commit(); });
        }

        bool rollback() { return _end([](Transaction& txn) { return txn.rollback(); }); }

    private:
        // Releases the store here, not in the destructor: a Python guard is
        // destroyed by the GC, which on PyPy runs later and on any thread, so
        // other transactions waited for it (and unlocking from another thread
        // is undefined). The SQLite transaction is destroyed first, still under
        // the lock, so a failed COMMIT is rolled back before anyone else writes.
        // simplify: a guard dropped without commit()/rollback() still ends in
        // the destructor; a `with` block always calls one of them.
        template <typename End>
        bool _end(End&& end)
        {
            if (_finished) return false;
            _finished = true;
            if (_pid != _store._owner_pid)
                return _leave_to_parent();
            if (_store._txn_depth > 0) --_store._txn_depth;
            std::unique_lock<_Mutex> held = std::move(_lock);
            if (!_store._db.opened())
                return _end_after_close();
            if (!(_outermost && _txn)) return true;
            try
            {
                const bool ok = end(*_txn);
                _txn.reset();
                _store._end_txn_files(_committed);
                return ok;
            }
            catch (...)
            {
                _txn.reset();
                _store._end_txn_files(false);
                throw;
            }
        }

        // In a forked child: the transaction, its connection and the locked
        // mutex belong to the parent, and _fork_child() replaced this copy's.
        bool _leave_to_parent()
        {
            _lock.release();
            if (_txn) _txn->abandon();
            return false;
        }

        // close() inside the transaction rolled it back.
        bool _end_after_close()
        {
            if (_txn) _txn->abandon();
            if (_committed)
                throw std::runtime_error("sciqlop_cache: operation on a closed store");
            return false;
        }
    };

private:

    // --- Bind helpers for policy-aware INSERT/REPLACE ---

    void _bind_core_and_policies(sqlite3_stmt* stmt, const std::string& col1,
                                 const Bytes auto& col2, std::size_t sz,
                                 [[maybe_unused]] std::optional<double> abs_exp,
                                 [[maybe_unused]] std::size_t seq,
                                 [[maybe_unused]] const std::optional<std::string>& tag) const
    {
        int i = 1;
        sql_bind(stmt, i++, col1);
        sql_bind(stmt, i++, col2);
        sql_bind(stmt, i++, sz);
        if constexpr (has_expiration) sql_bind(stmt, i++, abs_exp);
        if constexpr (has_eviction) sql_bind(stmt, i++, seq);
        if constexpr (has_tags) sql_bind(stmt, i++, tag);
    }

    void _bind_core_and_policies(sqlite3_stmt* stmt, const std::string& col1,
                                 const std::string& col2, std::size_t sz,
                                 [[maybe_unused]] std::optional<double> abs_exp,
                                 [[maybe_unused]] std::size_t seq,
                                 [[maybe_unused]] const std::optional<std::string>& tag) const
    {
        int i = 1;
        sql_bind(stmt, i++, col1);
        sql_bind(stmt, i++, col2);
        sql_bind(stmt, i++, sz);
        if constexpr (has_expiration) sql_bind(stmt, i++, abs_exp);
        if constexpr (has_eviction) sql_bind(stmt, i++, seq);
        if constexpr (has_tags) sql_bind(stmt, i++, tag);
    }

    // --- deferred file deletion (trash) ---

    // Grace period before a displaced file is really unlinked. A reader's
    // exposure window (row read → mmap open) is microseconds; 5 s gives a
    // >10^5 margin while keeping displaced files from lingering on disk.
    static constexpr int _trash_grace_secs = 5;

    static std::vector<std::string> _due_trash(sqlite3* conn, int limit)
    {
        static const std::string sql
            = "SELECT path FROM trash WHERE ts <= unixepoch('now') - "
            + std::to_string(_trash_grace_secs) + " LIMIT ?;";
        std::vector<std::string> paths;
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(conn, sql.c_str(), -1, &stmt, nullptr) == SQLITE_OK)
        {
            sqlite3_bind_int(stmt, 1, limit);
            while (sqlite3_step(stmt) == SQLITE_ROW)
                paths.push_back(sql_column_string(stmt, 0));
        }
        sqlite3_finalize(stmt);
        return paths;
    }

    static void _exec_per_path(sqlite3* conn, const char* sql,
                               const std::vector<std::string>& paths)
    {
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(conn, sql, -1, &stmt, nullptr) != SQLITE_OK)
            return;
        for (const auto& p : paths)
        {
            sqlite3_bind_text(stmt, 1, p.data(), static_cast<int>(p.size()), SQLITE_TRANSIENT);
            sqlite3_step(stmt);
            sqlite3_reset(stmt);
        }
        sqlite3_finalize(stmt);
    }

    // One short write transaction: drop the rows of removed files, and give
    // the ones that couldn't be removed (Windows: a live Buffer maps it) a
    // fresh timestamp so they are retried after another grace period.
    // Returns the SQLite result; on failure the rows stay and a later pass
    // sees their files already gone.
    static int _forget_trash(sqlite3* conn, const std::vector<std::string>& gone,
                             const std::vector<std::string>& stuck)
    {
        if (int rc = sqlite3_exec(conn, "BEGIN IMMEDIATE;", nullptr, nullptr, nullptr);
            rc != SQLITE_OK)
            return rc;
        _exec_per_path(conn, "DELETE FROM trash WHERE path = ?;", gone);
        _exec_per_path(conn, "UPDATE trash SET ts = unixepoch('now') WHERE path = ?;", stuck);
        int rc = sqlite3_exec(conn, "COMMIT;", nullptr, nullptr, nullptr);
        if (rc != SQLITE_OK)
            sqlite3_exec(conn, "ROLLBACK;", nullptr, nullptr, nullptr);
        return rc;
    }

    // Issue #31: files are unlinked with no lock held, so a busy writer can't
    // starve the drain. Safe because a due file has had no row for at least
    // the grace period, and its trash row is dropped only after the unlink:
    // while the file exists, set() can't take its name (exclusive create).
    // Two processes unlinking the same file is harmless (the second one sees
    // it gone). Runs on the bg connection, never takes _mtx.
    // simplify: one known race, accepted. Two drains read the same due path;
    // the first unlinks it and drops its row; a set() then draws that exact
    // name (uuid + pid, ~1e-36) and writes a live file; the slow second drain
    // unlinks it. Closing it means claiming rows before unlinking (DELETE in
    // one txn, unlink, re-queue the failures), which leaks the file if the
    // process dies in between; unlink-then-drop never loses track of a file.
    // One pass is capped at ~0.5 s so close() and the checkpoint stay
    // responsive. Returns true when it stopped with due entries left (or rows
    // it couldn't drop yet), so the bg loop runs the next pass at once
    // instead of after a 1 s tick.
    bool _drain_trash(sqlite3* bg_db)
    {
        constexpr int batch = 4096;
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(500);
        while (std::chrono::steady_clock::now() < deadline)
        {
            auto due = _due_trash(bg_db, batch);
            if (due.empty())
                return false;
            const auto due_count = due.size();
            const auto [gone, stuck] = _remove_files(std::move(due));
            // A lost lock retries within the pass: these files are already
            // gone, so the retry only re-reads their rows, and each attempt
            // waits in the busy handler first. Any other failure (read-only
            // or full disk) fails fast, so it waits for the next tick.
            const int rc = _forget_trash(bg_db, gone, stuck);
            const bool drained = rc == SQLITE_OK && due_count < batch;
            const bool hard_failure = rc != SQLITE_OK && (rc & 0xff) != SQLITE_BUSY;
            if (drained || hard_failure)
                return false;
        }
        return true;
    }

    // --- set/add implementation ---

    // A write whose step fails must not be followed by a successful commit:
    // SQLite may undo just that statement and keep the transaction open, so
    // the caller would report success for a value that was never stored.
    inline void _step_write(const BindedCompiledStatement& binded)
    {
        if (!db()->step(binded))
            throw std::runtime_error("SQLite write rejected by a constraint");
    }

    // A value file no committed row references yet: removed unless kept.
    // Declare it before the transaction, so the rollback comes first.
    struct _PendingFile
    {
        Storage& storage;
        std::filesystem::path path {};

        explicit _PendingFile(Storage& s) : storage(s) { }
        _PendingFile(const _PendingFile&) = delete;
        _PendingFile& operator=(const _PendingFile&) = delete;
        ~_PendingFile()
        {
            if (!path.empty())
                storage.remove(path);
        }
        void keep() { path.clear(); }
    };

    // Before the store is locked: other threads and processes must not wait for
    // the disk (a 20 KB value on a saturated one kept them out for its whole
    // write). Inside a transaction the store is locked already.
    void _write_before_locking(_PendingFile& file, const Payload auto& value)
    {
        if (file.path.empty())
            file.path = storage->store(value, [this] {
                auto db = this->db();
                return storage->generate_random_filename();
            });
    }

    // Under the write lock. check(fix=True) may have taken a file written long
    // before its row for an orphan; it deletes under this same lock.
    void _write_again_if_deleted(_PendingFile& file, const Payload auto& value)
    {
        if (!storage->file_exists(file.path))
            file.path = storage->store(value);
    }

    // The row is written: from here the file follows the transaction.
    void _commit_with_file(_NestedTxn& txn, _PendingFile& file)
    {
        if (!txn.outermost)
            _txn_files.push_back(file.path);
        txn.commit();
        file.keep();
    }

    std::size_t _new_access_seq()
    {
        if constexpr (has_eviction)
            return WithEviction::_next_seq();
        return 0;
    }

    [[nodiscard]] bool _fits_in_a_blob(const auto& value) const
    {
        return std::size(value) <= _file_size_threshold.load(std::memory_order_relaxed);
    }

    // `keep_meta`: an existing row keeps its expiry and tag (overwrite_value()).
    inline bool _set_impl(const std::string& key, const Payload auto& value,
                          std::optional<double> expires_secs,
                          const std::optional<std::string>& tag = std::nullopt,
                          bool keep_meta = false)
    {
        _PendingFile file { *storage };
        return _set_impl(key, value, expires_secs, tag, keep_meta, file);
    }

    // `file` may already hold the value, see _set_many_impl().
    inline bool _set_impl(const std::string& key, const Payload auto& value,
                          std::optional<double> expires_secs,
                          const std::optional<std::string>& tag, bool keep_meta,
                          _PendingFile& file)
    {
        // A blob is bound as one contiguous SQLite value.
        if (_fits_in_a_blob(value))
        {
            if constexpr (Bytes<decltype(value)>)
                return _set_blob(key, value, expires_secs, tag, keep_meta);
            else
                return _set_blob(key, value.flatten(), expires_secs, tag, keep_meta);
        }

        _write_before_locking(file, value);
        auto db = this->db();
        _NestedTxn txn(*this);
        _write_again_if_deleted(file, value);
        const auto path_str = file.path.generic_string();
        auto binded = (keep_meta ? OVERWRITE_PATH_STMT : REPLACE_PATH_STMT).bind_all();
        _bind_core_and_policies(binded.get(), key, path_str, std::size(value),
                                _abs_expire(expires_secs), _new_access_seq(), tag);
        _step_write(binded);
        _commit_with_file(txn, file);
        return true;
    }

    inline bool _set_blob(const std::string& key, const Bytes auto& value,
                          std::optional<double> expires_secs,
                          const std::optional<std::string>& tag, bool keep_meta)
    {
        auto db = this->db();
        // A displaced file (old row was file-backed) is queued in trash by the
        // cache_trash_update trigger, atomically with the upsert. BEGIN
        // EXCLUSIVE still matters: it is where a locked DB surfaces as Timeout.
        _NestedTxn txn(*this);
        auto binded = (keep_meta ? OVERWRITE_VALUE_STMT : REPLACE_VALUE_STMT).bind_all();
        _bind_core_and_policies(binded.get(), key, value, std::size(value),
                                _abs_expire(expires_secs), _new_access_seq(), tag);
        _step_write(binded);
        txn.commit();
        return true;
    }

    // Items are (key, value) pairs; a value is a Payload or anything with
    // visit(fn) handing one to fn (the bindings' Python payload).
    void _set_many_impl(const auto& items, std::optional<double> expires_secs,
                        const std::optional<std::string>& tag)
    {
        const auto with_payload = [](const auto& value, auto&& f) {
            if constexpr (Payload<std::remove_cvref_t<decltype(value)>>)
                f(value);
            else
                value.visit(f);
        };
        std::deque<_PendingFile> files;
        for (const auto& [key, value] : items)
            with_payload(value, [&](const auto& data) {
                auto& file = files.emplace_back(*storage);
                if (!_fits_in_a_blob(data))
                    _write_before_locking(file, data);
            });
        auto db = this->db();
        _NestedTxn txn(*this);
        auto file = files.begin();
        for (const auto& [key, value] : items)
            with_payload(value, [&](const auto& data) {
                _set_impl(key, data, expires_secs, tag, false, *file++);
            });
        txn.commit();
    }

    inline bool _add_impl(const std::string& key, const Payload auto& value,
                          std::optional<double> expires_secs,
                          const std::optional<std::string>& tag = std::nullopt)
    {
        if (_fits_in_a_blob(value))
        {
            if constexpr (Bytes<decltype(value)>)
                return _add_blob(key, value, expires_secs, tag);
            else
                return _add_blob(key, value.flatten(), expires_secs, tag);
        }

        if (exists(key))
            return false; // don't write a file just to delete it
        _PendingFile file { *storage };
        _write_before_locking(file, value);
        auto db = this->db();
        _NestedTxn txn(*this);
        _write_again_if_deleted(file, value);
        const auto path_str = file.path.generic_string();
        auto binded = INSERT_PATH_STMT.bind_all();
        _bind_core_and_policies(binded.get(), key, path_str, std::size(value),
                                _abs_expire(expires_secs), _new_access_seq(), tag);
        _step_write(binded);
        if (sqlite3_changes(db->get()) == 0)
        {
            txn.commit(); // another thread or process added it meanwhile
            return false;
        }
        _commit_with_file(txn, file);
        return true;
    }

    inline bool _add_blob(const std::string& key, const Bytes auto& value,
                          std::optional<double> expires_secs, const std::optional<std::string>& tag)
    {
        auto db = this->db();
        auto binded = INSERT_VALUE_STMT.bind_all();
        _bind_core_and_policies(binded.get(), key, value, std::size(value),
                                _abs_expire(expires_secs), _new_access_seq(), tag);
        _step_write(binded);
        return sqlite3_changes(db->get()) > 0;
    }

    static std::optional<double> _abs_expire([[maybe_unused]] std::optional<double> offset_secs)
    {
        if constexpr (has_expiration)
            if (offset_secs)
            {
                // Cut to the clock's resolution: 1 us must not last until the next ms.
                const double expire = sqlite_unix_now() + std::floor(*offset_secs * 1000) / 1000;
                // Long lifetimes end on a whole second: refreshing an entry
                // several times a second then leaves its row in the expiry
                // index alone (touch() 16.7 -> 10.6 us).
                return *offset_secs < 60 ? expire : std::ceil(expire);
            }
        return std::nullopt;
    }

    static std::optional<double> _seconds(DurationConcept auto duration)
    {
        return std::chrono::duration_cast<std::chrono::duration<double>>(duration).count();
    }

    inline bool _touch(const std::string& key, std::optional<double> expire_secs)
    {
        auto db = this->db();
        if (!db->exec(TOUCH_STMT, _abs_expire(expire_secs), key))
            return false;
        return sqlite3_changes(db->get()) > 0;
    }

public:
    static constexpr std::string_view db_fname = "sciqlop-cache.db";

    explicit _Store(const std::filesystem::path& cache_path = ".cache/",
                    size_t max_size = 0, int busy_timeout_ms = 600'000)
            : cache_path(cache_path)
            , max_size(max_size)
            , storage(std::make_unique<Storage>(cache_path))
            , _owner_pid(_sq_getpid())
    {
        _busy_timeout_ms = busy_timeout_ms;
        // Registered but locked until it is open: a fork waits for it. The child
        // would otherwise inherit SQLite in the middle of an operation.
        std::lock_guard<_Mutex> g(_mtx);
        _register_fork_aware(this);
        try
        {
            _init_db();
            _start_checkpoint_thread();
        }
        catch (...)
        {
            _unregister_fork_aware(this);
            throw;
        }
    }

    ~_Store()
    {
        if (_sq_getpid() != _owner_pid)
        {
            _unregister_fork_aware(this);
            if (_checkpoint_thread.joinable())
                (void)new std::thread(std::move(_checkpoint_thread));
            return;
        }
        // A forking thread may own the mutex until its fork is done. Then a fork
        // waits for this destructor, which leaves the registry last.
        if (!_mtx.try_lock())
            wait_without_host_lock([this] { _mtx.lock(); });
        std::lock_guard<_Mutex> g(_mtx, std::adopt_lock);
        // Or this is the forking thread: resume_after_fork() must not see us.
        for (auto n = std::erase(_fork_held(), static_cast<_ForkAware*>(this)); n > 0; --n)
            _mtx.unlock();
        try { close(); } catch (...) {}
        _unregister_fork_aware(this);
    }

    [[nodiscard]] inline bool opened() const { return _raw_db()->opened(); }

    // Reentrant on the same thread: the TransactionGuard constructor takes
    // _mtx (recursive_mutex re-entry on same thread). Cross-thread callers
    // serialize on _mtx and become outermost in turn.
    TransactionGuard begin_user_transaction()
    {
        return TransactionGuard(*this);
    }

    // Full graceful shutdown: stop the background checkpoint/eviction thread
    // (it holds its own SQLite connection, independent of _db) before closing
    // the writer connection, same order the destructor uses. Idempotent:
    // _stop_checkpoint_thread() is a no-op once already stopped, and
    // Database::close() is a no-op once _db is already closed.
    // Also drops the mmap LRU cache, same as clear() does — on Windows a
    // file can't be removed while still mapped, so leaving it behind would
    // let a post-close() `shutil.rmtree()` of the cache directory silently
    // fail on any file-backed value that had been read.
    // Pending reads are written here, not by the exiting checkpoint thread: a
    // close() right after open can stop it before it has a connection.
    // Locked first: a fork stops and restarts that thread too. The checkpoint
    // thread never takes _mtx, so waiting for it here is safe.
    inline bool close()
    {
        auto g = _raw_db();
        _stop_checkpoint_thread();
        if constexpr (has_eviction)
        {
            // Not if it would start a damaged store again: nobody will use it.
            if (opened() && !_db.suspect())
                _flush_uses();
        }
        storage->clear_mmap_cache();
        const bool finalized = _finalize_statements();
        // Closing the last connection checkpoints: that must sync.
        if constexpr (_disposable)
            if (opened())
                sqlite3_exec(_db.get(), "PRAGMA synchronous=NORMAL;", nullptr, nullptr, nullptr);
        const bool closed = g->close();
        if (_txn_depth > 0) // closed inside a transact(): SQLite rolled it back
            _end_txn_files(false);
        return finalized && closed;
    }

    [[nodiscard]] inline std::filesystem::path path() { return cache_path; }

    [[nodiscard]] inline std::size_t mmap_cache_size() const { return storage->mmap_cache_size(); }

    [[nodiscard]] inline size_t max_cache_size()
        requires (has_eviction)
    { return max_size; }

    inline void set_max_cache_size(size_t value)
        requires (has_eviction)
    { max_size = value; }

    [[nodiscard]] inline std::size_t file_size_threshold() const
    {
        return _file_size_threshold.load(std::memory_order_relaxed);
    }

    // Applies to the values this handle writes from now on. Existing rows keep
    // their storage: each row says whether it holds a blob or a file path.
    inline void set_file_size_threshold(std::size_t bytes)
    {
        _file_size_threshold.store(bytes, std::memory_order_relaxed);
    }

    [[nodiscard]] inline std::size_t count()
    {
        // The maintained counter can briefly include entries that are
        // already expired but not yet evicted — the background thread
        // sweeps those every ~1 s. Same semantics as Python diskcache's
        // len(), and O(1) instead of the full-table scan a WHERE-filtered
        // COUNT(*) would need.
        if (auto r = db()->template exec<std::size_t>(META_COUNT_STMT))
            return *r;
        return 0;
    }

    [[nodiscard]] inline size_t size()
    {
        if (auto r = db()->template exec<std::size_t>(META_SIZE_STMT))
            return *r;
        return 0;
    }

    // O(1): page_count*page_size for the DB file, plus the trigger-maintained
    // 'file_size' counter for on-disk values. Counts live values only — a
    // file on disk with no matching row (orphaned, e.g. after a crash mid-
    // write) contributes nothing here; check() reports those separately.
    [[nodiscard]] inline size_t volume()
    {
        auto g = db();
        std::size_t db_size = 0;
        if (auto pc = g->template exec<std::size_t>("PRAGMA page_count;"))
            if (auto ps = g->template exec<std::size_t>("PRAGMA page_size;"))
                db_size = *pc * *ps;
        std::size_t file_size = 0;
        if (auto fs = g->template exec<std::size_t>(META_FILE_SIZE_STMT))
            file_size = *fs;
        return db_size + file_size;
    }

    [[nodiscard]] inline std::vector<std::string> keys()
    {
        if (auto r = db()->template exec<std::vector<std::string>>(KEYS_STMT))
            return *r;
        return {};
    }

    [[nodiscard]] inline KeyCursor iterkeys()
    {
        auto sql = std::string("SELECT key FROM cache WHERE 1=1") + _where_valid_scan() + ";";
        auto g = db();
        return KeyCursor(_mtx, g->get(), sql);
    }

    // The first or last key, in the order of keys().
    [[nodiscard]] inline std::optional<std::string> edge_key(bool last)
    {
        return db()->template exec<std::string>(last ? LAST_KEY_STMT : FIRST_KEY_STMT);
    }

    // Identifies the user transaction this thread is in, 0 outside of one.
    // Waits for the transaction of another thread.
    [[nodiscard]] inline std::uint64_t txn_serial()
    {
        auto g = db();
        return _txn_depth > 0 ? _txn_serial : 0;
    }

    [[nodiscard]] inline bool exists(const std::string& key)
    {
        if (auto r = db()->template exec<bool>(EXISTS_STMT, key))
            return *r;
        return false;
    }

    // --- set() overloads ---

    inline bool set(const std::string& key, const Payload auto& value)
    {
        return _set_impl(key, value, std::optional<double> {});
    }

    inline bool set(const std::string& key, const Payload auto& value, DurationConcept auto expire)
        requires (has_expiration)
    {
        return _set_impl(key, value,
            _seconds(expire));
    }

    inline bool set(const std::string& key, const Payload auto& value, const std::string& tag)
        requires (has_tags)
    {
        return _set_impl(key, value, std::optional<double> {}, std::optional<std::string> { tag });
    }

    inline bool set(const std::string& key, const Payload auto& value, DurationConcept auto expire,
                    const std::string& tag)
        requires (has_expiration && has_tags)
    {
        return _set_impl(key, value,
            _seconds(expire),
            std::optional<std::string> { tag });
    }

    // --- set_many(): every item in one write transaction, all or nothing ---
    // Value files written for a batch that fails are removed again: their
    // rows never committed, so no reader saw them.

    void set_many(const auto& items) { _set_many_impl(items, std::nullopt, std::nullopt); }

    void set_many(const auto& items, std::optional<std::chrono::duration<double>> expire,
                  const std::optional<std::string>& tag)
        requires (has_expiration && has_tags)
    {
        _set_many_impl(items, expire ? _seconds(*expire) : std::nullopt, tag);
    }

    // Replaces the value of an existing entry, which keeps its expiry and tag.
    inline bool overwrite_value(const std::string& key, const Payload auto& value)
    {
        return _set_impl(key, value, std::nullopt, std::nullopt, /*keep_meta=*/true);
    }

    // --- get() ---

    using ExpireAndTag = std::tuple<std::optional<double>, std::optional<std::string>>;

    inline std::optional<Buffer> get(const std::string& key) { return _get_impl(key, nullptr); }

    using BufferExpireTag
        = std::tuple<Buffer, std::optional<double>, std::optional<std::string>>;

    // The value with its absolute expiration (epoch seconds) and tag, read together.
    inline std::optional<BufferExpireTag> get_with_meta(const std::string& key)
        requires (has_expiration && has_tags)
    {
        ExpireAndTag meta;
        auto value = _get_impl(key, &meta);
        if (!value)
            return std::nullopt;
        return BufferExpireTag { std::move(*value), std::get<0>(meta), std::move(std::get<1>(meta)) };
    }

private:
    using ValueAndPath = std::tuple<std::vector<char>, std::filesystem::path>;

    std::optional<ValueAndPath> _read_row(DbGuard& db, const std::string& key,
                                          [[maybe_unused]] ExpireAndTag* meta)
    {
        if constexpr (has_expiration && has_tags)
        {
            if (meta)
            {
                auto row = db->template exec<std::vector<char>, std::filesystem::path,
                                             std::optional<double>, std::optional<std::string>>(
                    GET_WITH_META_STMT, key);
                if (!row)
                    return std::nullopt;
                auto& [value, path, expire, tag] = *row;
                *meta = { expire, std::move(tag) };
                return ValueAndPath { std::move(value), std::move(path) };
            }
        }
        return db->template exec<std::vector<char>, std::filesystem::path>(GET_STMT, key);
    }

    Buffer _hit(const std::string& key, Buffer&& value)
    {
        if constexpr (has_stats)
            WithStats::_hits.fetch_add(1, std::memory_order_relaxed);
        if constexpr (has_eviction)
            if (max_size.load(std::memory_order_relaxed) > 0)
                WithEviction::_note_use(key);
        return std::move(value);
    }

    std::optional<Buffer> _get_impl(const std::string& key, ExpireAndTag* meta)
    {
        auto db = this->db();
        // A process overwriting this key can have its old file removed right
        // after we read the row (clear() doesn't wait for the grace period), so
        // re-read the row while its path keeps moving. A few bounded retries
        // instead of a spurious miss for a key that was never deleted.
        std::filesystem::path unloadable;
        for (int attempt = 0; attempt < 5; ++attempt)
        {
            auto row = _read_row(db, key, meta);
            if (!row)
            {
                unloadable.clear();
                break;
            }
            auto& [value, path] = *row;
            if (path.empty())
                return _hit(key, Buffer(std::move(value)));
            if (attempt > 0 && path == unloadable)
                break;
            if (auto result = storage->load(path))
                return _hit(key, std::move(*result));
            unloadable = std::move(path);
        }
        if (!unloadable.empty())
            _handle_unloadable(db, key, unloadable);
        if constexpr (has_stats)
            WithStats::_misses.fetch_add(1, std::memory_order_relaxed);
        return std::nullopt;
    }

    // Only delete the row once the file is confirmed absent from disk. A
    // transient open failure (fd exhaustion, permission error, ...) on a file
    // that is still present must be a soft miss, not row deletion: that turned a
    // fleeting failure into a permanent data loss and orphaned the file.
    // Inside get_many()'s read snapshot the DELETE would have to upgrade it to
    // a write, which fails on a stale snapshot and would abort the whole batch:
    // leave the row, the next get() removes it.
    void _handle_unloadable(DbGuard& db, const std::string& key, const std::filesystem::path& path)
    {
        if (_in_read_snapshot || storage->file_exists(path))
        {
            std::cerr << "Error loading file for key: " << key << ", keeping entry." << std::endl;
            return;
        }
        // Path-aware: another process may have replaced the entry since.
        db->exec("DELETE FROM cache WHERE key = ? AND path = ?;", key, path.generic_string());
        std::cerr << "Error loading file for key: " << key << ", deleting entry." << std::endl;
    }

public:
    // Every value comes from one snapshot: one deferred read transaction,
    // which in WAL mode never blocks writers (unlike transact()'s EXCLUSIVE).
    // Files deleted after the snapshot started stay readable: the trash keeps
    // them for _trash_grace_secs. Inside a user transact() it joins that one.
    [[nodiscard]] std::vector<std::optional<Buffer>> get_many(const std::vector<std::string>& keys)
    {
        auto db = this->db();
        _NestedTxn txn(*this, /*exclusive=*/false);
        const bool was_in_snapshot = std::exchange(_in_read_snapshot, true);
        std::vector<std::optional<Buffer>> values;
        try
        {
            values.reserve(keys.size());
            for (const auto& key : keys)
                values.push_back(get(key));
        }
        catch (...)
        {
            _in_read_snapshot = was_in_snapshot;
            throw;
        }
        _in_read_snapshot = was_in_snapshot;
        txn.commit();
        return values;
    }

    // --- add() overloads ---

    inline bool add(const std::string& key, const Payload auto& value)
    {
        return _add_impl(key, value, std::optional<double> {});
    }

    inline bool add(const std::string& key, const Payload auto& value, DurationConcept auto expire)
        requires (has_expiration)
    {
        return _add_impl(key, value,
            _seconds(expire));
    }

    inline bool add(const std::string& key, const Payload auto& value, const std::string& tag)
        requires (has_tags)
    {
        return _add_impl(key, value, std::optional<double> {}, std::optional<std::string> { tag });
    }

    inline bool add(const std::string& key, const Payload auto& value, DurationConcept auto expire,
                    const std::string& tag)
        requires (has_expiration && has_tags)
    {
        return _add_impl(key, value,
            _seconds(expire),
            std::optional<std::string> { tag });
    }

    // --- del / pop ---

    inline bool del(const std::string& key)
    {
        // The row's file is queued in trash by the cache_trash_delete trigger,
        // in this transaction: an enclosing transact() that rolls back keeps
        // both the row and its file.
        auto db = this->db();
        _NestedTxn txn(*this);
        const bool live = db->template exec<std::size_t>(DELETE_LIVE_STMT, key).value_or(0) != 0;
        txn.commit();
        return live;
    }

    inline std::optional<Buffer> pop(const std::string& key)
    {
        return _pop_impl(key, [this](const auto& k) { return get(k); });
    }

    inline std::optional<BufferExpireTag> pop_with_meta(const std::string& key)
        requires (has_expiration && has_tags)
    {
        return _pop_impl(key, [this](const auto& k) { return get_with_meta(k); });
    }

private:
    // Hold _mtx for the whole op so concurrent threads can't slip a set()
    // between get and del. Wrap in BEGIN EXCLUSIVE so concurrent processes
    // can't either (multi-process safety via SQLite reserved locks). The
    // _NestedTxn handles depth so a containing user transaction folds
    // this in transparently.
    auto _pop_impl(const std::string& key, auto&& read) -> decltype(read(key))
    {
        auto db = this->db();
        _NestedTxn txn(*this);
        auto result = read(key);
        if (result)
            del(key);
        txn.commit();
        return result;
    }

public:
    // --- Expiration-specific ---

    // Mirrors diskcache: only a live (unexpired) entry is touched, so an
    // expired-but-not-yet-evicted row is never resurrected.
    inline bool touch(const std::string& key, DurationConcept auto expire)
        requires (has_expiration)
    {
        return _touch(key, _seconds(expire));
    }

    inline bool touch(const std::string& key)
        requires (has_expiration)
    {
        return _touch(key, std::nullopt);
    }

    // Absolute expiration (epoch seconds) and tag of a live entry; nullopt if
    // the key is missing or expired. Backs diskcache's get(expire_time=, tag=).
    inline std::optional<ExpireAndTag> expire_and_tag(const std::string& key)
        requires (has_expiration && has_tags)
    {
        auto db = this->db();
        return db->template exec<std::optional<double>, std::optional<std::string>>(
            EXPIRE_TAG_STMT, key);
    }

    inline void expire()
        requires (has_expiration)
    {
        this->db()->exec(EVICT_EXPIRED_STMT); // files queued by cache_trash_delete
    }

    // --- Eviction-specific ---

    inline std::size_t evict()
        requires (has_eviction)
    {
        const std::size_t limit = max_size;
        if (limit == 0)
            return 0;

        _flush_uses();
        if constexpr (has_expiration)
            expire();
        if (size() <= limit)
            return 0;

        auto db = this->db();
        std::size_t evicted = 0;
        while (true)
        {
            _NestedTxn txn(*this);
            const auto deleted = _delete_lru(db->get(), _evict_target(limit));
            if (!deleted)
                throw_sqlite_error(db->get(), sqlite3_errcode(db->get()),
                                   std::string("Eviction failed: ") + sqlite3_errmsg(db->get()));
            txn.commit();
            evicted += *deleted;
            if (*deleted < _evict_batch)
                return evicted;
        }
    }

    void _flush_uses()
        requires (has_eviction)
    {
        auto db = this->db();
        if (std::lock_guard lock(WithEviction::_uses_mtx); WithEviction::_pending_uses.empty())
            return;
        _NestedTxn txn(*this);
        auto uses = WithEviction::_take_uses();
        if (!_write_uses(db->get(), uses))
        {
            WithEviction::_restore_uses(uses);
            return;
        }
        txn.commit();
    }

    // --- Tag-specific ---

    [[nodiscard]] inline std::vector<std::string> keys_with_tag(const std::string& tag)
        requires (has_tags)
    {
        if (auto r = db()->template exec<std::vector<std::string>>(KEYS_WITH_TAG_STMT, tag))
            return *r;
        return {};
    }

    inline std::size_t evict_tag(const std::string& tag)
        requires (has_tags)
    {
        // The per-row DELETE triggers keep meta 'size'/'count' correct and
        // queue each file in trash, all in this one statement's transaction.
        auto db = this->db();
        _NestedTxn txn(*this);
        db->exec(EVICT_TAG_STMT, tag);
        auto evicted = static_cast<std::size_t>(sqlite3_changes(db->get()));
        txn.commit();
        return evicted;
    }

    // --- incr / decr ---

    inline int64_t incr(const std::string& key, int64_t delta = 1, int64_t default_value = 0)
    {
        auto db = this->db();
        _NestedTxn txn(*this);

        int64_t current = default_value;
        const auto blob = db->template exec<std::vector<char>>(INCR_GET_STMT, key);
        if (blob && blob->size() == sizeof(int64_t))
            std::memcpy(&current, blob->data(), sizeof(int64_t));

        // A file-backed row is rewritten to a blob below (path = NULL); the
        // cache_trash_update trigger queues its displaced file in trash.
        int64_t new_value = current + delta;
        std::size_t seq = 0;
        if constexpr (has_eviction)
            seq = WithEviction::_next_seq();

        std::array<char, sizeof(int64_t)> buf;
        std::memcpy(buf.data(), &new_value, sizeof(int64_t));
        auto data = std::span<const char>(buf.data(), buf.size());

        // A live row keeps its expiry and tag; a missing or expired one
        // starts over as a fresh entry, as get() would see it.
        if (blob)
        {
            auto binded = INCR_UPDATE_STMT.bind_all();
            int i = 1;
            sql_bind(binded.get(), i++, data);
            sql_bind(binded.get(), i++, sizeof(int64_t));
            if constexpr (has_eviction) sql_bind(binded.get(), i++, seq);
            sql_bind(binded.get(), i++, key);
            _step_write(binded);
        }
        else
        {
            auto binded = REPLACE_VALUE_STMT.bind_all();
            _bind_core_and_policies(binded.get(), key, data, sizeof(int64_t),
                                    std::optional<double> {}, seq, std::optional<std::string> {});
            _step_write(binded);
        }
        txn.commit();
        return new_value;
    }

    inline int64_t decr(const std::string& key, int64_t delta = 1, int64_t default_value = 0)
    {
        return incr(key, -delta, default_value);
    }

    // --- clear ---

    inline void clear()
    {
        auto db = this->db();
        bool outermost = false;
        {
            _NestedTxn txn(*this);
            // The triggers queue every value file in trash.
            (void)db->exec(std::string("DELETE FROM cache;"));
            outermost = txn.outermost;
            txn.commit();
        }
        // Drop every mmap handle BEFORE removing files. On Linux removing an
        // mmap'd file succeeds (the inode lingers), but on Windows the file
        // can't be removed while a mapping exists.
        storage->clear_mmap_cache();
        // Inside a transact() the rows can still come back: the background
        // thread removes the files, if it commits.
        if (!outermost)
            return;
        _empty_trash(db);
        _check_orphaned_files(db, true);
    }

private:
    // Without the grace period. A file that can't be removed (Windows: mapped by
    // a live Buffer) stays queued for the background thread.
    void _empty_trash(DbGuard& db)
    {
        auto paths = db->template exec<std::vector<std::string>>(std::string("SELECT path FROM trash;"));
        if (!paths)
            return;
        auto [gone, stuck] = _remove_files(std::move(*paths));
        _forget_trash(db->get(), gone, stuck);
    }

    std::pair<std::vector<std::string>, std::vector<std::string>> _remove_files(
        std::vector<std::string>&& paths)
    {
        std::vector<std::string> gone, stuck;
        for (auto& p : paths)
            ((storage->remove(p) || !storage->file_exists(p)) ? gone : stuck).push_back(std::move(p));
        return { std::move(gone), std::move(stuck) };
    }

public:
    [[nodiscard]] bool _is_db_file(const std::filesystem::path& p) const
    {
        return p.filename().string().starts_with(std::string(db_fname));
    }

    // --- meta ---

    inline void set_meta(const std::string& key, const std::string& value)
    {
        if (key == "size" || key == "count" || key == "counters_v" || key == "file_size"
            || key == "schema_v" || key == "fanout_shard_count")
            throw std::runtime_error("set_meta: reserved key");
        auto g = db();
        g->exec(SET_META_STMT, key, value);
        if constexpr (_disposable)
            _settings.insert_or_assign(key, value);
    }

    [[nodiscard]] inline std::optional<std::string> get_meta(const std::string& key)
    {
        return db()->template exec<std::string>(GET_META_STMT, key);
    }

    // Records `value` under `key` unless something is; returns what is recorded.
    inline std::string init_meta(const std::string& key, const std::string& value)
    {
        if (auto recorded = get_meta(key))
            return *recorded;
        auto g = db();
        g->exec("INSERT OR IGNORE INTO meta (key, value) VALUES (?, ?);", key, value);
        const auto recorded = get_meta(key).value_or(value);
        if constexpr (_disposable)
            _settings.insert_or_assign(key, recorded);
        return recorded;
    }

    struct CheckResult
    {
        bool ok = true;
        std::size_t orphaned_files = 0;
        std::size_t dangling_rows = 0;
        std::size_t size_mismatches = 0;
        bool counters_consistent = true;
        bool sqlite_integrity_ok = true;

        explicit operator bool() const { return ok; }
    };

    CheckResult check(bool fix = false)
    {
        auto db = this->db();
        CheckResult result;

        result.sqlite_integrity_ok = _check_sqlite_integrity(db);
        result.dangling_rows = _check_dangling_rows(db, fix);
        result.size_mismatches = _check_size_mismatches(db, fix);
        result.orphaned_files = _check_orphaned_files(db, fix);
        result.counters_consistent = _check_counters(db, fix);

        result.ok = result.sqlite_integrity_ok
                 && result.dangling_rows == 0
                 && result.size_mismatches == 0
                 && result.orphaned_files == 0
                 && result.counters_consistent;
        return result;
    }

    // --- Stats (only with WithStats) ---

    struct Stats
    {
        uint64_t hits;
        uint64_t misses;
    };

    Stats stats() const
        requires (has_stats)
    {
        return { WithStats::_hits.load(std::memory_order_relaxed),
                 WithStats::_misses.load(std::memory_order_relaxed) };
    }

    void reset_stats()
        requires (has_stats)
    {
        WithStats::_hits.store(0, std::memory_order_relaxed);
        WithStats::_misses.store(0, std::memory_order_relaxed);
    }

    bool _check_sqlite_integrity(DbGuard& db)
    {
        if (auto r = db->template exec<std::string>("PRAGMA integrity_check;"))
            return *r == "ok";
        return false;
    }

    std::size_t _check_dangling_rows(DbGuard& db, bool fix)
    {
        const auto dangling = _file_rows(db, [this](const _FileRow& row) {
            return !storage->file_exists(row.path);
        });
        // Path-aware: another process may have replaced the entry since.
        if (fix)
            for (const auto& row : dangling)
                db->exec("DELETE FROM cache WHERE key = ? AND path = ?;", row.key, row.path);
        return dangling.size();
    }

    struct _FileRow
    {
        std::string key;
        std::string path;
        std::size_t size;
    };

    // The file-backed rows `wanted` returns true for.
    std::vector<_FileRow> _file_rows(DbGuard& db, auto&& wanted)
    {
        std::vector<_FileRow> rows;
        CompiledStatement stmt { db->get(), "SELECT key, path, size FROM cache WHERE path IS NOT NULL;" };
        while (sqlite3_step(stmt.get()) == SQLITE_ROW)
        {
            _FileRow row { sql_column_string(stmt.get(), 0), sql_column_string(stmt.get(), 1),
                           sql_get<std::size_t>(stmt.get(), 2) };
            if (wanted(row))
                rows.push_back(std::move(row));
        }
        return rows;
    }

    std::optional<std::size_t> _file_size(const std::string& stored_path) const
    {
        std::error_code ec;
        const auto size = std::filesystem::file_size(storage->abs_path(stored_path), ec);
        return ec ? std::nullopt : std::optional<std::size_t> { size };
    }

    // A missing file is a dangling row, counted there.
    std::size_t _check_size_mismatches(DbGuard& db, bool fix)
    {
        const auto mismatches = _file_rows(db, [this](const _FileRow& row) {
            return _file_size(row.path).value_or(row.size) != row.size;
        });
        // UPDATE ... SET size = ... fires cache_size_update, which keeps
        // meta 'size' correct from the (old size, new size) delta.
        if (fix)
            for (const auto& row : mismatches)
                db->exec("UPDATE cache SET size = ? WHERE key = ? AND path = ?;",
                         _file_size(row.path).value_or(row.size), row.key, row.path);
        return mismatches.size();
    }

    // Every file a row or a pending trash entry references. Trash entries are
    // displaced files inside their grace window: unlinking them early would
    // reopen the reader TOCTOU the trash mechanism exists to close — the
    // background drain owns their removal.
    std::unordered_set<std::string> _known_files(DbGuard& db)
    {
        std::unordered_set<std::string> known;
        CompiledStatement stmt { db->get(),
            "SELECT path FROM cache WHERE path IS NOT NULL UNION ALL SELECT path FROM trash;" };
        while (sqlite3_step(stmt.get()) == SQLITE_ROW)
            known.insert(storage->abs_path(sql_column_string(stmt.get(), 0)).lexically_normal().string());
        return known;
    }

    // Big values are written before their row, without the lock
    // (_write_before_locking), so a recent value file may be one of those.
    static bool _maybe_being_stored(const std::filesystem::path& file)
    {
        std::error_code ec;
        const auto written = std::filesystem::last_write_time(file, ec);
        return !ec && Storage::is_value_file_name(file.filename().string())
            && std::filesystem::file_time_type::clock::now() - written < std::chrono::seconds(60);
    }

    std::vector<std::filesystem::path> _unknown_files(const std::unordered_set<std::string>& known) const
    {
        std::vector<std::filesystem::path> unknown;
        std::error_code ec;
        // Folders and files may vanish during the walk: other processes use them.
        for (std::filesystem::recursive_directory_iterator
                 it(cache_path, std::filesystem::directory_options::skip_permission_denied, ec), end;
             !ec && it != end; it.increment(ec))
        {
            std::error_code ignored;
            if (it->is_regular_file(ignored) && !_is_db_file(it->path())
                && !known.contains(it->path().lexically_normal().string())
                && !_maybe_being_stored(it->path()))
                unknown.push_back(it->path());
        }
        return unknown;
    }

    std::size_t _check_orphaned_files(DbGuard& db, bool fix)
    {
        return _remove_orphans(db, _unknown_files(_known_files(db)), fix);
    }

    // Counts them only, without `fix`.
    std::size_t _remove_orphans(DbGuard& db, std::vector<std::filesystem::path> orphans, bool fix)
    {
        if (orphans.empty())
            return 0;
        // Another process may have stored some of these since the rows were
        // read: look again. Before deleting any, under the write lock, so that no
        // row can appear any more.
        _NestedTxn txn(*this, /*exclusive=*/fix);
        const auto known = _known_files(db);
        std::erase_if(orphans, [&](const auto& file) {
            std::error_code ec;
            return known.contains(file.lexically_normal().string()) || !std::filesystem::exists(file, ec);
        });
        if (fix)
            for (const auto& file : orphans)
            {
                std::error_code ignored;
                std::filesystem::remove(file, ignored);
            }
        txn.commit();
        return orphans.size();
    }

    // Cross-checks the trigger-maintained meta counters against a direct
    // recomputation from the cache table. These should always agree — the
    // triggers update meta in the same transaction as the row change — so a
    // mismatch here means something wrote to `cache` without going through
    // the triggers (e.g. manual DB surgery).
    bool _check_counters(DbGuard& db, bool fix)
    {
        // One snapshot for all these queries, or a concurrent writer could make
        // fix=true store an already stale value. Only fixing needs the write lock.
        _NestedTxn txn(*this, /*exclusive=*/fix);

        auto db_size = db->template exec<std::size_t>(
            "SELECT COALESCE(SUM(size), 0) FROM cache;");
        auto db_count = db->template exec<std::size_t>(
            "SELECT COUNT(*) FROM cache;");
        auto db_file_size = db->template exec<std::size_t>(
            "SELECT COALESCE(SUM(size), 0) FROM cache WHERE path IS NOT NULL;");

        if (!db_size || !db_count || !db_file_size)
        {
            txn.rollback();
            return false;
        }

        auto meta_size = db->template exec<std::size_t>(META_SIZE_STMT);
        auto meta_count = db->template exec<std::size_t>(META_COUNT_STMT);
        auto meta_file_size = db->template exec<std::size_t>(META_FILE_SIZE_STMT);

        bool consistent = meta_size && meta_count && meta_file_size
                        && *meta_size == *db_size && *meta_count == *db_count
                        && *meta_file_size == *db_file_size;

        if (!consistent && fix)
        {
            db->exec(SET_META_STMT, std::string("size"), *db_size);
            db->exec(SET_META_STMT, std::string("count"), *db_count);
            db->exec(SET_META_STMT, std::string("file_size"), *db_file_size);
        }

        txn.commit();
        return consistent;
    }
};
