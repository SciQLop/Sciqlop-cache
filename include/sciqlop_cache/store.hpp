#pragma once

#include "database.hpp"
#include "disk_storage.hpp"
#include "policies.hpp"
#include "utils/concepts.hpp"
#include <cpp_utils/io/memory_mapped_file.hpp>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <optional>
#include <span>
#include <sqlite3.h>
#include <atomic>
#include <chrono>
#include <vector>
#include <condition_variable>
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
};

inline std::mutex& _fork_registry_mutex()
{
    static std::mutex m;
    return m;
}

inline std::unordered_set<_ForkAware*>& _fork_registry()
{
    static std::unordered_set<_ForkAware*> set;
    return set;
}

inline void _ensure_atfork_registered()
{
#ifndef _WIN32
    static std::once_flag once;
    std::call_once(once, [] {
        pthread_atfork(
            [] { _fork_registry_mutex().lock();
                 for (auto* s : _fork_registry()) s->_fork_prepare(); },
            [] { for (auto* s : _fork_registry()) s->_fork_parent();
                 _fork_registry_mutex().unlock(); },
            [] { for (auto* s : _fork_registry()) s->_fork_child();
                 _fork_registry_mutex().unlock(); });
    });
#endif
}

inline void _register_fork_aware(_ForkAware* s)
{
    _ensure_atfork_registered();
    std::lock_guard<std::mutex> g(_fork_registry_mutex());
    _fork_registry().insert(s);
}

inline void _unregister_fork_aware(_ForkAware* s)
{
    std::lock_guard<std::mutex> g(_fork_registry_mutex());
    _fork_registry().erase(s);
}

template <typename Storage, typename... Policies>
class _Store : private Policies..., private _ForkAware
{
    static constexpr bool has_expiration = has_policy_v<WithExpiration, Policies...>;
    static constexpr bool has_eviction = has_policy_v<WithEviction, Policies...>;
    static constexpr bool has_tags = has_policy_v<WithTags, Policies...>;
    static constexpr bool has_stats = has_policy_v<WithStats, Policies...>;

    std::filesystem::path cache_path;
    size_t max_size;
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
    mutable std::recursive_mutex _mtx;
    // Depth counter for nested transactions. Only the outermost level
    // (depth 0→1) issues an actual SQLite BEGIN/COMMIT; nested levels are
    // logical no-ops. Always read/written under _mtx.
    std::size_t _txn_depth = 0;
    // True while get_many() reads inside its snapshot. Under _mtx.
    bool _in_read_snapshot = false;

    // --- SQL building helpers (derived from policy fold expressions) ---

    static std::string _where_valid()
    {
        return (Policies::where_valid() + ... + std::string {});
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
        std::string("SELECT key FROM cache WHERE 1=1") + _where_valid() + ";"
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
    CompiledStatement REPLACE_VALUE_STMT {
        std::string("INSERT INTO cache (key, value, size") + _insert_extra_cols()
        + ", path) VALUES (?, ?, ?" + _insert_extra_placeholders() + ", NULL)"
        + " ON CONFLICT(key) DO UPDATE SET value = excluded.value, size = excluded.size,"
        + " path = NULL" + _upsert_extra_set() + ";"
    };
    CompiledStatement REPLACE_PATH_STMT {
        std::string("INSERT INTO cache (key, path, size") + _insert_extra_cols()
        + ", value) VALUES (?, ?, ?" + _insert_extra_placeholders() + ", NULL)"
        + " ON CONFLICT(key) DO UPDATE SET path = excluded.path, size = excluded.size,"
        + " value = NULL" + _upsert_extra_set() + ";"
    };
    // add(): an expired row the bg thread has not deleted yet is absent, as for
    // get(), so the upsert overwrites only such a row (never one on an Index).
    // One statement, so two processes adding over it can't both win.
    static std::string _only_if_expired() { return " WHERE NOT (1=1" + _where_valid() + ")"; }
    CompiledStatement INSERT_VALUE_STMT {
        std::string("INSERT INTO cache (key, value, size") + _insert_extra_cols()
        + ", path) VALUES (?, ?, ?" + _insert_extra_placeholders() + ", NULL)"
        + " ON CONFLICT(key) DO UPDATE SET value = excluded.value, size = excluded.size,"
        + " path = NULL" + _upsert_extra_set() + _only_if_expired() + ";"
    };
    CompiledStatement INSERT_PATH_STMT {
        std::string("INSERT INTO cache (key, path, size") + _insert_extra_cols()
        + ", value) VALUES (?, ?, ?" + _insert_extra_placeholders() + ", NULL)"
        + " ON CONFLICT(key) DO UPDATE SET path = excluded.path, size = excluded.size,"
        + " value = NULL" + _upsert_extra_set() + _only_if_expired() + ";"
    };
    CompiledStatement DELETE_STMT { "DELETE FROM cache WHERE key = ?;" };
    // del(): removes the row even when expired, but reports only a live one.
    CompiledStatement DELETE_LIVE_STMT {
        std::string("DELETE FROM cache WHERE key = ? RETURNING 1=1") + _where_valid() + ";"
    };
    CompiledStatement SET_META_STMT { "INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?);" };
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
    [[no_unique_address]] std::conditional_t<has_expiration, CompiledStatement, NoStmt>
        EVICT_EXPIRED_STMT { "DELETE FROM cache WHERE expire IS NOT NULL AND expire <= unixepoch('now');" };

    [[no_unique_address]] std::conditional_t<has_eviction, CompiledStatement, NoStmt>
        EVICT_LRU_STMT { "SELECT key, path, size FROM cache ORDER BY last_use ASC;" };

    [[no_unique_address]] std::conditional_t<has_tags, CompiledStatement, NoStmt>
        EVICT_TAG_STMT { "DELETE FROM cache WHERE tag = ?;" };

    [[no_unique_address]] std::conditional_t<has_tags, CompiledStatement, NoStmt>
        KEYS_WITH_TAG_STMT { std::string("SELECT key FROM cache WHERE tag = ?") + _where_valid() + ";" };

    auto _all_statements()
    {
        std::vector<CompiledStatement*> stmts = {
            &KEYS_STMT, &EXISTS_STMT, &GET_STMT,
            &REPLACE_VALUE_STMT, &REPLACE_PATH_STMT,
            &INSERT_VALUE_STMT, &INSERT_PATH_STMT, &DELETE_STMT, &DELETE_LIVE_STMT,
            &SET_META_STMT, &GET_META_STMT, &META_SIZE_STMT, &META_COUNT_STMT,
            &META_FILE_SIZE_STMT,
            &INCR_GET_STMT, &INCR_UPDATE_STMT
        };
        if constexpr (has_expiration)
        {
            stmts.push_back(&TOUCH_STMT);
            stmts.push_back(&EVICT_EXPIRED_STMT);
        }
        if constexpr (has_eviction)
        {
            stmts.push_back(&EVICT_LRU_STMT);
        }
        if constexpr (has_expiration && has_tags)
            stmts.push_back(&EXPIRE_TAG_STMT);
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
            -- The background thread's PASSIVE checkpoint backfills frames but
            -- cannot reset the WAL while this connection keeps writing
            -- (checkpoint starvation). Letting the writer connection run its
            -- own autocheckpoint once the WAL exceeds 4000 pages (~16 MB)
            -- finishes the small remainder and lets the next transaction
            -- restart the WAL. Measured: WAL bounded at ~18 MB and flat
            -- throughput vs an 8.9 GB WAL before.
            PRAGMA wal_autocheckpoint=4000;
            PRAGMA cache_size=10000;
            PRAGMA temp_store=MEMORY;
            PRAGMA mmap_size=268435456;
            PRAGMA analysis_limit=1000;
            PRAGMA recursive_triggers=ON;
        )";

    void _init_db()
    {
        auto init_stmts = { std::string(_PRAGMA_SQL), _schema_sql() };
        for (int attempt = 0; attempt < 5; ++attempt)
        {
            try
            {
                _db.open(this->cache_path / db_fname, init_stmts, _busy_timeout_ms);
                _compile_statements();
                _migrate_schema();
                _seed_access_seq();
                return;
            }
            catch (const std::runtime_error&)
            {
                _db.close();
                if (attempt == 4) throw;
                std::this_thread::sleep_for(std::chrono::milliseconds(50 * (1 << attempt)));
            }
        }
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

    void _migrate_schema()
    {
        // These are trigger names from a pre-0.1 schema that recomputed
        // SUM(size) per write; if they survived on a DB opened with an old
        // binary they would double-count alongside the new incremental
        // triggers above, so drop them unconditionally on every open.
        sqlite3_exec(_db.get(), "DROP TRIGGER IF EXISTS cache_insert_meta;", nullptr, nullptr, nullptr);
        sqlite3_exec(_db.get(), "DROP TRIGGER IF EXISTS cache_delete_meta;", nullptr, nullptr, nullptr);
        sqlite3_exec(_db.get(), "DROP TRIGGER IF EXISTS cache_update_size;", nullptr, nullptr, nullptr);
        if constexpr (has_tags)
        {
            sqlite3_exec(_db.get(),
                "ALTER TABLE cache ADD COLUMN tag TEXT DEFAULT NULL;",
                nullptr, nullptr, nullptr);
            sqlite3_exec(_db.get(),
                "CREATE INDEX IF NOT EXISTS idx_cache_tag ON cache(tag) WHERE tag IS NOT NULL;",
                nullptr, nullptr, nullptr);
        }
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

    // prepare: stop the checkpoint thread (it closes its own connection) and
    // take _mtx, so at fork the forking thread is the only one running and no
    // background lock — store, libc malloc, or WAL — is held by a vanished
    // thread.
    void _fork_prepare() override
    {
        _stop_checkpoint_thread();
        _mtx.lock();
    }

    // parent: undo prepare — release _mtx and resume checkpointing.
    void _fork_parent() override
    {
        _mtx.unlock();
        _start_checkpoint_thread();
    }

    // child: the forking thread holds _mtx, but a recursive_mutex records the
    // owning thread id, which differs in the child — it cannot be unlocked, so
    // reinitialise it in place (no destructor: that is undefined while locked).
    // The inherited SQLite connection is reopened on a clean slate; prepare
    // already closed the checkpoint connection, so nothing else is open here.
    void _fork_child() override
    {
        new (&_mtx) std::recursive_mutex();
        _txn_depth = 0;
        _in_read_snapshot = false;
        _owner_pid = _sq_getpid();
        // fork() cloned the blob-filename PRNG state verbatim; without a
        // reseed, parent and children generate lockstep-identical UUID
        // sequences and file-backed values for different keys collide on the
        // same on-disk path. (The pid in the filename is the structural
        // backstop; this removes the root cause.)
        storage->reseed();
        _finalize_statements();
        _db.close();
        _init_db();
        _start_checkpoint_thread();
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

    void _bg_evict([[maybe_unused]] sqlite3* bg_db)
    {
        // Files of deleted rows are queued in trash by the cache_trash_delete
        // trigger, atomically with the DELETE: a DELETE that loses to the
        // writer's BEGIN EXCLUSIVE simply changes nothing.
        if constexpr (has_expiration)
            sqlite3_exec(bg_db,
                "DELETE FROM cache WHERE expire IS NOT NULL AND expire <= unixepoch('now');",
                nullptr, nullptr, nullptr);

        if constexpr (has_eviction)
        {
            if (max_size > 0)
            {
                std::size_t current_size = 0;
                {
                    sqlite3_stmt* stmt = nullptr;
                    sqlite3_prepare_v2(bg_db, "SELECT value FROM meta WHERE key = 'size';",
                                       -1, &stmt, nullptr);
                    if (stmt && sqlite3_step(stmt) == SQLITE_ROW)
                        current_size = static_cast<std::size_t>(sqlite3_column_int64(stmt, 0));
                    if (stmt) sqlite3_finalize(stmt);
                }
                if (current_size > max_size)
                {
                    auto target = max_size * 9 / 10;
                    sqlite3_stmt* stmt = nullptr;
                    sqlite3_prepare_v2(bg_db, "SELECT key, size FROM cache ORDER BY last_use ASC;",
                                       -1, &stmt, nullptr);
                    std::vector<std::string> to_evict;
                    while (stmt && current_size > target && sqlite3_step(stmt) == SQLITE_ROW)
                    {
                        auto sz = static_cast<std::size_t>(sqlite3_column_int64(stmt, 1));
                        to_evict.push_back(sql_column_string(stmt, 0));
                        current_size -= std::min(current_size, sz);
                    }
                    if (stmt) sqlite3_finalize(stmt);

                    stmt = nullptr;
                    sqlite3_prepare_v2(bg_db, "DELETE FROM cache WHERE key = ?;", -1, &stmt, nullptr);
                    for (auto& key : to_evict)
                    {
                        if (!stmt)
                            break;
                        sqlite3_bind_text(stmt, 1, key.data(), static_cast<int>(key.size()), SQLITE_TRANSIENT);
                        sqlite3_step(stmt);
                        sqlite3_reset(stmt);
                    }
                    if (stmt) sqlite3_finalize(stmt);
                }
            }
        }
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
        sqlite3_busy_timeout(cp_db, 250);

        bool trash_backlog = false;
        while (!_stop_checkpoint.load(std::memory_order_relaxed))
        {
            std::unique_lock lock(_checkpoint_mutex);
            if (!trash_backlog)
                _checkpoint_cv.wait_for(lock, std::chrono::seconds(1));
            if (_stop_checkpoint.load(std::memory_order_relaxed))
                break;
            sqlite3_wal_checkpoint_v2(cp_db, nullptr, SQLITE_CHECKPOINT_PASSIVE, nullptr, nullptr);
            if constexpr (has_eviction)
                _bg_flush_uses(cp_db);
            if constexpr (has_expiration || has_eviction)
                _bg_evict(cp_db);
            trash_backlog = _drain_trash(cp_db);
        }

        // Final drain so a short-lived process doesn't leave past-grace trash
        // behind; still-in-grace entries are left for the next open's thread.
        _drain_trash(cp_db);
        sqlite3_wal_checkpoint_v2(cp_db, nullptr, SQLITE_CHECKPOINT_PASSIVE, nullptr, nullptr);
        sqlite3_wal_checkpoint_v2(cp_db, nullptr, SQLITE_CHECKPOINT_TRUNCATE, nullptr, nullptr);
        sqlite3_close(cp_db);
    }

    // --- DbGuard ---

    struct DbGuard
    {
        Database& ref;
        std::unique_lock<std::recursive_mutex> lock;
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
        auto g = _raw_db();
        if (!g->opened())
            throw std::runtime_error("sciqlop_cache: operation on a closed store");
        return g;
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
        // block writers (WAL), used by get_many().
        explicit _NestedTxn(_Store& s, bool exclusive = true)
            : store(s), outermost(s._txn_depth == 0)
        {
            if (outermost)
                txn.emplace(s._db.get(), exclusive);
            ++store._txn_depth;
        }
        _NestedTxn(const _NestedTxn&) = delete;
        _NestedTxn& operator=(const _NestedTxn&) = delete;
        ~_NestedTxn()
        {
            if (!finished)
            {
                if (store._txn_depth > 0) --store._txn_depth;
                // ~Transaction will rollback if not committed.
            }
        }
        void commit()
        {
            if (finished) return;
            finished = true;
            if (store._txn_depth > 0) --store._txn_depth;
            if (outermost && txn) txn->commit();
        }
        void rollback() noexcept
        {
            if (finished) return;
            finished = true;
            if (store._txn_depth > 0) --store._txn_depth;
            if (outermost && txn) (void)txn->rollback();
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
        KeyCursor(std::recursive_mutex& mtx, sqlite3* db, const std::string& sql)
        {
            std::lock_guard lk { mtx };
            sqlite3_stmt* stmt = nullptr;
            if (sqlite3_prepare_v2(db, sql.c_str(), -1, &stmt, nullptr) != SQLITE_OK)
            {
                std::string err = sqlite3_errmsg(db);
                if (stmt) sqlite3_finalize(stmt);
                throw std::runtime_error("Failed to prepare key iterator: " + err);
            }
            while (sqlite3_step(stmt) == SQLITE_ROW)
            {
                if (const auto* v = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 0)))
                    _keys.emplace_back(v, static_cast<std::size_t>(sqlite3_column_bytes(stmt, 0)));
            }
            sqlite3_finalize(stmt);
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
        std::unique_lock<std::recursive_mutex> _lock;
        std::optional<Transaction> _txn;
        bool _finished = false;
        bool _outermost;

    public:
        TransactionGuard(_Store& store)
            : _store(store)
            , _lock(store._mtx)
            , _outermost(store._txn_depth == 0)
        {
            // Transaction(nullptr) is a silent no-op, so without this check a
            // closed store would enter the `with` block instead of raising:
            // the first data op inside still raises via db(), but only then.
            if (!store.opened())
                throw std::runtime_error("sciqlop_cache: operation on a closed store");
            if (_outermost)
                _txn.emplace(store._db.get(), true);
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
        {
            other._finished = true;
        }

        ~TransactionGuard()
        {
            if (!_finished)
                rollback();
        }

        bool commit() { return _end([](Transaction& txn) { return txn.commit(); }); }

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
            if (_store._txn_depth > 0) --_store._txn_depth;
            std::unique_lock<std::recursive_mutex> held = std::move(_lock);
            if (!(_outermost && _txn)) return true;
            try
            {
                const bool ok = end(*_txn);
                _txn.reset();
                return ok;
            }
            catch (...)
            {
                _txn.reset();
                throw;
            }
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
            std::vector<std::string> gone, stuck;
            for (auto& p : due)
                ((storage->remove(p) || !storage->file_exists(p)) ? gone : stuck)
                    .push_back(std::move(p));
            // A lost lock retries within the pass: these files are already
            // gone, so the retry only re-reads their rows, and each attempt
            // waits in the busy handler first. Any other failure (read-only
            // or full disk) fails fast, so it waits for the next tick.
            const int rc = _forget_trash(bg_db, gone, stuck);
            const bool drained = rc == SQLITE_OK && due.size() < batch;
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

    // `new_files`, when given, collects the value files written, so a batch
    // that rolls back can remove them (see _set_many_impl).
    inline bool _set_impl(const std::string& key, const Payload auto& value,
                           [[maybe_unused]] std::optional<double> expires_secs,
                           [[maybe_unused]] std::optional<std::string> tag = std::nullopt,
                           std::vector<std::filesystem::path>* new_files = nullptr)
    {
        // A blob is bound as one contiguous SQLite value.
        if constexpr (!Bytes<decltype(value)>)
            if (std::size(value) <= _file_size_threshold.load(std::memory_order_relaxed))
                return _set_impl(key, value.flatten(), expires_secs, tag, new_files);
        auto db = this->db();
        std::size_t seq = 0;
        if constexpr (has_eviction)
            seq = WithEviction::_access_seq.fetch_add(1, std::memory_order_relaxed);

        std::optional<double> abs_exp;
        if constexpr (has_expiration)
            abs_exp = _abs_expire(expires_secs);

        auto new_size = std::size(value);

        // A displaced file (old row was file-backed) is queued in trash by the
        // cache_trash_delete trigger, atomically with the REPLACE. BEGIN
        // EXCLUSIVE still matters: it is where a locked DB surfaces as Timeout.
        _NestedTxn txn(*this);

        if constexpr (Bytes<decltype(value)>)
        {
            if (new_size <= _file_size_threshold.load(std::memory_order_relaxed))
            {
                auto binded = REPLACE_VALUE_STMT.bind_all();
                _bind_core_and_policies(binded.get(), key, value, new_size, abs_exp, seq, tag);
                _step_write(binded);
                txn.commit();
                return true;
            }
        }

        auto new_filepath = storage->store(value);
        try
        {
            auto path_str = new_filepath.generic_string();
            auto binded = REPLACE_PATH_STMT.bind_all();
            _bind_core_and_policies(binded.get(), key, path_str, new_size,
                                    abs_exp, seq, tag);
            _step_write(binded);
            txn.commit();
        }
        catch (const std::runtime_error&)
        {
            txn.rollback();
            // The new file was never visible to any reader (its row never
            // committed), so an inline remove is safe here.
            storage->remove(new_filepath);
            throw;
        }
        if (new_files)
            new_files->push_back(std::move(new_filepath));
        return true;
    }

    // Items are (key, value) pairs; a value is a Payload or anything with
    // visit(fn) handing one to fn (the bindings' Python payload).
    void _set_many_impl(const auto& items, std::optional<double> expires_secs,
                        const std::optional<std::string>& tag)
    {
        auto db = this->db();
        _NestedTxn txn(*this);
        std::vector<std::filesystem::path> new_files;
        try
        {
            for (const auto& [key, value] : items)
            {
                if constexpr (Payload<std::remove_cvref_t<decltype(value)>>)
                    _set_impl(key, value, expires_secs, tag, &new_files);
                else
                    value.visit([&](const auto& data)
                                { _set_impl(key, data, expires_secs, tag, &new_files); });
            }
            txn.commit();
        }
        catch (...)
        {
            // Inside a user transact() the rows may still commit (the caller
            // can catch and carry on), so their files must stay.
            const bool outermost = txn.outermost;
            txn.rollback();
            if (outermost)
                for (const auto& file : new_files)
                    storage->remove(file);
            throw;
        }
    }

    inline bool _add_impl(const std::string& key, const Payload auto& value,
                           [[maybe_unused]] std::optional<double> expires_secs,
                           [[maybe_unused]] std::optional<std::string> tag = std::nullopt)
    {
        // A blob is bound as one contiguous SQLite value.
        if constexpr (!Bytes<decltype(value)>)
            if (std::size(value) <= _file_size_threshold.load(std::memory_order_relaxed))
                return _add_impl(key, value.flatten(), expires_secs, tag);
        auto db = this->db();
        std::size_t seq = 0;
        if constexpr (has_eviction)
            seq = WithEviction::_access_seq.fetch_add(1, std::memory_order_relaxed);

        std::optional<double> abs_exp;
        if constexpr (has_expiration)
            abs_exp = _abs_expire(expires_secs);

        auto new_size = std::size(value);

        if constexpr (Bytes<decltype(value)>)
        {
            if (new_size <= _file_size_threshold.load(std::memory_order_relaxed))
            {
                auto binded = INSERT_VALUE_STMT.bind_all();
                _bind_core_and_policies(binded.get(), key, value, new_size, abs_exp, seq, tag);
                _step_write(binded);
                return sqlite3_changes(db->get()) > 0;
            }
        }

        auto file_path = storage->store(value);
        bool inserted = false;
        try
        {
            auto path_str = file_path.generic_string();
            auto binded = INSERT_PATH_STMT.bind_all();
            _bind_core_and_policies(binded.get(), key, path_str, new_size,
                                    abs_exp, seq, tag);
            _step_write(binded);
            inserted = sqlite3_changes(db->get()) > 0;
        }
        catch (const std::runtime_error&)
        {
            storage->remove(file_path); // never referenced by any row
            throw;
        }
        if (!inserted)
        {
            storage->remove(file_path); // never referenced by any row
            return false;
        }
        return true;
    }

    // Whole seconds since the epoch, from the clock unixepoch('now') uses.
    // Expiry is compared with unixepoch('now') in SQL; on Windows SQLite reads
    // the coarse (~15 ms) GetSystemTimeAsFileTime while std::chrono uses the
    // precise one, so right after a second ticks over an expire=0 computed
    // from std::chrono was still one second in SQLite's future.
    static std::int64_t _sqlite_unix_now()
    {
        constexpr sqlite3_int64 unix_epoch_julian_ms = 210866760000000;
        sqlite3_vfs* vfs = sqlite3_vfs_find(nullptr);
        sqlite3_int64 julian_ms = 0;
        if (vfs && vfs->iVersion >= 2 && vfs->xCurrentTimeInt64
            && vfs->xCurrentTimeInt64(vfs, &julian_ms) == SQLITE_OK)
            return (julian_ms - unix_epoch_julian_ms) / 1000;
        return std::chrono::duration_cast<std::chrono::seconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
    }

    static std::optional<double> _abs_expire(std::optional<double> offset_secs)
    {
        if (!offset_secs) return std::nullopt;
        return static_cast<double>(_sqlite_unix_now()) + *offset_secs;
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
        _init_db();
        _checkpoint_thread = std::thread(&_Store::_checkpoint_loop, this);
        // Register last, once fully built, so a concurrent fork's handlers only
        // ever see a complete store.
        _register_fork_aware(this);
    }

    ~_Store()
    {
        // Deregister first so fork handlers cannot touch a store mid-teardown;
        // this also serialises against an in-progress fork via the registry lock.
        _unregister_fork_aware(this);
        if (_sq_getpid() != _owner_pid)
        {
            if (_checkpoint_thread.joinable())
                (void)new std::thread(std::move(_checkpoint_thread));
            return;
        }
        _stop_checkpoint.store(true, std::memory_order_relaxed);
        _checkpoint_cv.notify_one();
        if (_checkpoint_thread.joinable())
            _checkpoint_thread.join();
        try { close(); } catch (...) {}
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
    inline bool close()
    {
        _stop_checkpoint_thread();
        if constexpr (has_eviction)
        {
            if (opened())
                _flush_uses();
        }
        storage->clear_mmap_cache();
        auto g = _raw_db();
        return _finalize_statements() & g->close();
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
        auto sql = std::string("SELECT key FROM cache WHERE 1=1") + _where_valid() + ";";
        return KeyCursor(_mtx, _db.get(), sql);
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
            std::optional<double> { static_cast<double>(
                std::chrono::duration_cast<std::chrono::seconds>(expire).count()) });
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
            std::optional<double> { static_cast<double>(
                std::chrono::duration_cast<std::chrono::seconds>(expire).count()) },
            std::optional<std::string> { tag });
    }

    // --- set_many(): every item in one write transaction, all or nothing ---
    // Value files written for a batch that fails are removed again: their
    // rows never committed, so no reader saw them.

    void set_many(const auto& items) { _set_many_impl(items, std::nullopt, std::nullopt); }

    void set_many(const auto& items, std::optional<std::chrono::seconds> expire,
                  const std::optional<std::string>& tag)
        requires (has_expiration && has_tags)
    {
        _set_many_impl(items,
                       expire ? std::optional<double> { static_cast<double>(expire->count()) }
                              : std::nullopt,
                       tag);
    }

    // --- get() ---

    inline std::optional<Buffer> get(const std::string& key)
    {
        auto db = this->db();
        if (auto values = db->template exec<std::vector<char>, std::filesystem::path>(GET_STMT, key))
        {
            if constexpr (has_stats)
                WithStats::_hits.fetch_add(1, std::memory_order_relaxed);

            if constexpr (has_eviction)
            {
                if (max_size > 0)
                    WithEviction::_note_use(key);
            }

            const auto& [_, path] = *values;
            if (!path.empty())
            {
                if (auto result = storage->load(path))
                    return result;

                // A concurrent REPLACE on this key can remove `path` right
                // after we read it: _set_impl commits the row pointing at
                // its new file *before* removing the old one, so re-reading
                // the row after a failed load either shows the same
                // (genuinely gone) path or a newer one whose file is
                // guaranteed complete. A few bounded retries close the
                // window against back-to-back REPLACEs instead of surfacing
                // a spurious miss for a key that was never actually
                // deleted; the loop stops as soon as the path stops moving.
                auto last_path = path;
                for (int attempt = 0; attempt < 4; ++attempt)
                {
                    auto retry_path = db->template exec<std::filesystem::path>(
                        "SELECT path FROM cache WHERE key = ?;", key);
                    if (!retry_path || retry_path->empty() || *retry_path == last_path)
                        break;
                    if (auto result = storage->load(*retry_path))
                        return result;
                    last_path = *retry_path;
                }

                // Only delete the row once the file is confirmed absent from
                // disk. A transient open failure (fd exhaustion, permission
                // error, ...) on a file that is still present must be a soft
                // miss, not row deletion — deleting here previously turned a
                // fleeting open failure into a permanent data loss, and the
                // blob file itself was never unlinked either (it just became
                // orphaned on disk).
                // Inside get_many()'s read snapshot the DELETE would have to
                // upgrade it to a write, which fails on a stale snapshot and
                // would abort the whole batch: leave the row, the next get()
                // removes it.
                if (!_in_read_snapshot && !storage->file_exists(path))
                {
                    // Path-aware cleanup. Without this, a concurrent process
                    // that swapped the entry between our SELECT and this
                    // fallback would have its file removed by the bare del()
                    // (del re-reads the row, finds the new path, removes the
                    // wrong file). DELETE WHERE key=? AND path=? only fires
                    // if the row still references the path we just failed to
                    // load.
                    auto path_str = path.string();
                    db->exec("DELETE FROM cache WHERE key = ? AND path = ?;",
                             key, path_str);
                    std::cerr << "Error loading file for key: " << key << ", deleting entry."
                              << std::endl;
                }
                else
                {
                    std::cerr << "Error loading file for key: " << key
                              << ", file present, keeping entry." << std::endl;
                }
                return std::nullopt;
            }
            return Buffer(std::move(std::get<0>(*values)));
        }

        if constexpr (has_stats)
            WithStats::_misses.fetch_add(1, std::memory_order_relaxed);
        return std::nullopt;
    }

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
            std::optional<double> { static_cast<double>(
                std::chrono::duration_cast<std::chrono::seconds>(expire).count()) });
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
            std::optional<double> { static_cast<double>(
                std::chrono::duration_cast<std::chrono::seconds>(expire).count()) },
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
        // Hold _mtx for the whole op so concurrent threads can't slip a set()
        // between get and del. Wrap in BEGIN EXCLUSIVE so concurrent processes
        // can't either (multi-process safety via SQLite reserved locks). The
        // _NestedTxn handles depth so a containing user transaction folds
        // this in transparently.
        auto db = this->db();
        _NestedTxn txn(*this);
        auto result = get(key);
        if (result)
            del(key);
        txn.commit();
        return result;
    }

    // --- Expiration-specific ---

    // Mirrors diskcache: only a live (unexpired) entry is touched, so an
    // expired-but-not-yet-evicted row is never resurrected.
    inline bool touch(const std::string& key, DurationConcept auto expire)
        requires (has_expiration)
    {
        auto expire_secs
            = std::chrono::duration_cast<std::chrono::duration<double>>(expire).count();
        return _touch(key, expire_secs);
    }

    inline bool touch(const std::string& key)
        requires (has_expiration)
    {
        return _touch(key, std::nullopt);
    }

    using ExpireAndTag = std::tuple<std::optional<double>, std::optional<std::string>>;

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
        if (max_size == 0)
            return 0;

        _flush_uses();
        if constexpr (has_expiration)
            expire();

        auto current_size = size();
        if (current_size <= max_size)
            return 0;

        auto target = max_size * 9 / 10;
        auto db = this->db();

        struct Entry { std::string key; std::filesystem::path path; std::size_t entry_size; };
        std::vector<Entry> to_evict;
        {
            auto binded = EVICT_LRU_STMT.bind_all();
            while (current_size > target)
            {
                auto r = db->template step<std::string, std::filesystem::path, std::size_t>(binded);
                if (!r) break;
                auto& [key, path, entry_size] = *r;
                to_evict.push_back({ std::move(key), std::move(path), entry_size });
                current_size -= std::min(current_size, entry_size);
            }
        }

        for (auto& entry : to_evict)
            db->exec(DELETE_STMT, entry.key); // file queued by cache_trash_delete

        return to_evict.size();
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
            seq = WithEviction::_access_seq.fetch_add(1, std::memory_order_relaxed);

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
        // Trash rows go too: the whole file tree is removed below, so keeping
        // them would only make later drains chase files that no longer exist.
        sqlite3_exec(db->get(), "DELETE FROM cache; DELETE FROM trash;", nullptr, nullptr, nullptr);
        // Drop every mmap handle BEFORE removing files. On Linux removing an
        // mmap'd file succeeds (the inode lingers), but on Windows the file
        // can't be removed while a mapping exists — clear() would silently
        // leave files behind. Linux-side this is also a small leak: stale
        // shared_ptr<MemoryMappedFile> entries pointing at deleted inodes.
        storage->clear_mmap_cache();
        std::error_code ec;
        for (const auto& entry : std::filesystem::directory_iterator(cache_path, ec))
            if (!_is_db_file(entry.path()))
                std::filesystem::remove_all(entry.path(), ec);
        _queue_leftover_files(db);
    }

    [[nodiscard]] bool _is_db_file(const std::filesystem::path& p) const
    {
        return p.filename().string().starts_with(std::string(db_fname));
    }

    // Files clear() could not remove (Windows: mapped by a live Buffer) go to
    // trash, so the background drain retries them instead of orphaning them.
    void _queue_leftover_files(DbGuard& db)
    {
        std::error_code ec;
        for (const auto& entry : std::filesystem::recursive_directory_iterator(cache_path, ec))
        {
            if (!entry.is_regular_file(ec) || _is_db_file(entry.path()))
                continue;
            auto stored = std::filesystem::relative(entry.path(), storage->path(), ec).generic_string();
            if (ec || stored.empty())
                continue;
            db->exec("INSERT OR REPLACE INTO trash (path, ts) VALUES (?, unixepoch('now'));",
                     stored);
        }
    }

    // --- meta ---

    inline void set_meta(const std::string& key, const std::string& value)
    {
        if (key == "size" || key == "count" || key == "counters_v" || key == "file_size")
            throw std::runtime_error("set_meta: reserved key");
        db()->exec(SET_META_STMT, key, value);
    }

    [[nodiscard]] inline std::optional<std::string> get_meta(const std::string& key)
    {
        return db()->template exec<std::string>(GET_META_STMT, key);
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
        std::size_t count = 0;
        std::vector<std::string> to_fix;

        {
            sqlite3_stmt* stmt = nullptr;
            sqlite3_prepare_v2(db->get(),
                "SELECT key, path FROM cache WHERE path IS NOT NULL;",
                -1, &stmt, nullptr);
            while (sqlite3_step(stmt) == SQLITE_ROW)
            {
                auto path = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 1));
                if (path && !std::filesystem::exists(storage->abs_path(path)))
                {
                    ++count;
                    if (fix)
                    {
                        to_fix.push_back(sql_column_string(stmt, 0));
                    }
                }
            }
            sqlite3_finalize(stmt);
        }

        if (fix)
        {
            for (auto& key : to_fix)
                db->exec(DELETE_STMT, key);
        }

        return count;
    }

    std::size_t _check_size_mismatches(DbGuard& db, bool fix)
    {
        std::size_t count = 0;

        struct Mismatch { std::string key; std::size_t file_size; };
        std::vector<Mismatch> to_fix;

        {
            sqlite3_stmt* stmt = nullptr;
            sqlite3_prepare_v2(db->get(),
                "SELECT key, path, size FROM cache WHERE path IS NOT NULL;",
                -1, &stmt, nullptr);
            while (sqlite3_step(stmt) == SQLITE_ROW)
            {
                auto path = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 1));
                auto abs = path ? storage->abs_path(path) : std::filesystem::path {};
                if (!path || !std::filesystem::exists(abs))
                    continue; // dangling row — handled separately

                auto db_size = static_cast<std::size_t>(sqlite3_column_int64(stmt, 2));
                auto file_size = std::filesystem::file_size(abs);
                if (db_size != file_size)
                {
                    ++count;
                    if (fix)
                    {
                        to_fix.push_back({ sql_column_string(stmt, 0), file_size });
                    }
                }
            }
            sqlite3_finalize(stmt);
        }

        // UPDATE ... SET size = ... fires cache_size_update, which keeps
        // meta 'size' correct from the (old size, new size) delta.
        if (fix)
        {
            for (auto& [key, file_size] : to_fix)
                db->exec("UPDATE cache SET size = ? WHERE key = ?;", file_size, key);
        }

        return count;
    }

    std::size_t _check_orphaned_files(DbGuard& db, bool fix)
    {
        // Collect all known file paths from DB. Pending trash entries are
        // known too: they are displaced files inside their grace window, and
        // unlinking them early would reopen the reader TOCTOU the trash
        // mechanism exists to close — the background drain owns their removal.
        std::unordered_set<std::string> known_paths;
        for (auto sql : { "SELECT path FROM cache WHERE path IS NOT NULL;",
                          "SELECT path FROM trash;" })
        {
            sqlite3_stmt* stmt = nullptr;
            sqlite3_prepare_v2(db->get(), sql, -1, &stmt, nullptr);
            while (sqlite3_step(stmt) == SQLITE_ROW)
            {
                if (auto p = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 0)))
                    known_paths.insert(storage->abs_path(p).lexically_normal().string());
            }
            sqlite3_finalize(stmt);
        }

        std::size_t count = 0;

        if (!std::filesystem::exists(cache_path))
            return 0;

        for (auto& entry : std::filesystem::recursive_directory_iterator(cache_path))
        {
            if (!entry.is_regular_file())
                continue;

            auto fname = entry.path().filename().string();
            // Skip database files (db, WAL, SHM, journal)
            if (fname == db_fname || fname.starts_with(std::string(db_fname)))
                continue;

            auto path_str = entry.path().lexically_normal().string();
            if (known_paths.find(path_str) == known_paths.end())
            {
                ++count;
                if (fix)
                    std::filesystem::remove(entry.path());
            }
        }

        return count;
    }

    // Cross-checks the trigger-maintained meta counters against a direct
    // recomputation from the cache table. These should always agree — the
    // triggers update meta in the same transaction as the row change — so a
    // mismatch here means something wrote to `cache` without going through
    // the triggers (e.g. manual DB surgery).
    bool _check_counters(DbGuard& db, bool fix)
    {
        // The three ground-truth queries, the three meta reads, and (when
        // fixing) the three meta writes must all see one consistent snapshot
        // — otherwise a concurrent writer between them can make fix=true
        // overwrite meta with an already-stale value.
        _NestedTxn txn(*this);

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
