#pragma once

#include <atomic>
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <string>
#include <type_traits>
#include <utility>
#include <unordered_map>

template <typename Policy, typename... Policies>
inline constexpr bool has_policy_v = (std::is_same_v<Policy, Policies> || ...);

// Each policy that contributes columns to INSERT/REPLACE must define
// insert_columns() and insert_placeholders(). The fold expression in _Store
// concatenates them in Policies... declaration order, which must match
// extra_columns() order. This eliminates the hardcoded ordering trap.
// upsert_set() is what overwriting a key sets in the policy's columns: the new
// value of each inserted column, and the default of each other one, so an
// overwrite leaves the row as a fresh insert would.

struct WithExpiration
{
    static std::string where_valid(const std::string& now) { return " AND (expire IS NULL OR expire > " + now + ")"; }
    static std::string extra_columns() { return ", expire REAL DEFAULT NULL"; }
    static std::string extra_indexes()
    {
        return "CREATE INDEX IF NOT EXISTS idx_cache_expire ON cache(expire) WHERE expire IS NOT NULL;";
    }
    static std::string insert_columns() { return ", expire"; }
    static std::string insert_placeholders() { return ", ?"; }
    static std::string upsert_set() { return ", expire = excluded.expire"; }
};

struct WithEviction
{
    using Uses = std::unordered_map<std::string, std::size_t>;

    std::atomic<std::size_t> _access_seq { 0 };
    // get() hits wait here for the background thread to write them out once
    // per tick: an inline UPDATE made every hit a write transaction.
    std::mutex _uses_mtx;
    Uses _pending_uses;

    // Microseconds since the epoch, or one more than the last value when the
    // clock did not move (or went back). A plain counter ranked entries only
    // within one process: each process counted from its own start, so an entry
    // just read by a quiet process looked older than all those of a busy one.
    std::size_t _next_seq()
    {
        const auto now = static_cast<std::size_t>(
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::system_clock::now().time_since_epoch()).count());
        auto last = _access_seq.load(std::memory_order_relaxed);
        while (!_access_seq.compare_exchange_weak(last, std::max(now, last + 1),
                                                  std::memory_order_relaxed))
        {
        }
        return std::max(now, last + 1);
    }

    void _note_use(const std::string& key)
    {
        auto seq = _next_seq();
        std::lock_guard lock(_uses_mtx);
        _pending_uses[key] = seq;
    }

    Uses _take_uses()
    {
        std::lock_guard lock(_uses_mtx);
        return std::exchange(_pending_uses, {});
    }

    void _restore_uses(const Uses& uses)
    {
        std::lock_guard lock(_uses_mtx);
        for (const auto& [key, seq] : uses)
            _pending_uses[key] = std::max(_pending_uses[key], seq);
    }

    static std::string where_valid(const std::string&) { return ""; }
    static std::string extra_columns()
    {
        return ", last_update REAL NOT NULL DEFAULT 0"
               ", last_use REAL NOT NULL DEFAULT 0"
               ", access_count_since_last_update INT NOT NULL DEFAULT 0";
    }
    static std::string extra_indexes()
    {
        return "CREATE INDEX IF NOT EXISTS idx_cache_last_use ON cache(last_use);";
    }
    static std::string insert_columns() { return ", last_use"; }
    static std::string insert_placeholders() { return ", ?"; }
    static std::string upsert_set()
    {
        return ", last_use = excluded.last_use, last_update = 0, access_count_since_last_update = 0";
    }
};

struct WithTags
{
    static std::string where_valid(const std::string&) { return ""; }
    static std::string extra_columns() { return ", tag TEXT DEFAULT NULL"; }
    static std::string extra_indexes()
    {
        return "CREATE INDEX IF NOT EXISTS idx_cache_tag ON cache(tag) WHERE tag IS NOT NULL;";
    }
    static std::string insert_columns() { return ", tag"; }
    static std::string insert_placeholders() { return ", ?"; }
    static std::string upsert_set() { return ", tag = excluded.tag"; }
};

struct WithStats
{
    std::atomic<uint64_t> _hits { 0 };
    std::atomic<uint64_t> _misses { 0 };

    static std::string where_valid(const std::string&) { return ""; }
    static std::string extra_columns() { return ""; }
    static std::string extra_indexes() { return ""; }
    static std::string insert_columns() { return ""; }
    static std::string insert_placeholders() { return ""; }
    static std::string upsert_set() { return ""; }
};
