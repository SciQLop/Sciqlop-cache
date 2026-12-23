#include <catch2/catch_all.hpp>
#include <catch2/catch_test_macros.hpp>

#include <atomic>
#include <chrono>
#include <deque>
#include <filesystem>
#include <functional>
#include <mutex>
#include <string>
#include <sys/syscall.h>
#include <thread>
#include <unistd.h>
#include <vector>

#include "../common.hpp"
#include "sciqlop_cache/sciqlop_cache.hpp"

using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

static std::mutex watched_mutex;
static std::string watched_db; // empty: don't count
static std::atomic<int> syncs { 0 }, syncs_under_the_lock { 0 };
static std::atomic<int> sync_duration_ms { 0 };
static std::atomic<int> database_syncs { 0 };
static std::function<void()> during_wal_sync; // set while no thread syncs
static thread_local int syncs_here = 0;
static thread_local bool probing = false;

static std::string watched()
{
    std::lock_guard lock(watched_mutex);
    return watched_db;
}

static void watch(const std::string& db)
{
    std::lock_guard lock(watched_mutex);
    watched_db = db;
}

// The syncing thread waits here, so a lock it holds stays taken. Other threads
// release theirs, if slowly under a sanitizer.
static bool write_lock_stays_taken(const std::string& path)
{
    sqlite3* db = nullptr;
    bool taken = sqlite3_open(path.c_str(), &db) == SQLITE_OK;
    for (const auto end = Clock::now() + 1s; taken && Clock::now() < end;)
    {
        taken = sqlite3_exec(db, "BEGIN IMMEDIATE;", nullptr, nullptr, nullptr) == SQLITE_BUSY;
        std::this_thread::sleep_for(100us);
    }
    sqlite3_close(db);
    return taken;
}

static bool is_database(int fd)
{
    std::error_code ec;
    return std::filesystem::read_symlink("/proc/self/fd/" + std::to_string(fd), ec).filename()
        == std::string(Cache::db_fname);
}

static int count_sync(long call, int fd)
{
    if (is_database(fd))
        ++database_syncs;
    else if (during_wal_sync)
        during_wal_sync();
    if (const auto path = probing ? std::string {} : watched(); !path.empty())
    {
        probing = true;
        ++syncs;
        ++syncs_here;
        if (write_lock_stays_taken(path))
            ++syncs_under_the_lock;
        probing = false;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(sync_duration_ms));
    return static_cast<int>(syscall(call, fd));
}

// Take the place of the C library's in this executable, hence its own test.
extern "C" int fsync(int fd) { return count_sync(SYS_fsync, fd); }
extern "C" int fdatasync(int fd) { return count_sync(SYS_fdatasync, fd); }

struct Watch
{
    explicit Watch(auto& store)
    {
        syncs = syncs_under_the_lock = syncs_here = 0;
        watch((store.path() / Cache::db_fname).string());
    }
    ~Watch() { watch(""); }
};

// The first write after each checkpoint of the background thread (one per second)
// restarts the WAL. Far enough apart for the checkpoint to finish in between.
static void write_for_a_while(auto& store)
{
    const auto end = Clock::now() + 4500ms;
    for (int i = 0; Clock::now() < end; ++i)
    {
        store.set("k", std::to_string(i));
        std::this_thread::sleep_for(300ms);
    }
}

TEST_CASE("a cache never waits for the disk while it holds the write lock")
{
    AutoCleanDirectory dir("sync");
    Cache cache(dir.path() / "c");
    Watch counting(cache);
    write_for_a_while(cache);
    REQUIRE(syncs_under_the_lock == 0);
    REQUIRE(syncs > 0); // checkpoints still sync: a power cut must not damage it
}

TEST_CASE("nor does its background thread, when it evicts and records reads")
{
    AutoCleanDirectory dir("sync");
    Cache cache(dir.path() / "c", 100'000);
    Watch counting(cache);
    const auto end = Clock::now() + 3500ms;
    for (int i = 0; Clock::now() < end; ++i)
    {
        cache.set("k" + std::to_string(i), std::string(1000, 'v'));
        (void)cache.get("k" + std::to_string(i));
        std::this_thread::sleep_for(2ms);
    }
    REQUIRE(cache.size() < 1'000'000); // it did evict
    REQUIRE(syncs_under_the_lock == 0);
}

TEST_CASE("nor when it closes while others use the store")
{
    AutoCleanDirectory dir("sync");
    Cache other(dir.path() / "c");
    Cache cache(dir.path() / "c");
    std::atomic<bool> stop { false };
    std::thread writer([&] {
        for (int i = 0; !stop; ++i)
            other.set("k", std::to_string(i));
    });
    std::this_thread::sleep_for(100ms);
    Watch counting(cache);
    cache.close();
    stop = true;
    writer.join();
    REQUIRE(syncs_under_the_lock == 0);
}

TEST_CASE("on a slow disk, a WAL that can't restart doesn't make every write sync")
{
    AutoCleanDirectory dir("sync");
    Cache cache(dir.path() / "c");
    // Writes during each checkpoint, so none of them finishes. Not a Cache, whose
    // own checkpoints would get in the way.
    std::atomic<bool> stop { false };
    std::thread writer([&] {
        sqlite3* db = nullptr;
        sqlite3_open((cache.path() / Cache::db_fname).c_str(), &db);
        sqlite3_exec(db, "PRAGMA wal_autocheckpoint=0; PRAGMA synchronous=OFF;", nullptr, nullptr, nullptr);
        while (!stop)
        {
            sqlite3_exec(db, "INSERT OR REPLACE INTO meta VALUES ('x', random());", nullptr, nullptr, nullptr);
            std::this_thread::sleep_for(1ms);
        }
        sqlite3_close(db);
    });
    {
        Watch counting(cache);
        sync_duration_ms = 20;
        for (int i = 0; i < 1000; ++i)
            cache.set("k" + std::to_string(i), std::string(8000, 'v'));
        sync_duration_ms = 0;
    }
    stop = true;
    writer.join();
    REQUIRE(syncs_here > 0);
    REQUIRE(syncs_here < 50);
}

// A WAL that never starts again holds everything written. How big it gets before
// it does depends on the disk, so the tests write until then.
static bool started_again(const std::filesystem::path& store, std::size_t written)
{
    return written > 150'000'000
        && std::filesystem::file_size(store / (std::string(Cache::db_fname) + "-wal")) < written / 2;
}

TEST_CASE("the WAL starts again while several writers never pause")
{
    AutoCleanDirectory dir("sync");
    constexpr std::size_t value_size = 8000;
    std::atomic<std::size_t> written { 0 };
    sync_duration_ms = 50; // the others write during each checkpoint
    const auto end = Clock::now() + 40s;
    std::deque<Cache> caches;
    for (int w = 0; w < 3; ++w)
        caches.emplace_back(dir.path() / "c");
    std::vector<std::thread> writers;
    for (int w = 0; w < 3; ++w)
        writers.emplace_back([&, w] {
            for (int i = 0; !started_again(dir.path() / "c", written) && Clock::now() < end; ++i, written += value_size)
                caches[w].set(std::to_string(w) + "-" + std::to_string(i % 500), std::string(value_size, 'v'));
        });
    for (auto& writer : writers)
        writer.join();
    sync_duration_ms = 0;
    REQUIRE(started_again(dir.path() / "c", written));
}

// Runs SQL from other threads' checkpoints, like another process would.
class OtherWriter
{
    std::mutex _mutex;
    sqlite3* _db = nullptr;

public:
    explicit OtherWriter(const std::filesystem::path& db)
    {
        sqlite3_open(db.c_str(), &_db);
        sqlite3_busy_timeout(_db, 5000);
        sqlite3_exec(_db, "PRAGMA wal_autocheckpoint=0; PRAGMA synchronous=OFF;", nullptr, nullptr, nullptr);
    }
    ~OtherWriter() { sqlite3_close(_db); }
    void write()
    {
        std::lock_guard lock(_mutex);
        sqlite3_exec(_db, "INSERT OR REPLACE INTO meta VALUES ('x', random());", nullptr, nullptr, nullptr);
    }
};

TEST_CASE("a WAL that starts again leaves a synced database behind")
{
    AutoCleanDirectory dir("sync");
    Cache(dir.path() / "c").close();
    OtherWriter other(dir.path() / "c" / Cache::db_fname);
    // A checkpoint first syncs the WAL. A write at that time keeps it from reaching
    // the end, so it never syncs the database itself.
    during_wal_sync = [&] { other.write(); };
    Cache cache(dir.path() / "c");
    Watch counting(cache);
    database_syncs = 0;
    std::size_t written = 0;
    const auto done = [&] { return started_again(cache.path(), written) && database_syncs > 0; };
    for (const auto end = Clock::now() + 40s; !done() && Clock::now() < end; written += 8000)
        cache.set("k" + std::to_string(written / 8000 % 500), std::string(8000, 'v'));
    const bool was_done = done(); // close() syncs the database too
    cache.close();
    during_wal_sync = nullptr;
    REQUIRE(was_done);
    REQUIRE(syncs_under_the_lock == 0);
}

TEST_CASE("the checkpoint of a big WAL syncs")
{
    AutoCleanDirectory dir("sync");
    Cache cache(dir.path() / "c");
    Watch counting(cache);
    for (int i = 0; i < 6000; ++i)
        cache.set("k" + std::to_string(i), std::string(4000, 'v'));
    REQUIRE(syncs_here > 0);
    REQUIRE(cache.count() == 6000);
}

TEST_CASE("an index syncs its WAL")
{
    AutoCleanDirectory dir("sync");
    Index index(dir.path() / "i");
    Watch counting(index);
    write_for_a_while(index);
    REQUIRE(syncs_here > 0);
}
