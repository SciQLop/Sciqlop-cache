#include <catch2/catch_all.hpp>
#include <catch2/catch_test_macros.hpp>

#include <atomic>
#include <chrono>
#include <mutex>
#include <string>
#include <sys/syscall.h>
#include <thread>
#include <unistd.h>

#include "../common.hpp"
#include "sciqlop_cache/sciqlop_cache.hpp"

using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

static std::mutex watched_mutex;
static std::string watched_db; // empty: don't count
static std::atomic<int> syncs { 0 }, syncs_under_the_lock { 0 };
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

static int count_sync(long call, int fd)
{
    if (const auto path = probing ? std::string {} : watched(); !path.empty())
    {
        probing = true;
        ++syncs;
        ++syncs_here;
        if (write_lock_stays_taken(path))
            ++syncs_under_the_lock;
        probing = false;
    }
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

TEST_CASE("a WAL that can't restart doesn't make every write sync")
{
    AutoCleanDirectory dir("sync");
    Cache cache(dir.path() / "c");
    cache.set("k", std::string("v"));
    // A reader that stays on an old snapshot keeps the WAL from restarting.
    sqlite3* reader = nullptr;
    REQUIRE(sqlite3_open((cache.path() / Cache::db_fname).c_str(), &reader) == SQLITE_OK);
    REQUIRE(sqlite3_exec(reader, "BEGIN; SELECT * FROM cache;", nullptr, nullptr, nullptr) == SQLITE_OK);
    for (int i = 0; i < 4000; ++i)
        cache.set("k" + std::to_string(i), std::string(4000, 'v'));
    {
        Watch counting(cache);
        for (int i = 0; i < 100; ++i)
            cache.set("k", std::to_string(i));
        REQUIRE(syncs_here < 10);
    }
    sqlite3_close_v2(reader);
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
