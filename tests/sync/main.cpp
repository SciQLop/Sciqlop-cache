#include <catch2/catch_all.hpp>
#include <catch2/catch_test_macros.hpp>

#include <atomic>
#include <chrono>
#include <deque>
#include <filesystem>
#include <fcntl.h>
#include <functional>
#include <mutex>
#include <string>
#include <sys/wait.h>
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
static std::function<void()> during_wal_sync, during_database_sync; // set while no thread syncs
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

static int count_sync(int fd)
{
    if (is_database(fd))
    {
        ++database_syncs;
        if (during_database_sync)
            during_database_sync();
    }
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
    return 0;
}

// Take the place of the C library's in this executable, hence its own test. They sync
// nothing: how big a WAL gets depends on the time that takes, so on a busy disk the
// tests of its size failed.
extern "C" int fsync(int fd) { return count_sync(fd); }
extern "C" int fdatasync(int fd) { return count_sync(fd); }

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

// SQLite doesn't write the pages of a value that didn't change.
static std::string changing_value(std::size_t i) { return std::string(8000, static_cast<char>('a' + i % 26)); }

// A WAL that never starts again holds everything written. How big it gets before
// it does depends on the machine, so the tests write until then, or give up before
// they fill the disk. No time limit: a sanitizer on a busy machine needs minutes.
static constexpr std::size_t too_much = 1'200'000'000;

static bool started_again(const std::filesystem::path& store, std::size_t written)
{
    return written > 150'000'000
        && std::filesystem::file_size(store / (std::string(Cache::db_fname) + "-wal")) < written / 2;
}

TEMPLATE_TEST_CASE("the WAL starts again while one writer never pauses", "", Cache, Index)
{
    AutoCleanDirectory dir("sync");
    TestType store(dir.path() / "c");
    std::size_t written = 0;
    const auto done = [&] { return started_again(store.path(), written); };
    for (; !done() && written < too_much; written += 8000)
        store.set(std::to_string(written / 8000), changing_value(written / 8000));
    CAPTURE(written);
    REQUIRE(done());
}

TEMPLATE_TEST_CASE("the WAL starts again while several writers never pause", "", Cache, Index)
{
    AutoCleanDirectory dir("sync");
    std::atomic<std::size_t> written { 0 };
    sync_duration_ms = 10; // the others write during each checkpoint
    const auto done = [&] { return started_again(dir.path() / "c", written); };
    std::deque<TestType> stores;
    for (int w = 0; w < 3; ++w)
        stores.emplace_back(dir.path() / "c");
    std::vector<std::thread> writers;
    for (int w = 0; w < 3; ++w)
        writers.emplace_back([&, w] {
            for (int i = 0; !done() && written < too_much; ++i, written += 8000)
                stores[w].set(std::to_string(w) + "-" + std::to_string(i % 500), changing_value(i));
        });
    for (auto& writer : writers)
        writer.join();
    sync_duration_ms = 0;
    CAPTURE(written);
    REQUIRE(done());
}

// Runs SQL from other threads' checkpoints, like another process would.
class OtherWriter
{
    std::mutex _mutex;
    sqlite3* _db = nullptr;
    int _wal_pages = 0;

public:
    explicit OtherWriter(const std::filesystem::path& db)
    {
        sqlite3_open(db.c_str(), &_db);
        sqlite3_busy_timeout(_db, 100);
        // Its checkpoints do nothing before it has read something.
        sqlite3_exec(_db, "PRAGMA synchronous=OFF; SELECT count(*) FROM meta;", nullptr, nullptr, nullptr);
        // Instead of its own checkpoints.
        sqlite3_wal_hook(_db, [](void* wal_pages, sqlite3*, const char*, int pages) {
            *static_cast<int*>(wal_pages) = pages;
            return SQLITE_OK;
        }, &_wal_pages);
    }
    ~OtherWriter() { sqlite3_close(_db); }
    // Returns how much of the WAL is in use: the file never shrinks.
    int write()
    {
        std::lock_guard lock(_mutex);
        sqlite3_exec(_db, "INSERT OR REPLACE INTO meta VALUES ('x', random());", nullptr, nullptr, nullptr);
        return _wal_pages;
    }
    void begin()
    {
        std::lock_guard lock(_mutex);
        sqlite3_exec(_db, "BEGIN IMMEDIATE;", nullptr, nullptr, nullptr);
    }
    void commit()
    {
        std::lock_guard lock(_mutex);
        sqlite3_exec(_db, "COMMIT;", nullptr, nullptr, nullptr);
    }
    void checkpoint()
    {
        sqlite3_exec(_db, "PRAGMA synchronous=NORMAL;", nullptr, nullptr, nullptr);
        sqlite3_wal_checkpoint_v2(_db, nullptr, SQLITE_CHECKPOINT_PASSIVE, nullptr, nullptr);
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
    for (; !done() && written < too_much; written += 8000)
        cache.set("k" + std::to_string(written / 8000 % 500), changing_value(written / 8000));
    const bool was_done = done(); // close() syncs the database too
    cache.close();
    during_wal_sync = nullptr;
    CAPTURE(written);
    REQUIRE(was_done);
    REQUIRE(syncs_under_the_lock == 0);
}

// It used to wait 5 s, as it does for a long read, while the WAL grew.
TEST_CASE("a big WAL starts again soon after two checkpoints met")
{
    AutoCleanDirectory dir("sync");
    Index index(dir.path() / "i");
    const auto db = index.path() / Index::db_fname, wal = std::filesystem::path(db.string() + "-wal");
    OtherWriter other(db), checkpointer(db);
    const auto this_thread = std::this_thread::get_id();
    bool met = false;
    std::thread other_checkpoint;
    std::atomic<std::thread::id> other_id {};
    std::atomic<bool> has_the_lock { false }, release { false };
    during_wal_sync = [&] {
        other.write(); // so that no checkpoint reaches the end
        if (std::this_thread::get_id() != other_id)
            return;
        has_the_lock = true;
        while (!release)
            std::this_thread::sleep_for(1ms);
    };
    // Between the two checkpoints of a big WAL.
    during_database_sync = [&] {
        if (std::this_thread::get_id() != this_thread || std::exchange(met, true))
            return;
        other_checkpoint = std::thread([&] {
            other_id = std::this_thread::get_id();
            checkpointer.checkpoint();
        });
        for (const auto end = Clock::now() + 5s; !has_the_lock && Clock::now() < end;)
            std::this_thread::sleep_for(1ms);
    };
    std::size_t i = 0;
    const auto write_until = [&](auto&& done) {
        for (; !done(); ++i)
            index.set("k" + std::to_string(i % 500), changing_value(i));
    };
    write_until([&] { return met || i * 8000 > too_much; });
    const auto met_at = i;
    const auto size = std::filesystem::file_size(wal);
    release = true;
    if (other_checkpoint.joinable())
        other_checkpoint.join();
    write_until([&] { return (i - met_at) * 8000 > 4 * size; });
    const auto size_after = std::filesystem::file_size(wal);
    index.close();
    during_wal_sync = during_database_sync = nullptr;
    REQUIRE(has_the_lock);
    REQUIRE(size_after < 4 * size); // about 8 with the 5 s
}

// The checkpoint that needs the write lock then does what it can without, but says
// BUSY as it does behind a long read: the store waited 5 s too, and a Cache didn't
// sync what was copied.
TEMPLATE_TEST_CASE("a big WAL starts again soon after a long transaction", "", Cache, Index)
{
    AutoCleanDirectory dir("sync");
    TestType(dir.path() / "s").close();
    const auto db = dir.path() / "s" / Cache::db_fname, wal = std::filesystem::path(db.string() + "-wal");
    OtherWriter other(db);
    const auto this_thread = std::this_thread::get_id();
    std::atomic<bool> in_transaction { false };
    bool expecting = true;
    int syncs_meanwhile = 0;
    during_wal_sync = [&] { // when a checkpoint starts
        if (in_transaction && std::this_thread::get_id() == this_thread)
            return;
        const int pages = other.write(); // so that it doesn't reach the end
        if (std::this_thread::get_id() != this_thread || !expecting || pages <= 16'000)
            return;
        // Now and no later: a store that isn't disturbed starts the WAL again here.
        other.begin();
        in_transaction = true;
    };
    during_database_sync = [&] {
        if (std::this_thread::get_id() == this_thread && in_transaction)
            ++syncs_meanwhile;
    };
    TestType store(dir.path() / "s");
    std::size_t i = 0;
    const auto write_until = [&](auto&& done) {
        for (; !done(); ++i)
            store.set("k" + std::to_string(i % 500), changing_value(i));
    };
    // Until it works: the transaction can begin a page too early, or the background
    // thread be reading just then, which rightly makes the store wait 5 s.
    while (syncs_meanwhile == 0 && i * 8000 <= too_much)
    {
        write_until([&] { return in_transaction || i * 8000 > too_much; });
        other.commit();
        in_transaction = false;
    }
    expecting = false;
    const auto met_at = i;
    const auto size = std::filesystem::file_size(wal);
    write_until([&] { return (i - met_at) * 8000 > 4 * size; });
    const auto size_after = std::filesystem::file_size(wal);
    store.close();
    during_wal_sync = during_database_sync = nullptr;
    REQUIRE(syncs_meanwhile > 0);
    REQUIRE(size_after < 4 * size);
}

// A real one, since it must act while SQLite holds its in-process mutex.
class OtherProcess
{
    std::mutex _mutex;
    int _orders[2], _answers[2];
    pid_t _pid;

    [[noreturn]] void _obey(const std::filesystem::path& path)
    {
        sqlite3* db = nullptr;
        int pages = 0;
        sqlite3_open(path.c_str(), &db);
        sqlite3_exec(db, "PRAGMA synchronous=OFF;", nullptr, nullptr, nullptr);
        sqlite3_wal_hook(db, [](void* pages, sqlite3*, const char*, int now) {
            *static_cast<int*>(pages) = now;
            return SQLITE_OK;
        }, &pages);
        const char* sql = nullptr;
        while (read(_orders[0], &sql, sizeof(sql)) == sizeof(sql)) // same addresses after a fork
        {
            sqlite3_exec(db, sql, nullptr, nullptr, nullptr);
            (void)!write(_answers[1], &pages, sizeof(pages));
        }
        _exit(0);
    }

public:
    explicit OtherProcess(const std::filesystem::path& db)
    {
        REQUIRE(pipe(_orders) == 0);
        REQUIRE(pipe(_answers) == 0);
        _pid = fork();
        if (_pid == 0)
        {
            close(_orders[1]);
            _obey(db);
        }
        close(_orders[0]);
        close(_answers[1]);
    }
    ~OtherProcess()
    {
        close(_orders[1]);
        close(_answers[0]);
        waitpid(_pid, nullptr, 0);
    }
    // Returns how much of the WAL is in use.
    int run(const char* sql)
    {
        std::lock_guard lock(_mutex);
        int pages = 0;
        (void)!write(_orders[1], &sql, sizeof(sql));
        (void)!read(_answers[0], &pages, sizeof(pages));
        return pages;
    }
};

static std::function<void(const struct flock&, int)> after_lock_call;

static int watched_fcntl(int fd, int command, void* argument)
{
    const int result = fcntl(fd, command, argument);
    if (command == F_SETLK && after_lock_call)
        after_lock_call(*static_cast<struct flock*>(argument), result);
    return result;
}

// Restarting the WAL resets the count of copied pages, which SQLite reads last: the
// store took it for nothing copied, and nobody synced the database. It also took it
// for a long read in the way, and let the WAL grow for 5 s.
TEST_CASE("a cache syncs what it copied, and carries on, even if the WAL starts again at once")
{
    constexpr auto write_a_page = "INSERT OR REPLACE INTO meta VALUES ('x', random());";
    constexpr int write_lock = 120, first_read_lock = 123; // offsets in the -shm file
    AutoCleanDirectory dir("sync");
    Cache(dir.path() / "s").close();
    OtherProcess other(dir.path() / "s" / Cache::db_fname);
    const auto this_thread = std::this_thread::get_id();
    enum { waiting, has_the_lock, refused_the_lock, started_again } state = waiting;
    bool synced = false;
    auto* const vfs = sqlite3_vfs_find(nullptr);
    during_wal_sync = [&] { // when a checkpoint starts
        const int pages = other.run(write_a_page); // so that it doesn't reach the end
        if (std::this_thread::get_id() != this_thread || state != waiting || pages <= 16'000)
            return;
        other.run("BEGIN IMMEDIATE;");
        state = has_the_lock;
    };
    after_lock_call = [&](const struct flock& lock, int result) {
        if (std::this_thread::get_id() != this_thread)
            return;
        if (state == has_the_lock && lock.l_start == write_lock && result != 0)
            state = refused_the_lock;
        else if (state == refused_the_lock && lock.l_start == first_read_lock && lock.l_type == F_UNLCK)
        { // it has copied everything, and not read the count yet
            other.run("COMMIT;");
            other.run(write_a_page);
            state = started_again;
        }
    };
    during_database_sync = [&] {
        if (std::this_thread::get_id() == this_thread && state == started_again)
            synced = true;
    };
    vfs->xSetSystemCall(vfs, "fcntl", reinterpret_cast<sqlite3_syscall_ptr>(watched_fcntl));
    Cache cache(dir.path() / "s");
    std::size_t written = 0;
    const auto write_a_value = [&] {
        cache.set("k" + std::to_string(written / 8000 % 500), changing_value(written / 8000));
        written += 8000;
    };
    while (state != started_again && written < too_much)
    {
        write_a_value();
        if (state == has_the_lock) // a page too early: the store didn't need the lock
        {
            other.run("COMMIT;");
            state = waiting;
        }
    }
    const bool synced_in_time = synced; // the next checkpoints and close() sync too
    const auto wal = std::filesystem::path((cache.path() / Cache::db_fname).string() + "-wal");
    const auto size = std::filesystem::file_size(wal);
    for (const auto end = written + 4 * size; written < end;)
        write_a_value();
    const auto size_after = std::filesystem::file_size(wal);
    cache.close();
    vfs->xSetSystemCall(vfs, "fcntl", nullptr);
    during_wal_sync = during_database_sync = nullptr;
    after_lock_call = nullptr;
    CAPTURE(written, size, size_after);
    REQUIRE(state == started_again);
    REQUIRE(synced_in_time);
    REQUIRE(size_after < 2 * size);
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
