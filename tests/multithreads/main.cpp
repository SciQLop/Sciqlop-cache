#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <future>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <vector>

#include <catch2/catch_all.hpp>
#include <catch2/catch_test_macros.hpp>

#include "../common.hpp"
#include "sciqlop_cache/database.hpp"
#include "sciqlop_cache/sciqlop_cache.hpp"
#include "sciqlop_cache/utils/time.hpp"

// The checks of Catch2 3.7 (Ubuntu's) are not thread safe: a thread returns what went
// wrong, and the main thread checks it.
std::string read_write_shared_cache(Cache& cache, const std::string& key,
                                    const std::vector<char>& value, int iterations)
{
    for (int i = 0; i < iterations; ++i)
    {
        if (!cache.set(key, value))
            return "could not set " + key;
        auto loaded_value = cache.get(key);
        if (!loaded_value.has_value())
            return "no value for " + key;
        if (loaded_value->size() != value.size()
            || std::memcmp(loaded_value->data(), value.data(), value.size()) != 0)
            return "wrong value for " + key;
    }
    return "";
}

std::string read_write_cache(std::filesystem::path db_path, const std::string& key,
                             const std::vector<char>& value, int iterations)
{
    Cache cache(db_path);
    // Multi-instance concurrent access can cause transient counter drift;
    // fix=true resyncs counters before we assert structural integrity.
    auto cr = cache.check(true);
    if (!cr.sqlite_integrity_ok || cr.dangling_rows != 0)
        return "damaged store";
    return read_write_shared_cache(cache, key, value, iterations);
}

void require_all_succeed(std::vector<std::future<std::string>>& threads)
{
    for (auto& t : threads)
        REQUIRE(t.get() == "");
}

SCENARIO("Testing time conversions", "[time]")
{
    AutoCleanDirectory db_path { "MultiThreadTest" };
    std::string test_key = "random/test";
    std::vector<char> original_value(128);
    std::generate(original_value.begin(), original_value.end(), std::rand);
    int thread_count = std::thread::hardware_concurrency() * 2;
    int iterations_per_thread = 1000;

    GIVEN("a cache accessed by multiple threads")
    {
        WHEN("multiple threads read and write to the cache concurrently")
        {
            std::vector<std::future<std::string>> threads;
            for (int i = 0; i < thread_count; ++i)
            {
                threads.push_back(std::async(std::launch::async, read_write_cache, db_path.path(),
                                             test_key + std::to_string(i), original_value,
                                             iterations_per_thread));
            }
            require_all_succeed(threads);

            THEN("the cache should remain consistent and correct")
            {
                Cache final_cache(db_path.path(), 1000);
                auto cr = final_cache.check(true);
                REQUIRE(cr.sqlite_integrity_ok);
                REQUIRE(cr.dangling_rows == 0);

                for (int i = 0; i < thread_count; ++i)
                {
                    auto loaded_value = final_cache.get(test_key + std::to_string(i));
                    REQUIRE(loaded_value.has_value());
                    REQUIRE(loaded_value->size() == original_value.size());
                    REQUIRE(std::memcmp(loaded_value->data(), original_value.data(),
                                        original_value.size())
                            == 0);
                }
            }
        }
    }
}

SCENARIO("Shared cache instance across threads", "[threads]")
{
    AutoCleanDirectory db_path { "SharedCacheTest" };
    std::vector<char> original_value(128);
    std::generate(original_value.begin(), original_value.end(), std::rand);
    int thread_count = std::thread::hardware_concurrency() * 2;
    int iterations_per_thread = 1000;

    GIVEN("a single cache instance shared by multiple threads")
    {
        Cache shared_cache(db_path.path());

        WHEN("multiple threads read and write concurrently")
        {
            std::vector<std::future<std::string>> threads;
            for (int i = 0; i < thread_count; ++i)
            {
                threads.push_back(std::async(std::launch::async, read_write_shared_cache,
                                             std::ref(shared_cache), "key/" + std::to_string(i),
                                             original_value, iterations_per_thread));
            }
            require_all_succeed(threads);

            THEN("all keys should be present and correct")
            {
                for (int i = 0; i < thread_count; ++i)
                {
                    auto loaded_value = shared_cache.get("key/" + std::to_string(i));
                    REQUIRE(loaded_value.has_value());
                    REQUIRE(loaded_value->size() == original_value.size());
                    REQUIRE(std::memcmp(loaded_value->data(), original_value.data(),
                                        original_value.size())
                            == 0);
                }
            }
        }
    }
}
