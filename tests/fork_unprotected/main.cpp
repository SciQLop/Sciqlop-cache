#include <catch2/catch_all.hpp>
#include <catch2/catch_test_macros.hpp>

#include <cerrno>
#include <system_error>

#include "../common.hpp"
#include "sciqlop_cache/sciqlop_cache.hpp"

#ifndef __THROW // glibc declares it noexcept, others don't
#define __THROW
#endif

static int atfork_result = ENOMEM;

// Takes the place of the C library's in this executable, hence its own test.
extern "C" int pthread_atfork(void (*)(), void (*)(), void (*)()) __THROW
{
    return atfork_result;
}

TEST_CASE("a store that can't be protected against fork() is not opened")
{
    AutoCleanDirectory dir("fork_unprotected");
    REQUIRE_THROWS_AS(Cache(dir.path() / "c"), std::system_error);

    // The next one tries again.
    atfork_result = 0;
    Cache cache(dir.path() / "c");
    REQUIRE(cache.set("k", std::string("v")));
}
