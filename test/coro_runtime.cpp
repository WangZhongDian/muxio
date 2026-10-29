#include <muxio/muxio.hpp>

#include <chrono>
#include <cstdio>
#include <system_error>

using namespace std::chrono_literals;
namespace mx = muxio;

static int g_fail = 0;

#define CHECK(cond)                                                          \
    do {                                                                     \
        if (!(cond)) {                                                       \
            std::printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);      \
            ++g_fail;                                                        \
        }                                                                    \
    } while (0)

mx::task<int> answer() { co_return 42; }

mx::task<int> add_tasks() {
    auto a = co_await answer();
    MUXIO_CO_TRY(a);
    auto b = co_await answer();
    MUXIO_CO_TRY(b);
    co_return *a + *b;
}

mx::task<int> fail_now() { co_return mx::fail(std::errc::invalid_argument); }

mx::task<int> propagate() {
    auto r = co_await fail_now();
    MUXIO_CO_TRY(r);
    co_return *r;
}

mx::task<void> sleep_ms(int ms) {
    co_await mx::sleep_for(std::chrono::milliseconds{ms});
    co_return {};
}

mx::task<int> slow_ms(int ms) {
    co_await mx::sleep_for(std::chrono::milliseconds{ms});
    co_return 7;
}

mx::task<bool> test_timeout_success() {
    auto r = co_await mx::timeout(1s, answer());
    co_return r.has_value() && *r == 42;
}

mx::task<bool> test_timeout_expire() {
    auto r = co_await mx::timeout(10ms, slow_ms(1000));
    co_return !r.has_value() && r.error() == std::make_error_code(std::errc::timed_out);
}

mx::task<void> inc_after(int* c, int ms) {
    co_await mx::sleep_for(std::chrono::milliseconds{ms});
    ++*c;
    co_return {};
}

mx::task<int> test_spawn() {
    int counter = 0;
    auto h = mx::spawn(inc_after(&counter, 5));
    co_await mx::sleep_for(20ms);
    co_return counter;
}

mx::task<int> test_detach() {
    int counter = 0;
    mx::detach(inc_after(&counter, 5));
    co_await mx::sleep_for(20ms);
    co_return counter;
}

mx::task<int> test_many_sleeps() {
    int fired = 0;
    auto a = mx::spawn(inc_after(&fired, 3));
    auto b = mx::spawn(inc_after(&fired, 6));
    auto c = mx::spawn(inc_after(&fired, 9));
    co_await mx::sleep_for(30ms);
    co_return fired;
}

int main() {
    {
        auto r = mx::block_on(answer());
        CHECK(r.has_value());
        CHECK(r.value_or(-1) == 42);
    }
    {
        auto r = mx::block_on(add_tasks());
        CHECK(r.has_value() && *r == 84);
    }
    {
        auto r = mx::block_on(propagate());
        CHECK(!r.has_value());
        CHECK(r.error() == std::make_error_code(std::errc::invalid_argument));
    }
    {
        auto t0 = std::chrono::steady_clock::now();
        auto r = mx::block_on(sleep_ms(30));
        auto dt = std::chrono::steady_clock::now() - t0;
        CHECK(r.has_value());
        CHECK(dt >= 25ms);
        CHECK(dt < 200ms);
    }
    {
        auto r = mx::block_on(test_timeout_success());
        CHECK(r.has_value() && *r);
    }
    {
        auto r = mx::block_on(test_timeout_expire());
        CHECK(r.has_value() && *r);
    }
    {
        auto r = mx::block_on(test_spawn());
        CHECK(r.has_value() && *r == 1);
    }
    {
        auto r = mx::block_on(test_detach());
        CHECK(r.has_value() && *r == 1);
    }
    {
        auto r = mx::block_on(test_many_sleeps());
        CHECK(r.has_value() && *r == 3);
    }

    if (g_fail == 0) {
        std::printf("ALL PASSED\n");
        return 0;
    }
    std::printf("FAILED (%d)\n", g_fail);
    return 1;
}
