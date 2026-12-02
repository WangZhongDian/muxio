#include <muxio/muxio.hpp>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <memory>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

using namespace std::chrono_literals;
namespace mx = muxio;

static int g_fail = 0;

#define CHECK(condition)                                                       \
    do {                                                                       \
        if (!(condition)) {                                                    \
            std::printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #condition);   \
            ++g_fail;                                                          \
        }                                                                      \
    } while (0)

using Probe = mx::task<mx::expected<bool, mx::error_code>> (*)();
using IntHandle = mx::BlockingJoinHandle<mx::expected<int, mx::error_code>>;

static int blocking_free_function() { return 21; }

static mx::task<mx::expected<bool, mx::error_code>> basic_probe() {
    const auto caller = std::this_thread::get_id();
    std::atomic<bool> separate_thread{false};

    auto text = mx::spawn_blocking([caller, &separate_thread] {
        separate_thread.store(std::this_thread::get_id() != caller);
        return std::string{"blocked"};
    });
    if (!text) {
        co_return mx::fail(text.error());
    }
    auto text_result = co_await std::move(*text);
    if (!text_result) {
        co_return mx::fail(text_result.error());
    }
    if (*text_result != "blocked" || !separate_thread.load()) {
        co_return false;
    }

    auto nothing = mx::spawn_blocking([] { std::this_thread::sleep_for(1ms); });
    if (!nothing) {
        co_return mx::fail(nothing.error());
    }
    auto void_result = co_await std::move(*nothing);
    if (!void_result) {
        co_return mx::fail(void_result.error());
    }

    auto free_call = mx::spawn_blocking(blocking_free_function);
    if (!free_call) {
        co_return mx::fail(free_call.error());
    }
    auto free_result = co_await std::move(*free_call);
    if (!free_result || *free_result != 21) {
        co_return false;
    }

    auto owned = mx::spawn_blocking([] { return std::make_unique<int>(7); });
    if (!owned) {
        co_return mx::fail(owned.error());
    }
    auto owned_result = co_await std::move(*owned);
    if (!owned_result) {
        co_return mx::fail(owned_result.error());
    }
    if (*owned_result == nullptr || **owned_result != 7) {
        co_return false;
    }
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> parallelism_probe() {
    std::atomic<int> active{0};
    std::atomic<int> peak{0};
    std::atomic<int> started{0};
    std::array<IntHandle, 6> handles{};
    for (auto& handle : handles) {
        auto submitted = mx::spawn_blocking([&active, &peak, &started] {
            started.fetch_add(1);
            const int now = active.fetch_add(1) + 1;
            int observed = peak.load(std::memory_order_relaxed);
            while (now > observed &&
                   !peak.compare_exchange_weak(observed, now, std::memory_order_relaxed)) {
            }
            std::this_thread::sleep_for(30ms);
            active.fetch_sub(1);
            return now;
        });
        if (!submitted) {
            co_return mx::fail(submitted.error());
        }
        handle = std::move(*submitted);
    }
    for (auto& handle : handles) {
        auto result = co_await std::move(handle);
        if (!result) {
            co_return mx::fail(result.error());
        }
        if (*result < 1 || *result > 2) {
            co_return false;
        }
    }
    co_return started.load() == 6 && peak.load() == 2;
}

static mx::task<mx::expected<bool, mx::error_code>> keep_alive_probe() {
    auto handle = mx::spawn_blocking([] { return 1; });
    if (!handle) {
        co_return mx::fail(handle.error());
    }
    auto result = co_await std::move(*handle);
    if (!result) {
        co_return mx::fail(result.error());
    }
    mx::BlockingPool* pool = mx::t_runtime->blocking_pool();
    for (int attempt = 0; attempt < 200 && pool->thread_count() != 0; ++attempt) {
        auto slept = co_await mx::sleep_for(5ms);
        if (!slept) {
            co_return mx::fail(slept.error());
        }
    }
    co_return pool->thread_count() == 0 && pool->idle_threads() == 0;
}

static mx::task<mx::expected<bool, mx::error_code>> min_threads_probe() {
    auto handle = mx::spawn_blocking([] { return 1; });
    if (!handle) {
        co_return mx::fail(handle.error());
    }
    auto result = co_await std::move(*handle);
    if (!result) {
        co_return mx::fail(result.error());
    }
    mx::BlockingPool* pool = mx::t_runtime->blocking_pool();
    for (int attempt = 0; attempt < 40; ++attempt) {
        auto slept = co_await mx::sleep_for(5ms);
        if (!slept) {
            co_return mx::fail(slept.error());
        }
    }
    if (pool->thread_count() != 1 || pool->idle_threads() != 1) {
        co_return false;
    }
    auto again = mx::spawn_blocking([] { return 2; });
    if (!again) {
        co_return mx::fail(again.error());
    }
    auto second = co_await std::move(*again);
    if (!second) {
        co_return mx::fail(second.error());
    }
    co_return *second == 2;
}

static mx::task<mx::expected<int, mx::error_code>> abandoned_job(
    std::atomic<int>* completed) {
    auto handle = mx::spawn_blocking([completed] {
        std::this_thread::sleep_for(60ms);
        completed->fetch_add(1);
        return 9;
    });
    if (!handle) {
        co_return mx::fail(handle.error());
    }
    auto result = co_await std::move(*handle);
    if (!result) {
        co_return mx::fail(result.error());
    }
    co_return *result;
}

static mx::task<mx::expected<bool, mx::error_code>> cancellation_probe() {
    std::atomic<int> completed{0};
    auto timed = co_await mx::timeout(15ms, abandoned_job(&completed));
    if (timed || timed.error() != std::make_error_code(std::errc::timed_out)) {
        co_return false;
    }
    // The synchronous body cannot be stopped; it must still run to completion
    // while its abandoned result is destroyed by the worker.
    for (int attempt = 0; attempt < 200 && completed.load() == 0; ++attempt) {
        auto slept = co_await mx::sleep_for(5ms);
        if (!slept) {
            co_return mx::fail(slept.error());
        }
    }
    if (completed.load() != 1) {
        co_return false;
    }
    auto follow_up = mx::spawn_blocking([] { return 5; });
    if (!follow_up) {
        co_return mx::fail(follow_up.error());
    }
    auto result = co_await std::move(*follow_up);
    if (!result) {
        co_return mx::fail(result.error());
    }
    co_return *result == 5;
}

static mx::task<mx::expected<bool, mx::error_code>> stress_probe() {
    std::atomic<int> sum{0};
    std::vector<IntHandle> handles;
    handles.reserve(200);
    for (int i = 0; i < 200; ++i) {
        auto handle = mx::spawn_blocking([&sum, i] {
            sum.fetch_add(i, std::memory_order_relaxed);
            return i;
        });
        if (!handle) {
            co_return mx::fail(handle.error());
        }
        handles.push_back(std::move(*handle));
    }
    int total = 0;
    for (auto& handle : handles) {
        auto result = co_await std::move(handle);
        if (!result) {
            co_return mx::fail(result.error());
        }
        total += *result;
    }
    co_return total == (199 * 200) / 2 && sum.load() == (199 * 200) / 2;
}

static mx::task<mx::expected<bool, mx::error_code>> reused_runtime_probe() {
    auto handle = mx::spawn_blocking([] { return 3; });
    if (!handle) {
        co_return mx::fail(handle.error());
    }
    auto result = co_await std::move(*handle);
    if (!result) {
        co_return mx::fail(result.error());
    }
    co_return *result == 3;
}

template <typename Runtime>
static Runtime make_runtime() {
    if constexpr (std::same_as<Runtime, mx::LocalRuntime>) {
        return Runtime{};
    } else {
        return Runtime{mx::WorkStealingOptions{.worker_threads = 4}};
    }
}

template <typename Runtime>
static void check_case(const char* scheduler, const char* name, Probe probe,
                       mx::BlockingPoolOptions options) {
    Runtime runtime = make_runtime<Runtime>();
    auto configured = runtime.blocking_pool().configure(options);
    CHECK(configured.has_value());
    auto result = runtime.block_on(probe());
    if (!result) {
        std::printf("FAIL %s/%s runtime: %s\n", scheduler, name,
                    result.error().message().c_str());
        ++g_fail;
        return;
    }
    if (!*result) {
        std::printf("FAIL %s/%s behavior\n", scheduler, name);
        ++g_fail;
    }
}

int main() {
    // No active runtime: submission is rejected explicitly instead of returning
    // an invalid handle that could be mistaken for admitted work.
    auto rejected = mx::spawn_blocking([] { return 1; });
    CHECK(!rejected);
    CHECK(rejected.error() ==
          std::make_error_code(std::errc::operation_not_permitted));

    struct Case {
        const char* name;
        Probe probe;
        mx::BlockingPoolOptions options;
    };
    const Case cases[] = {
        {"basic", &basic_probe,
         {.max_threads = 4, .min_threads = 0, .keep_alive = 5000ms}},
        {"parallelism_limit", &parallelism_probe,
         {.max_threads = 2, .min_threads = 0, .keep_alive = 5000ms}},
        {"keep_alive_recycle", &keep_alive_probe,
         {.max_threads = 4, .min_threads = 0, .keep_alive = 20ms}},
        {"min_threads_kept", &min_threads_probe,
         {.max_threads = 4, .min_threads = 1, .keep_alive = 20ms}},
        {"cancellation_abandons_wait", &cancellation_probe,
         {.max_threads = 4, .min_threads = 0, .keep_alive = 5000ms}},
        {"stress", &stress_probe,
         {.max_threads = 8, .min_threads = 0, .keep_alive = 5000ms}},
    };

    for (const auto& test : cases) {
        check_case<mx::LocalRuntime>("local", test.name, test.probe, test.options);
        check_case<mx::Runtime<mx::WorkStealingScheduler>>(
            "ws4", test.name, test.probe, test.options);
    }

    // The pool is owned by the Runtime and survives sequential block_on calls.
    {
        mx::LocalRuntime runtime;
        auto first = runtime.block_on(reused_runtime_probe());
        CHECK(first && *first);
        auto second = runtime.block_on(reused_runtime_probe());
        CHECK(second && *second);
        // Completion accounting is published after the worker returns from
        // the user function, so allow the already-awakened task to finish.
        for (int attempt = 0;
             attempt < 200 && runtime.blocking_pool().completed_jobs() < 2; ++attempt) {
            std::this_thread::sleep_for(1ms);
        }
        CHECK(runtime.blocking_pool().completed_jobs() >= 2);
    }

    if (g_fail == 0) {
        std::printf("ALL BLOCKING POOL TESTS PASSED\n");
        return 0;
    }
    std::printf("FAILED (%d)\n", g_fail);
    return 1;
}
