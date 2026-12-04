#include <muxio/muxio.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <utility>
#include <vector>

namespace mx = muxio;
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

namespace {

void print_section(const char* title) {
    std::printf("\n================================================================================\n");
    std::printf(" %s\n", title);
    std::printf("================================================================================\n");
}

mx::task<mx::status<mx::error_code>> sleep_task(std::chrono::nanoseconds delay,
                                                std::atomic<std::size_t>& fired) {
    auto slept = co_await mx::sleep_for(delay);
    if (!slept) {
        co_return mx::fail(std::move(slept).error());
    }
    fired.fetch_add(1, std::memory_order_relaxed);
    co_return mx::status<mx::error_code>{};
}

template <mx::Scheduler S>
bool run_concurrent_timer_burst(const char* label,
                                mx::Runtime<S>& runtime,
                                std::size_t count,
                                bool staggered) {
    std::atomic<std::size_t> fired{0};

    auto driver = [&]() -> mx::task<mx::status<mx::error_code>> {
        std::vector<mx::JoinHandle<mx::status<mx::error_code>>> handles;
        handles.reserve(count);

        for (std::size_t i = 0; i < count; ++i) {
            // Scramble deadlines with a multiplicative hash when staggered.
            const std::uint64_t bucket_us =
                staggered ? (200ULL + ((i * 2654435761ULL) % 2800ULL)) : 1000ULL;
            auto submitted = mx::spawn(sleep_task(std::chrono::microseconds{bucket_us}, fired));
            if (!submitted) {
                for (auto& child : handles) {
                    child.cancel();
                }
                for (auto& child : handles) {
                    (void)co_await std::move(child);
                }
                co_return mx::fail(submitted.error());
            }
            handles.push_back(std::move(*submitted));
        }

        for (std::size_t i = 0; i < count; ++i) {
            auto r = co_await std::move(handles[i]);
            if (!r) {
                co_return mx::fail(std::move(r).error());
            }
        }
        co_return mx::status<mx::error_code>{};
    };

    const auto t0 = Clock::now();
    auto res = runtime.block_on(driver());
    const auto t1 = Clock::now();

    if (!res || fired.load(std::memory_order_acquire) != count) {
        std::printf("  [FAIL] %s timer burst failed\n", label);
        return false;
    }

    const double total_ns = std::chrono::duration<double, std::nano>(t1 - t0).count();
    std::printf("  %-34s | %6zu timers | %8.2f ms | %7.1f ns/timer | %8.2f K timers/s\n",
                label, count, total_ns / 1e6, total_ns / static_cast<double>(count),
                (static_cast<double>(count) * 1e6) / total_ns);
    return true;
}

template <mx::Scheduler S>
bool run_timer_cancel_storm(const char* label, mx::Runtime<S>& runtime, std::size_t count) {
    std::atomic<std::size_t> cancelled_count{0};
    double arm_ms = 0.0;
    double cancel_ms = 0.0;

    auto sleeper = [&](std::chrono::nanoseconds d) -> mx::task<mx::status<mx::error_code>> {
        auto r = co_await mx::sleep_for(d);
        if (!r) {
            if (r.error() == std::errc::operation_canceled) {
                cancelled_count.fetch_add(1, std::memory_order_relaxed);
            }
            co_return mx::fail(std::move(r).error());
        }
        co_return mx::status<mx::error_code>{};
    };

    auto driver = [&]() -> mx::task<mx::status<mx::error_code>> {
        std::vector<mx::JoinHandle<mx::status<mx::error_code>>> handles;
        handles.reserve(count);

        const auto t0 = Clock::now();
        for (std::size_t i = 0; i < count; ++i) {
            const std::uint64_t delay_ms = 30'000ULL + ((i * 40503ULL) % 30'000ULL);
            auto submitted = mx::spawn(sleeper(std::chrono::milliseconds{delay_ms}));
            if (!submitted) {
                for (auto& child : handles) {
                    child.cancel();
                }
                for (auto& child : handles) {
                    (void)co_await std::move(child);
                }
                co_return mx::fail(submitted.error());
            }
            handles.push_back(std::move(*submitted));
        }
        auto y = co_await mx::yield_now();
        if (!y) {
            co_return mx::fail(std::move(y).error());
        }
        const auto t1 = Clock::now();
        arm_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();

        // Cancel in non-sequential order to exercise O(log n) indexed heap removal.
        const auto t2 = Clock::now();
        for (std::size_t i = 0; i < count; ++i) {
            const std::size_t idx = (i * 7919ULL) % count;
            handles[idx].cancel();
        }
        for (std::size_t i = 0; i < count; ++i) {
            auto r = co_await std::move(handles[i]);
            if (r) {
                co_return mx::fail(std::errc::state_not_recoverable);
            }
        }
        const auto t3 = Clock::now();
        cancel_ms = std::chrono::duration<double, std::milli>(t3 - t2).count();
        co_return mx::status<mx::error_code>{};
    };

    auto res = runtime.block_on(driver());
    if (!res || cancelled_count.load(std::memory_order_acquire) != count) {
        std::printf("  [FAIL] %s timer cancellation storm failed (cancelled=%zu/%zu)\n",
                    label, cancelled_count.load(), count);
        return false;
    }

    std::printf("  %-34s | %6zu timers | arm: %7.2f ms (%6.1f ns/op) | cancel+join: %7.2f ms (%6.1f ns/op)\n",
                label, count, arm_ms, (arm_ms * 1e6) / static_cast<double>(count),
                cancel_ms, (cancel_ms * 1e6) / static_cast<double>(count));
    return true;
}

mx::task<mx::expected<int, mx::error_code>> fast_timed_action(int v) {
    auto y = co_await mx::yield_now();
    if (!y) {
        co_return mx::fail(std::move(y).error());
    }
    co_return v + 1;
}

mx::task<mx::expected<int, mx::error_code>> slow_timed_action() {
    auto s = co_await mx::sleep_for(10s);
    if (!s) {
        co_return mx::fail(std::move(s).error());
    }
    co_return 1;
}

bool run_timeout_benchmarks() {
    print_section("4. muxio::timeout() Fast-Path Arm/Disarm & Expiration Storm");

    // 4A. Fast-path: 5,000 sequential timeout calls that complete without expiring
    {
        constexpr std::size_t count = 5'000;
        mx::LocalRuntime runtime;

        auto driver = [&]() -> mx::task<mx::status<mx::error_code>> {
            std::size_t sum = 0;
            for (std::size_t i = 0; i < count; ++i) {
                auto r = co_await mx::timeout(100ms, fast_timed_action(static_cast<int>(i)));
                if (!r) {
                    co_return mx::fail(std::move(r).error());
                }
                sum += static_cast<std::size_t>(*r);
            }
            if (sum != (count * (count + 1)) / 2) {
                co_return mx::fail(std::errc::state_not_recoverable);
            }
            co_return mx::status<mx::error_code>{};
        };

        const auto t0 = Clock::now();
        auto res = runtime.block_on(driver());
        const auto t1 = Clock::now();
        if (!res) {
            std::printf("  [FAIL] timeout fast-path failed\n");
            return false;
        }
        const double total_ns = std::chrono::duration<double, std::nano>(t1 - t0).count();
        std::printf("  %-34s | %6zu calls  | %8.2f ms | %7.1f ns/call  | %8.2f K calls/s\n",
                    "timeout() fast-path (Local)", count, total_ns / 1e6,
                    total_ns / static_cast<double>(count),
                    (static_cast<double>(count) * 1e6) / total_ns);
    }

    // 4B. Expiration storm: 2,000 concurrent timeout wrappers expiring at ~1ms
    {
        constexpr std::size_t count = 2'000;
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 4}};
        std::atomic<std::size_t> timed_out_count{0};

        auto worker = [&]() -> mx::task<mx::status<mx::error_code>> {
            auto r = co_await mx::timeout(1ms, slow_timed_action());
            if (!r && r.error() == std::errc::timed_out) {
                timed_out_count.fetch_add(1, std::memory_order_relaxed);
                co_return mx::status<mx::error_code>{};
            }
            co_return mx::fail(std::errc::state_not_recoverable);
        };

        auto driver = [&]() -> mx::task<mx::status<mx::error_code>> {
            std::vector<mx::JoinHandle<mx::status<mx::error_code>>> handles;
            handles.reserve(count);
            for (std::size_t i = 0; i < count; ++i) {
                auto submitted = mx::spawn(worker());
                if (!submitted) {
                    for (auto& child : handles) {
                        child.cancel();
                    }
                    for (auto& child : handles) {
                        (void)co_await std::move(child);
                    }
                    co_return mx::fail(submitted.error());
                }
                handles.push_back(std::move(*submitted));
            }
            for (std::size_t i = 0; i < count; ++i) {
                auto r = co_await std::move(handles[i]);
                if (!r) {
                    co_return mx::fail(std::move(r).error());
                }
            }
            co_return mx::status<mx::error_code>{};
        };

        const auto t0 = Clock::now();
        auto res = runtime.block_on(driver());
        const auto t1 = Clock::now();
        if (!res || timed_out_count.load(std::memory_order_acquire) != count) {
            std::printf("  [FAIL] timeout expiration storm failed\n");
            return false;
        }
        const double total_ns = std::chrono::duration<double, std::nano>(t1 - t0).count();
        std::printf("  %-34s | %6zu tasks  | %8.2f ms | %7.1f ns/task  | %8.2f K expirations/s\n",
                    "timeout() expiration storm (4W)", count, total_ns / 1e6,
                    total_ns / static_cast<double>(count),
                    (static_cast<double>(count) * 1e6) / total_ns);
    }

    return true;
}

} // namespace

int main() {
    std::printf("Muxio Timer Heap, 10k Concurrent Timers & O(log n) Cancellation Suite\n");

    constexpr std::size_t N = 10'000;

    print_section("1. 10,000 Concurrent Timers Same-Deadline Burst (1ms)");
    {
        mx::LocalRuntime local_rt;
        mx::DefaultRuntime ws4_rt{mx::WorkStealingOptions{.worker_threads = 4}};
        if (!run_concurrent_timer_burst("LocalRuntime (10k @ 1ms)", local_rt, N, false) ||
            !run_concurrent_timer_burst("WorkStealing 4W (10k @ 1ms)", ws4_rt, N, false)) {
            return 1;
        }
    }

    print_section("2. 10,000 Concurrent Staggered Timers (Scrambled 0.2ms .. 3.0ms)");
    {
        mx::LocalRuntime local_rt;
        mx::DefaultRuntime ws4_rt{mx::WorkStealingOptions{.worker_threads = 4}};
        if (!run_concurrent_timer_burst("LocalRuntime (10k staggered)", local_rt, N, true) ||
            !run_concurrent_timer_burst("WorkStealing 4W (10k staggered)", ws4_rt, N, true)) {
            return 1;
        }
    }

    print_section("3. 10,000 Concurrent Timers O(log n) Scrambled Cancellation Storm");
    {
        mx::LocalRuntime local_rt;
        mx::DefaultRuntime ws4_rt{mx::WorkStealingOptions{.worker_threads = 4}};
        if (!run_timer_cancel_storm("LocalRuntime (10k cancel)", local_rt, N) ||
            !run_timer_cancel_storm("WorkStealing 4W (10k cancel)", ws4_rt, N)) {
            return 1;
        }
    }

    if (!run_timeout_benchmarks()) {
        return 1;
    }

    return 0;
}
