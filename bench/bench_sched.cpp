#include <muxio/muxio.hpp>

#include <atomic>
#include <chrono>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <thread>
#include <utility>
#include <vector>

namespace mx = muxio;
using Clock = std::chrono::steady_clock;

namespace {

void print_section(const char* title) {
    std::printf("\n================================================================================\n");
    std::printf(" %s\n", title);
    std::printf("================================================================================\n");
}

mx::task<mx::expected<std::size_t, mx::error_code>> trivial_child(std::size_t id) {
    co_return id + 1;
}

mx::task<mx::status<mx::error_code>> spawn_join_wave_driver(std::size_t count,
                                                            std::uint64_t& sum_out) {
    std::vector<mx::JoinHandle<mx::expected<std::size_t, mx::error_code>>> handles;
    handles.reserve(count);

    for (std::size_t i = 0; i < count; ++i) {
        auto submitted = mx::spawn(trivial_child(i));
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

    std::uint64_t sum = 0;
    for (std::size_t i = 0; i < count; ++i) {
        auto outer = co_await std::move(handles[i]);
        if (!outer) {
            co_return mx::fail(std::move(outer).error());
        }
        sum += *outer;
    }
    sum_out = sum;
    co_return mx::status<mx::error_code>{};
}

template <mx::Scheduler S>
bool run_spawn_join_bench(const char* label, mx::Runtime<S>& runtime, std::size_t count) {
    std::uint64_t sum = 0;
    const std::uint64_t expected = (static_cast<std::uint64_t>(count) * (count + 1)) / 2;

    const auto t0 = Clock::now();
    auto res = runtime.block_on(spawn_join_wave_driver(count, sum));
    const auto t1 = Clock::now();
    if (!res || sum != expected) {
        std::printf("  [FAIL] %s spawn+join wave failed\n", label);
        return false;
    }

    const double total_ns = std::chrono::duration<double, std::nano>(t1 - t0).count();
    const double ns_per_task = total_ns / static_cast<double>(count);
    const double tasks_per_sec = (static_cast<double>(count) * 1e9) / total_ns;
    std::printf("  %-28s | %7zu tasks | %8.2f ms | %7.1f ns/task | %9.2f K tasks/s\n",
                label, count, total_ns / 1e6, ns_per_task, tasks_per_sec / 1e3);
    return true;
}

mx::task<mx::status<mx::error_code>> detached_worker(std::atomic<std::size_t>& completed) {
    auto y = co_await mx::yield_now();
    if (!y) {
        co_return mx::fail(std::move(y).error());
    }
    completed.fetch_add(1, std::memory_order_relaxed);
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> detached_storm_driver(std::size_t count,
                                                           std::atomic<std::size_t>& completed) {
    for (std::size_t i = 0; i < count; ++i) {
        auto detached = mx::detach(detached_worker(completed));
        if (!detached) {
            co_return mx::fail(detached.error());
        }
    }
    co_return mx::status<mx::error_code>{};
}

template <mx::Scheduler S>
bool run_detached_storm_bench(const char* label, mx::Runtime<S>& runtime, std::size_t count) {
    std::atomic<std::size_t> completed{0};
    const auto t0 = Clock::now();
    auto res = runtime.block_on(detached_storm_driver(count, completed));
    const auto t1 = Clock::now();
    if (!res || completed.load(std::memory_order_acquire) != count) {
        std::printf("  [FAIL] %s detached storm failed\n", label);
        return false;
    }

    const double total_ns = std::chrono::duration<double, std::nano>(t1 - t0).count();
    const double ns_per_task = total_ns / static_cast<double>(count);
    const double tasks_per_sec = (static_cast<double>(count) * 1e9) / total_ns;
    std::printf("  %-28s | %7zu tasks | %8.2f ms | %7.1f ns/task | %9.2f K tasks/s\n",
                label, count, total_ns / 1e6, ns_per_task, tasks_per_sec / 1e3);
    return true;
}

mx::task<mx::status<mx::error_code>> yield_storm_worker(std::size_t yields,
                                                        std::atomic<std::size_t>& total_yields) {
    for (std::size_t i = 0; i < yields; ++i) {
        auto y = co_await mx::yield_now();
        if (!y) {
            co_return mx::fail(std::move(y).error());
        }
    }
    total_yields.fetch_add(yields, std::memory_order_relaxed);
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> yield_storm_driver(std::size_t coros,
                                                        std::size_t yields_per_coro,
                                                        std::atomic<std::size_t>& total_yields) {
    std::vector<mx::JoinHandle<mx::status<mx::error_code>>> handles;
    handles.reserve(coros);
    for (std::size_t i = 0; i < coros; ++i) {
        auto submitted = mx::spawn(yield_storm_worker(yields_per_coro, total_yields));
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
    for (std::size_t i = 0; i < coros; ++i) {
        auto r = co_await std::move(handles[i]);
        if (!r) {
            co_return mx::fail(std::move(r).error());
        }
    }
    co_return mx::status<mx::error_code>{};
}

template <mx::Scheduler S>
bool run_yield_storm_bench(const char* label,
                           mx::Runtime<S>& runtime,
                           std::size_t coros,
                           std::size_t yields_per_coro) {
    std::atomic<std::size_t> total_yields{0};
    const std::size_t expected = coros * yields_per_coro;

    const auto t0 = Clock::now();
    auto res = runtime.block_on(yield_storm_driver(coros, yields_per_coro, total_yields));
    const auto t1 = Clock::now();
    if (!res || total_yields.load(std::memory_order_acquire) != expected) {
        std::printf("  [FAIL] %s yield storm failed\n", label);
        return false;
    }

    const double total_ns = std::chrono::duration<double, std::nano>(t1 - t0).count();
    const double ns_per_switch = total_ns / static_cast<double>(expected);
    const double switches_per_sec = (static_cast<double>(expected) * 1e9) / total_ns;
    std::printf("  %-28s | %5zu x %-4zu (%7zu switches) | %8.2f ms | %6.1f ns/switch | %7.2f M switches/s\n",
                label, coros, yields_per_coro, expected, total_ns / 1e6, ns_per_switch,
                switches_per_sec / 1e6);
    return true;
}

mx::task<std::size_t> deep_symmetric_chain(std::size_t depth) {
    if (depth == 0) {
        co_return 0;
    }
    const std::size_t inner = co_await deep_symmetric_chain(depth - 1);
    co_return inner + 1;
}

bool run_deep_chain_bench() {
    print_section("4. Deep Nested co_await Chain (Symmetric Transfer Stress, Depth = 10,000)");
    constexpr std::size_t depth = 10'000;
    constexpr std::size_t rounds = 20;

    mx::LocalRuntime runtime;
    const auto t0 = Clock::now();
    for (std::size_t r = 0; r < rounds; ++r) {
        auto res = runtime.block_on(deep_symmetric_chain(depth));
        if (!res || *res != depth) {
            std::printf("  [FAIL] deep symmetric transfer chain failed\n");
            return false;
        }
    }
    const auto t1 = Clock::now();

    const std::size_t total_calls = depth * rounds;
    const double total_ns = std::chrono::duration<double, std::nano>(t1 - t0).count();
    std::printf("  Depth %-6zu x %-3zu rounds (%zu nested calls) | %8.2f ms | %6.1f ns/call | %7.2f M calls/s\n",
                depth, rounds, total_calls, total_ns / 1e6,
                total_ns / static_cast<double>(total_calls),
                (static_cast<double>(total_calls) * 1e3) / total_ns);
    return true;
}

mx::task<mx::status<mx::error_code>> foreign_submitted_task(
    std::atomic<std::size_t>& completed,
    std::size_t target,
    mx::sync::Event& done_event) {
    if (completed.fetch_add(1, std::memory_order_acq_rel) + 1 == target) {
        done_event.set();
    }
    co_return mx::status<mx::error_code>{};
}

template <mx::Scheduler S>
bool run_foreign_injection_bench(const char* label,
                                 mx::Runtime<S>& runtime,
                                 std::size_t producer_threads,
                                 std::size_t tasks_per_thread) {
    const std::size_t total_tasks = producer_threads * tasks_per_thread;
    std::atomic<std::size_t> completed{0};
    std::atomic<bool> start_flag{false};
    std::atomic<bool> submission_failed{false};
    mx::sync::Event done_event;
    mx::RuntimeHandle handle = runtime.handle();

    std::vector<std::thread> producers;
    producers.reserve(producer_threads);

    auto coordinator = [&]() -> mx::task<mx::status<mx::error_code>> {
        for (std::size_t t = 0; t < producer_threads; ++t) {
            producers.emplace_back([&, tasks_per_thread]() noexcept {
                while (!start_flag.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                for (std::size_t i = 0; i < tasks_per_thread; ++i) {
                    auto submitted = handle.spawn_detached(
                        foreign_submitted_task(completed, total_tasks, done_event));
                    if (!submitted) {
                        submission_failed.store(true, std::memory_order_release);
                        done_event.set();
                        return;
                    }
                }
            });
        }
        start_flag.store(true, std::memory_order_release);
        auto waited = co_await done_event.wait();
        if (!waited) {
            co_return mx::fail(std::move(waited).error());
        }
        if (submission_failed.load(std::memory_order_acquire)) {
            co_return mx::fail(std::errc::operation_canceled);
        }
        co_return mx::status<mx::error_code>{};
    };

    const auto t0 = Clock::now();
    auto res = runtime.block_on(coordinator());
    const auto t1 = Clock::now();

    for (auto& th : producers) {
        if (th.joinable()) {
            th.join();
        }
    }

    if (!res || completed.load(std::memory_order_acquire) != total_tasks) {
        std::printf("  [FAIL] %s foreign injection failed\n", label);
        return false;
    }

    const double total_ns = std::chrono::duration<double, std::nano>(t1 - t0).count();
    std::printf("  %-28s | %2zu threads x %5zu (%6zu tasks) | %8.2f ms | %7.1f ns/task | %8.2f K tasks/s\n",
                label, producer_threads, tasks_per_thread, total_tasks,
                total_ns / 1e6, total_ns / static_cast<double>(total_tasks),
                (static_cast<double>(total_tasks) * 1e6) / total_ns);
    return true;
}

} // namespace

int main() {
    std::printf("Muxio Scheduler & Coroutine Throughput / Stress Suite\n");

    constexpr std::size_t N = 10'000;

    print_section("1. 10,000 Coroutine Spawn + Join Wave Throughput");
    {
        mx::LocalRuntime local_rt;
        mx::DefaultRuntime ws1_rt{mx::WorkStealingOptions{.worker_threads = 1}};
        mx::DefaultRuntime ws2_rt{mx::WorkStealingOptions{.worker_threads = 2}};
        mx::DefaultRuntime ws4_rt{mx::WorkStealingOptions{.worker_threads = 4}};
        mx::DefaultRuntime ws_auto_rt{};

        if (!run_spawn_join_bench("LocalRuntime (1T)", local_rt, N) ||
            !run_spawn_join_bench("WorkStealing (1 worker)", ws1_rt, N) ||
            !run_spawn_join_bench("WorkStealing (2 workers)", ws2_rt, N) ||
            !run_spawn_join_bench("WorkStealing (4 workers)", ws4_rt, N) ||
            !run_spawn_join_bench("WorkStealing (auto cores)", ws_auto_rt, N)) {
            return 1;
        }
    }

    print_section("2. 10,000 & 50,000 Detached Coroutine Fan-Out Storm (with 1 yield each)");
    {
        mx::LocalRuntime local_rt;
        mx::DefaultRuntime ws1_rt{mx::WorkStealingOptions{.worker_threads = 1}};
        mx::DefaultRuntime ws4_rt{mx::WorkStealingOptions{.worker_threads = 4}};

        if (!run_detached_storm_bench("LocalRuntime (10k detached)", local_rt, 10'000) ||
            !run_detached_storm_bench("WorkStealing 1W (10k)", ws1_rt, 10'000) ||
            !run_detached_storm_bench("WorkStealing 4W (10k)", ws4_rt, 10'000) ||
            !run_detached_storm_bench("LocalRuntime (50k detached)", local_rt, 50'000) ||
            !run_detached_storm_bench("WorkStealing 4W (50k)", ws4_rt, 50'000)) {
            return 1;
        }
    }

    print_section("3. 10,000 Concurrent Coroutines Yield Storm (10,000 coros x 100 yields = 1M switches)");
    {
        mx::LocalRuntime local_rt;
        mx::DefaultRuntime ws1_rt{mx::WorkStealingOptions{.worker_threads = 1}};
        mx::DefaultRuntime ws2_rt{mx::WorkStealingOptions{.worker_threads = 2}};
        mx::DefaultRuntime ws4_rt{mx::WorkStealingOptions{.worker_threads = 4}};
        mx::DefaultRuntime ws_auto_rt{};

        if (!run_yield_storm_bench("LocalRuntime (1T)", local_rt, 10'000, 100) ||
            !run_yield_storm_bench("WorkStealing (1 worker)", ws1_rt, 10'000, 100) ||
            !run_yield_storm_bench("WorkStealing (2 workers)", ws2_rt, 10'000, 100) ||
            !run_yield_storm_bench("WorkStealing (4 workers)", ws4_rt, 10'000, 100) ||
            !run_yield_storm_bench("WorkStealing (auto cores)", ws_auto_rt, 10'000, 100)) {
            return 1;
        }
    }

    if (!run_deep_chain_bench()) {
        return 1;
    }

    print_section("5. Foreign Thread Injection Stress (RuntimeHandle::spawn_detached, 10,000 tasks)");
    {
        mx::LocalRuntime local_rt;
        mx::DefaultRuntime ws4_rt{mx::WorkStealingOptions{.worker_threads = 4}};

        if (!run_foreign_injection_bench("LocalRuntime <- 4 foreign T", local_rt, 4, 2'500) ||
            !run_foreign_injection_bench("WorkStealing 4W <- 4 foreign T", ws4_rt, 4, 2'500)) {
            return 1;
        }
    }

    return 0;
}
