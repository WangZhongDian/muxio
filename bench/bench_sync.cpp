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

namespace {

void print_section(const char* title) {
    std::printf("\n================================================================================\n");
    std::printf(" %s\n", title);
    std::printf("================================================================================\n");
}

void update_max(std::atomic<std::size_t>& target, std::size_t candidate) noexcept {
    std::size_t prev = target.load(std::memory_order_relaxed);
    while (candidate > prev &&
           !target.compare_exchange_weak(prev, candidate, std::memory_order_relaxed)) {
    }
}

// ---------------------------------------------------------------------------
// 1. sync::Mutex Uncontended & High-Contention Stress
// ---------------------------------------------------------------------------

mx::task<mx::status<mx::error_code>> uncontended_mutex_loop(mx::sync::Mutex& mtx,
                                                            std::size_t iterations,
                                                            std::size_t& counter) {
    for (std::size_t i = 0; i < iterations; ++i) {
        auto locked = co_await mtx.lock();
        if (!locked) {
            co_return mx::fail(std::move(locked).error());
        }
        auto guard = std::move(*locked);
        ++counter;
    }
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> contended_mutex_worker(mx::sync::Mutex& mtx,
                                                            std::size_t loops,
                                                            std::size_t& counter) {
    for (std::size_t i = 0; i < loops; ++i) {
        auto locked = co_await mtx.lock();
        if (!locked) {
            co_return mx::fail(std::move(locked).error());
        }
        auto guard = std::move(*locked);
        ++counter;
        auto y = co_await mx::yield_now();
        if (!y) {
            co_return mx::fail(std::move(y).error());
        }
    }
    co_return mx::status<mx::error_code>{};
}

template <mx::Scheduler S>
bool run_mutex_contention(const char* label,
                          mx::Runtime<S>& runtime,
                          std::size_t coros,
                          std::size_t loops_per_coro) {
    mx::sync::Mutex mtx;
    std::size_t counter = 0;
    const std::size_t total_ops = coros * loops_per_coro;

    auto driver = [&]() -> mx::task<mx::status<mx::error_code>> {
        std::vector<mx::JoinHandle<mx::status<mx::error_code>>> handles;
        handles.reserve(coros);
        for (std::size_t i = 0; i < coros; ++i) {
            auto submitted = mx::spawn(contended_mutex_worker(mtx, loops_per_coro, counter));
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
    };

    const auto t0 = Clock::now();
    auto res = runtime.block_on(driver());
    const auto t1 = Clock::now();
    if (!res || counter != total_ops) {
        std::printf("  [FAIL] %s mutex contention failed (counter=%zu/%zu)\n",
                    label, counter, total_ops);
        return false;
    }

    const double total_ns = std::chrono::duration<double, std::nano>(t1 - t0).count();
    std::printf("  %-34s | %5zu coros x %2zu (%6zu locks) | %8.2f ms | %7.1f ns/lock | %8.2f K locks/s\n",
                label, coros, loops_per_coro, total_ops, total_ns / 1e6,
                total_ns / static_cast<double>(total_ops),
                (static_cast<double>(total_ops) * 1e6) / total_ns);
    return true;
}

// ---------------------------------------------------------------------------
// 2. sync::Semaphore Concurrency Limiter Stress
// ---------------------------------------------------------------------------

mx::task<mx::status<mx::error_code>> semaphore_worker(mx::sync::Semaphore& sem,
                                                      std::atomic<std::size_t>& active,
                                                      std::atomic<std::size_t>& peak_active,
                                                      std::atomic<std::size_t>& completed) {
    auto acq = co_await sem.acquire();
    if (!acq) {
        co_return mx::fail(std::move(acq).error());
    }
    auto permit = std::move(*acq);

    const std::size_t cur = active.fetch_add(1, std::memory_order_acq_rel) + 1;
    update_max(peak_active, cur);

    auto y = co_await mx::yield_now();
    active.fetch_sub(1, std::memory_order_acq_rel);
    if (!y) {
        co_return mx::fail(std::move(y).error());
    }

    completed.fetch_add(1, std::memory_order_relaxed);
    co_return mx::status<mx::error_code>{};
}

template <mx::Scheduler S>
bool run_semaphore_stress(const char* label,
                          mx::Runtime<S>& runtime,
                          std::size_t coros,
                          std::size_t permits) {
    mx::sync::Semaphore sem{permits};
    std::atomic<std::size_t> active{0};
    std::atomic<std::size_t> peak_active{0};
    std::atomic<std::size_t> completed{0};

    auto driver = [&]() -> mx::task<mx::status<mx::error_code>> {
        std::vector<mx::JoinHandle<mx::status<mx::error_code>>> handles;
        handles.reserve(coros);
        for (std::size_t i = 0; i < coros; ++i) {
            auto submitted = mx::spawn(semaphore_worker(sem, active, peak_active, completed));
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
    };

    const auto t0 = Clock::now();
    auto res = runtime.block_on(driver());
    const auto t1 = Clock::now();

    if (!res || completed.load() != coros || peak_active.load() > permits) {
        std::printf("  [FAIL] %s semaphore stress failed (completed=%zu, peak=%zu/%zu)\n",
                    label, completed.load(), peak_active.load(), permits);
        return false;
    }

    const double total_ns = std::chrono::duration<double, std::nano>(t1 - t0).count();
    std::printf("  %-34s | %6zu coros (cap=%2zu, peak=%2zu) | %8.2f ms | %7.1f ns/acq  | %8.2f K acq/s\n",
                label, coros, permits, peak_active.load(), total_ns / 1e6,
                total_ns / static_cast<double>(coros),
                (static_cast<double>(coros) * 1e6) / total_ns);
    return true;
}

// ---------------------------------------------------------------------------
// 3. sync::RwLock Read/Write Mixed Contention Stress
// ---------------------------------------------------------------------------

mx::task<mx::status<mx::error_code>> rwlock_worker(mx::sync::RwLock& rw,
                                                   std::size_t id,
                                                   std::size_t ops,
                                                   std::size_t write_every,
                                                   std::atomic<std::size_t>& active_readers,
                                                   std::atomic<bool>& writer_active,
                                                   std::uint64_t& shared_value,
                                                   std::atomic<std::uint64_t>& observed_sum) {
    for (std::size_t step = 0; step < ops; ++step) {
        const bool is_write = ((id + step) % write_every == 0);
        if (is_write) {
            auto wl = co_await rw.write_lock();
            if (!wl) {
                co_return mx::fail(std::move(wl).error());
            }
            auto guard = std::move(*wl);
            if (writer_active.exchange(true, std::memory_order_acq_rel) ||
                active_readers.load(std::memory_order_acquire) != 0) {
                co_return mx::fail(std::errc::state_not_recoverable);
            }
            ++shared_value;
            writer_active.store(false, std::memory_order_release);
        } else {
            auto rl = co_await rw.read_lock();
            if (!rl) {
                co_return mx::fail(std::move(rl).error());
            }
            auto guard = std::move(*rl);
            active_readers.fetch_add(1, std::memory_order_acq_rel);
            if (writer_active.load(std::memory_order_acquire)) {
                active_readers.fetch_sub(1, std::memory_order_acq_rel);
                co_return mx::fail(std::errc::state_not_recoverable);
            }
            observed_sum.fetch_add(shared_value, std::memory_order_relaxed);
            active_readers.fetch_sub(1, std::memory_order_acq_rel);
        }
    }
    co_return mx::status<mx::error_code>{};
}

template <mx::Scheduler S>
bool run_rwlock_stress(const char* label,
                       mx::Runtime<S>& runtime,
                       std::size_t coros,
                       std::size_t ops_per_coro,
                       std::size_t write_every) {
    mx::sync::RwLock rw;
    std::atomic<std::size_t> active_readers{0};
    std::atomic<bool> writer_active{false};
    std::uint64_t shared_value = 0;
    std::atomic<std::uint64_t> observed_sum{0};
    const std::size_t total_ops = coros * ops_per_coro;

    auto driver = [&]() -> mx::task<mx::status<mx::error_code>> {
        std::vector<mx::JoinHandle<mx::status<mx::error_code>>> handles;
        handles.reserve(coros);
        for (std::size_t i = 0; i < coros; ++i) {
            auto submitted = mx::spawn(rwlock_worker(rw, i, ops_per_coro, write_every,
                                             active_readers, writer_active,
                                             shared_value, observed_sum));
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
    };

    const auto t0 = Clock::now();
    auto res = runtime.block_on(driver());
    const auto t1 = Clock::now();

    if (!res || shared_value == 0) {
        std::printf("  [FAIL] %s rwlock stress failed\n", label);
        return false;
    }

    const double total_ns = std::chrono::duration<double, std::nano>(t1 - t0).count();
    std::printf("  %-34s | %6zu total ops (writes=%4llu) | %8.2f ms | %7.1f ns/op   | %8.2f K ops/s\n",
                label, total_ops, static_cast<unsigned long long>(shared_value),
                total_ns / 1e6, total_ns / static_cast<double>(total_ops),
                (static_cast<double>(total_ops) * 1e6) / total_ns);
    return true;
}

// ---------------------------------------------------------------------------
// 4. sync::Event 10,000-Waiter Thundering-Herd Broadcast
// ---------------------------------------------------------------------------

template <mx::Scheduler S>
bool run_event_broadcast_stress(const char* label, mx::Runtime<S>& runtime, std::size_t waiters) {
    mx::sync::Event gate;
    std::atomic<std::size_t> awakened{0};
    double broadcast_ms = 0.0;

    auto waiter_fn = [&]() -> mx::task<mx::status<mx::error_code>> {
        auto w = co_await gate.wait();
        if (!w) {
            co_return mx::fail(std::move(w).error());
        }
        awakened.fetch_add(1, std::memory_order_relaxed);
        co_return mx::status<mx::error_code>{};
    };

    auto driver = [&]() -> mx::task<mx::status<mx::error_code>> {
        std::vector<mx::JoinHandle<mx::status<mx::error_code>>> handles;
        handles.reserve(waiters);
        for (std::size_t i = 0; i < waiters; ++i) {
            auto submitted = mx::spawn(waiter_fn());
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

        const auto t0 = Clock::now();
        gate.set();
        for (std::size_t i = 0; i < waiters; ++i) {
            auto r = co_await std::move(handles[i]);
            if (!r) {
                co_return mx::fail(std::move(r).error());
            }
        }
        const auto t1 = Clock::now();
        broadcast_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
        co_return mx::status<mx::error_code>{};
    };

    auto res = runtime.block_on(driver());
    if (!res || awakened.load() != waiters) {
        std::printf("  [FAIL] %s event broadcast stress failed\n", label);
        return false;
    }

    const double total_ns = broadcast_ms * 1e6;
    std::printf("  %-34s | %6zu waiters awakened        | %8.2f ms | %7.1f ns/wake | %8.2f M wakes/s\n",
                label, waiters, broadcast_ms, total_ns / static_cast<double>(waiters),
                (static_cast<double>(waiters) * 1e3) / total_ns);
    return true;
}

// ---------------------------------------------------------------------------
// 5. sync::Lazy<T> 10,000-Coroutine Single-Flight Initialization Stress
// ---------------------------------------------------------------------------

template <mx::Scheduler S>
bool run_lazy_single_flight_stress(const char* label, mx::Runtime<S>& runtime, std::size_t coros) {
    mx::sync::Lazy<std::uint64_t> lazy_val;
    std::atomic<std::size_t> init_calls{0};
    std::atomic<std::uint64_t> total_sum{0};

    auto factory = [&]() -> mx::task<mx::expected<std::uint64_t, mx::error_code>> {
        init_calls.fetch_add(1, std::memory_order_relaxed);
        auto y = co_await mx::yield_now();
        if (!y) {
            co_return mx::fail(std::move(y).error());
        }
        co_return std::uint64_t{42};
    };

    auto reader_coro = [&]() -> mx::task<mx::status<mx::error_code>> {
        auto val = co_await lazy_val.get_or_init(factory);
        if (!val) {
            co_return mx::fail(std::move(val).error());
        }
        total_sum.fetch_add(val->get(), std::memory_order_relaxed);
        co_return mx::status<mx::error_code>{};
    };

    auto driver = [&]() -> mx::task<mx::status<mx::error_code>> {
        std::vector<mx::JoinHandle<mx::status<mx::error_code>>> handles;
        handles.reserve(coros);
        for (std::size_t i = 0; i < coros; ++i) {
            auto submitted = mx::spawn(reader_coro());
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
    };

    const auto t0 = Clock::now();
    auto res = runtime.block_on(driver());
    const auto t1 = Clock::now();

    if (!res || init_calls.load() != 1 || total_sum.load() != coros * 42ULL) {
        std::printf("  [FAIL] %s lazy single-flight failed (init_calls=%zu)\n",
                    label, init_calls.load());
        return false;
    }

    const double total_ns = std::chrono::duration<double, std::nano>(t1 - t0).count();
    std::printf("  %-34s | %6zu callers (init_calls=%zu)  | %8.2f ms | %7.1f ns/get  | %8.2f K gets/s\n",
                label, coros, init_calls.load(), total_ns / 1e6,
                total_ns / static_cast<double>(coros),
                (static_cast<double>(coros) * 1e6) / total_ns);
    return true;
}

} // namespace

int main() {
    std::printf("Muxio Synchronization Primitives Contention & Stress Suite\n");

    print_section("1. sync::Mutex Uncontended Fast-Path & High-Contention Stress");
    {
        mx::LocalRuntime local_rt;
        mx::sync::Mutex mtx;
        std::size_t counter = 0;
        constexpr std::size_t uncontended_iters = 500'000;

        const auto t0 = Clock::now();
        auto res = local_rt.block_on(uncontended_mutex_loop(mtx, uncontended_iters, counter));
        const auto t1 = Clock::now();
        if (!res || counter != uncontended_iters) {
            return 1;
        }
        const double total_ns = std::chrono::duration<double, std::nano>(t1 - t0).count();
        std::printf("  %-34s | %6zu uncontended locks       | %8.2f ms | %7.1f ns/lock | %8.2f M locks/s\n",
                    "LocalRuntime (uncontended)", uncontended_iters, total_ns / 1e6,
                    total_ns / static_cast<double>(uncontended_iters),
                    (static_cast<double>(uncontended_iters) * 1e3) / total_ns);

        mx::DefaultRuntime ws4_rt{mx::WorkStealingOptions{.worker_threads = 4}};
        if (!run_mutex_contention("LocalRuntime (1k coros x 10)", local_rt, 1'000, 10) ||
            !run_mutex_contention("WorkStealing 4W (1k coros x 10)", ws4_rt, 1'000, 10) ||
            !run_mutex_contention("LocalRuntime (10k coros x 1)", local_rt, 10'000, 1) ||
            !run_mutex_contention("WorkStealing 4W (10k coros x 1)", ws4_rt, 10'000, 1)) {
            return 1;
        }
    }

    print_section("2. sync::Semaphore Concurrency Limiter Stress (10,000 Coroutines -> 64 Permits)");
    {
        mx::LocalRuntime local_rt;
        mx::DefaultRuntime ws4_rt{mx::WorkStealingOptions{.worker_threads = 4}};
        if (!run_semaphore_stress("LocalRuntime (10k -> 64 permits)", local_rt, 10'000, 64) ||
            !run_semaphore_stress("WorkStealing 4W (10k -> 64)", ws4_rt, 10'000, 64)) {
            return 1;
        }
    }

    print_section("3. sync::RwLock Read-Heavy (95/5) & Write-Heavy (50/50) Contention Stress");
    {
        mx::LocalRuntime local_rt;
        mx::DefaultRuntime ws4_rt{mx::WorkStealingOptions{.worker_threads = 4}};
        if (!run_rwlock_stress("LocalRuntime (95% R / 5% W)", local_rt, 1'000, 20, 20) ||
            !run_rwlock_stress("WorkStealing 4W (95% R / 5% W)", ws4_rt, 1'000, 20, 20) ||
            !run_rwlock_stress("LocalRuntime (50% R / 50% W)", local_rt, 1'000, 20, 2) ||
            !run_rwlock_stress("WorkStealing 4W (50% R / 50% W)", ws4_rt, 1'000, 20, 2)) {
            return 1;
        }
    }

    print_section("4. sync::Event 10,000-Waiter Thundering-Herd Broadcast Stress");
    {
        mx::LocalRuntime local_rt;
        mx::DefaultRuntime ws4_rt{mx::WorkStealingOptions{.worker_threads = 4}};
        if (!run_event_broadcast_stress("LocalRuntime (10k waiters)", local_rt, 10'000) ||
            !run_event_broadcast_stress("WorkStealing 4W (10k waiters)", ws4_rt, 10'000)) {
            return 1;
        }
    }

    print_section("5. sync::Lazy<T> 10,000-Coroutine Single-Flight Initialization Stress");
    {
        mx::LocalRuntime local_rt;
        mx::DefaultRuntime ws4_rt{mx::WorkStealingOptions{.worker_threads = 4}};
        if (!run_lazy_single_flight_stress("LocalRuntime (10k callers)", local_rt, 10'000) ||
            !run_lazy_single_flight_stress("WorkStealing 4W (10k callers)", ws4_rt, 10'000)) {
            return 1;
        }
    }

    return 0;
}
