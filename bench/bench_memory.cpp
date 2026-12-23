#include <muxio/muxio.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#if defined(_WIN32)
#  include <malloc.h>
#elif defined(__APPLE__)
#  include <malloc/malloc.h>
#elif defined(__FreeBSD__) || defined(__DragonFly__)
#  include <malloc_np.h>
#else
#  include <malloc.h>
#endif
#include <new>
#include <utility>
#include <vector>

#if defined(_WIN32)
#  include <windows.h>
#  include <psapi.h>
#endif

namespace mx = muxio;
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

namespace {

[[nodiscard]] std::size_t usable_size(void* ptr) noexcept {
#if defined(_WIN32)
    return ptr != nullptr ? static_cast<std::size_t>(::_msize(ptr)) : 0;
#elif defined(__APPLE__)
    return ptr != nullptr ? static_cast<std::size_t>(::malloc_size(ptr)) : 0;
#else
    return ptr != nullptr ? static_cast<std::size_t>(::malloc_usable_size(ptr)) : 0;
#endif
}

struct MemoryCounters {
    std::atomic<std::size_t> alloc_calls{0};
    std::atomic<std::size_t> free_calls{0};
    std::atomic<std::size_t> requested_bytes{0};
    std::atomic<std::size_t> live_allocs{0};
    std::atomic<std::size_t> peak_live_allocs{0};
    std::atomic<std::size_t> live_usable_bytes{0};
    std::atomic<std::size_t> peak_usable_bytes{0};
    std::atomic<std::size_t> live_raw_bytes{0};
    std::atomic<std::size_t> peak_raw_bytes{0};
};

MemoryCounters g_mem{};

void update_max(std::atomic<std::size_t>& target, std::size_t candidate) noexcept {
    std::size_t prev = target.load(std::memory_order_relaxed);
    while (candidate > prev &&
           !target.compare_exchange_weak(prev, candidate, std::memory_order_relaxed)) {
    }
}

void* tracked_alloc(std::size_t size, std::size_t alignment) noexcept {
    const std::size_t effective_size = size == 0 ? 1 : size;
    void* ptr = nullptr;
#if defined(_WIN32)
    // MSVC's CRT exposes neither posix_memalign nor a recoverable aligned
    // allocator size. x64 malloc is 16-byte aligned, which covers the
    // default-new alignment used by the runtime's pooled coroutine frames.
    (void)alignment;
    ptr = std::malloc(effective_size);
#else
    if (alignment <= alignof(std::max_align_t)) {
        ptr = std::malloc(effective_size);
    } else {
        const std::size_t valid_align =
            alignment < sizeof(void*) ? sizeof(void*) : alignment;
        if (::posix_memalign(&ptr, valid_align, effective_size) != 0) {
            ptr = nullptr;
        }
    }
#endif
    if (ptr == nullptr) {
        return nullptr;
    }

    const std::size_t usable = usable_size(ptr);
    // Approximate allocator overhead ahead of user payload (glibc chunk size
    // field, jemalloc/darwin size class rounding).
    const std::size_t raw = usable + sizeof(std::size_t);

    g_mem.alloc_calls.fetch_add(1, std::memory_order_relaxed);
    g_mem.requested_bytes.fetch_add(size, std::memory_order_relaxed);

    const std::size_t live_cnt =
        g_mem.live_allocs.fetch_add(1, std::memory_order_relaxed) + 1;
    update_max(g_mem.peak_live_allocs, live_cnt);

    const std::size_t live_usable =
        g_mem.live_usable_bytes.fetch_add(usable, std::memory_order_relaxed) + usable;
    update_max(g_mem.peak_usable_bytes, live_usable);

    const std::size_t live_raw =
        g_mem.live_raw_bytes.fetch_add(raw, std::memory_order_relaxed) + raw;
    update_max(g_mem.peak_raw_bytes, live_raw);

    return ptr;
}

void tracked_free(void* ptr) noexcept {
    if (ptr == nullptr) {
        return;
    }
    const std::size_t usable = usable_size(ptr);
    const std::size_t raw = usable + sizeof(std::size_t);

    g_mem.free_calls.fetch_add(1, std::memory_order_relaxed);
    g_mem.live_allocs.fetch_sub(1, std::memory_order_relaxed);
    g_mem.live_usable_bytes.fetch_sub(usable, std::memory_order_relaxed);
    g_mem.live_raw_bytes.fetch_sub(raw, std::memory_order_relaxed);

    std::free(ptr);
}

struct HeapSnapshot {
    std::size_t alloc_calls = 0;
    std::size_t free_calls = 0;
    std::size_t requested_bytes = 0;
    std::size_t live_allocs = 0;
    std::size_t live_usable_bytes = 0;
    std::size_t live_raw_bytes = 0;
};

[[nodiscard]] HeapSnapshot snapshot_heap() noexcept {
    return HeapSnapshot{
        .alloc_calls = g_mem.alloc_calls.load(std::memory_order_relaxed),
        .free_calls = g_mem.free_calls.load(std::memory_order_relaxed),
        .requested_bytes = g_mem.requested_bytes.load(std::memory_order_relaxed),
        .live_allocs = g_mem.live_allocs.load(std::memory_order_relaxed),
        .live_usable_bytes = g_mem.live_usable_bytes.load(std::memory_order_relaxed),
        .live_raw_bytes = g_mem.live_raw_bytes.load(std::memory_order_relaxed),
    };
}

struct ProcMemory {
    std::size_t vm_rss_kb = 0;
    std::size_t vm_hwm_kb = 0;
};

[[nodiscard]] ProcMemory read_proc_memory() noexcept {
    ProcMemory info{};
#if defined(_WIN32)
    PROCESS_MEMORY_COUNTERS counters{};
    if (::GetProcessMemoryInfo(::GetCurrentProcess(), &counters,
                               sizeof(counters)) != FALSE) {
        info.vm_rss_kb = static_cast<std::size_t>(counters.WorkingSetSize / 1024);
        info.vm_hwm_kb = static_cast<std::size_t>(counters.PeakWorkingSetSize / 1024);
    }
    return info;
#else
    std::FILE* fp = std::fopen("/proc/self/status", "r");
    if (fp == nullptr) {
        return info;
    }
    char line[256];
    while (std::fgets(line, sizeof(line), fp) != nullptr) {
        unsigned long long val = 0;
        if (std::strncmp(line, "VmRSS:", 6) == 0) {
            if (std::sscanf(line + 6, "%llu", &val) == 1) {
                info.vm_rss_kb = static_cast<std::size_t>(val);
            }
        } else if (std::strncmp(line, "VmHWM:", 6) == 0) {
            if (std::sscanf(line + 6, "%llu", &val) == 1) {
                info.vm_hwm_kb = static_cast<std::size_t>(val);
            }
        }
    }
    std::fclose(fp);
    return info;
#endif
}

// ---------------------------------------------------------------------------
// Coroutine definitions for frame & runtime memory measurements
// ---------------------------------------------------------------------------

mx::task<void> minimal_void_coro() {
    co_await std::suspend_always{};
    co_return {};
}

mx::task<mx::status<mx::error_code>> minimal_status_coro() {
    auto r = co_await mx::yield_now();
    if (!r) {
        co_return mx::fail(std::move(r).error());
    }
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::expected<std::uint64_t, mx::error_code>> payload_64b_coro(std::uint64_t seed) {
    std::uint64_t local[8]{
        seed, seed + 1, seed + 2, seed + 3, seed + 4, seed + 5, seed + 6, seed + 7};
    auto r = co_await mx::yield_now();
    if (!r) {
        co_return mx::fail(std::move(r).error());
    }
    std::uint64_t sum = 0;
    for (std::uint64_t v : local) {
        sum += v;
    }
    co_return sum;
}

mx::task<mx::expected<int, mx::error_code>> flow_step_source(int x) { co_return x + 1; }
mx::task<mx::expected<int, mx::error_code>> flow_step_async(int x) { co_return x * 2; }

mx::task<mx::expected<int, mx::error_code>> fused_flow_sync_head_coro(int x) {
    return mx::flow(mx::expected<int, mx::error_code>{x})
        .and_then(flow_step_async)
        .map([](int v) { return v + 10; })
        .run();
}

mx::task<mx::expected<int, mx::error_code>> fused_flow_task_head_coro(int x) {
    return mx::flow(flow_step_source(x))
        .and_then(flow_step_async)
        .map([](int v) { return v + 10; })
        .run();
}

mx::task<mx::status<mx::error_code>> pool_reuse_wave(
    std::vector<mx::JoinHandle<mx::status<mx::error_code>>>& handles,
    std::size_t count) {
    for (std::size_t i = 0; i < count; ++i) {
        auto submitted = mx::spawn(minimal_status_coro());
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
    for (auto& handle : handles) {
        auto joined = co_await std::move(handle);
        if (!joined) {
            co_return mx::fail(std::move(joined).error());
        }
    }
    handles.clear();
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> event_waiter_coro(mx::sync::Event& gate,
                                                       std::atomic<std::size_t>& completed) {
    auto waited = co_await gate.wait();
    if (!waited) {
        co_return mx::fail(std::move(waited).error());
    }
    completed.fetch_add(1, std::memory_order_relaxed);
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> detached_event_waiter_coro(
    mx::sync::Event& gate,
    std::atomic<std::size_t>& suspended,
    mx::sync::Event& all_suspended,
    std::size_t target_count,
    std::atomic<std::size_t>& completed) {
    if (suspended.fetch_add(1, std::memory_order_acq_rel) + 1 == target_count) {
        all_suspended.set();
    }
    auto waited = co_await gate.wait();
    if (!waited) {
        co_return mx::fail(std::move(waited).error());
    }
    completed.fetch_add(1, std::memory_order_relaxed);
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> timer_sleeper_coro(std::chrono::nanoseconds duration,
                                                        std::atomic<std::size_t>& completed) {
    auto slept = co_await mx::sleep_for(duration);
    if (!slept) {
        co_return mx::fail(std::move(slept).error());
    }
    completed.fetch_add(1, std::memory_order_relaxed);
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> mutex_waiter_coro(mx::sync::Mutex& mtx,
                                                       std::size_t& counter) {
    auto locked = co_await mtx.lock();
    if (!locked) {
        co_return mx::fail(std::move(locked).error());
    }
    auto guard = std::move(*locked);
    ++counter;
    co_return mx::status<mx::error_code>{};
}

void print_section(const char* title) {
    std::printf("\n================================================================================\n");
    std::printf(" %s\n", title);
    std::printf("================================================================================\n");
}

void report_static_sizes() {
    print_section("1. Static Type & Control Block Footprint (sizeof)");
    std::printf("  %-46s : %4zu B\n", "muxio::Waker", sizeof(mx::Waker));
    std::printf("  %-46s : %4zu B\n", "muxio::Runnable", sizeof(mx::Runnable));
    std::printf("  %-46s : %4zu B\n", "muxio::TimerEntry", sizeof(mx::TimerEntry));
    std::printf("  %-46s : %4zu B\n", "muxio::detail::CancellationNode",
                sizeof(mx::detail::CancellationNode));
    std::printf("  %-46s : %4zu B\n", "muxio::detail::CancellationState",
                sizeof(mx::detail::CancellationState));
    std::printf("  %-46s : %4zu B\n", "muxio::detail::TaskControl",
                sizeof(mx::detail::TaskControl));
    std::printf("  %-46s : %4zu B\n", "muxio::TaskPromise<void>",
                sizeof(mx::TaskPromise<void>));
    std::printf("  %-46s : %4zu B\n", "muxio::TaskPromise<status<error_code>>",
                sizeof(mx::TaskPromise<mx::status<mx::error_code>>));
    std::printf("  %-46s : %4zu B\n", "muxio::TaskPromise<expected<uint64_t, error_code>>",
                sizeof(mx::TaskPromise<mx::expected<std::uint64_t, mx::error_code>>));
    std::printf("  %-46s : %4zu B\n", "muxio::JoinHandle<void>",
                sizeof(mx::JoinHandle<void>));
    std::printf("  %-46s : %4zu B\n", "muxio::sync::Mutex", sizeof(mx::sync::Mutex));
    std::printf("  %-46s : %4zu B\n", "muxio::sync::Semaphore", sizeof(mx::sync::Semaphore));
    std::printf("  %-46s : %4zu B\n", "muxio::sync::RwLock", sizeof(mx::sync::RwLock));
    std::printf("  %-46s : %4zu B\n", "muxio::sync::Event", sizeof(mx::sync::Event));
}

template <mx::TaskValue T, std::invocable<std::size_t> Factory>
    requires std::same_as<std::invoke_result_t<Factory, std::size_t>, mx::task<T>>
bool measure_unspawned_frames(const char* label, std::size_t count, Factory make_task) {
    std::vector<mx::task<T>> tasks;
    tasks.reserve(count);

    mx::detail::FramePool::release_thread_cache();
    const HeapSnapshot before = snapshot_heap();
    for (std::size_t i = 0; i < count; ++i) {
        tasks.push_back(make_task(i));
    }
    const HeapSnapshot peak = snapshot_heap();

    const std::size_t allocs = peak.alloc_calls - before.alloc_calls;
    const std::size_t req_bytes = peak.requested_bytes - before.requested_bytes;
    const std::size_t usable_bytes = peak.live_usable_bytes - before.live_usable_bytes;
    const std::size_t raw_bytes = peak.live_raw_bytes - before.live_raw_bytes;

    tasks.clear();
    mx::detail::FramePool::release_thread_cache();
    const HeapSnapshot after = snapshot_heap();
    if (after.live_allocs != before.live_allocs ||
        after.live_usable_bytes != before.live_usable_bytes) {
        std::printf("  [FAIL] memory leak detected in %s\n", label);
        return false;
    }

    std::printf("  %-34s | %6zu coros | %6.1f B/coro req (%7.2f KB) | %6.1f B/coro usable (%7.2f KB) | %6.1f B/coro raw (%7.2f KB) | %.2f alloc/coro\n",
                label,
                count,
                static_cast<double>(req_bytes) / static_cast<double>(count),
                static_cast<double>(req_bytes) / 1024.0,
                static_cast<double>(usable_bytes) / static_cast<double>(count),
                static_cast<double>(usable_bytes) / 1024.0,
                static_cast<double>(raw_bytes) / static_cast<double>(count),
                static_cast<double>(raw_bytes) / 1024.0,
                static_cast<double>(allocs) / static_cast<double>(count));
    return true;
}

bool report_unspawned_10k() {
    print_section("2. 10,000 Unspawned Coroutine Frames (Pure Compiler Frame Overhead)");
    constexpr std::size_t N = 10'000;
    bool ok = true;
    ok = ok && measure_unspawned_frames<void>(
                   "task<void> (minimal)", N, [](std::size_t) { return minimal_void_coro(); });
    ok = ok && measure_unspawned_frames<mx::status<mx::error_code>>(
                   "task<status> (yield_now)", N,
                   [](std::size_t) { return minimal_status_coro(); });
    ok = ok && measure_unspawned_frames<mx::expected<std::uint64_t, mx::error_code>>(
                   "task<expected<u64>> (+64B locals)", N,
                   [](std::size_t i) { return payload_64b_coro(i); });
    ok = ok && measure_unspawned_frames<mx::expected<int, mx::error_code>>(
                   "flow(expected) 3-stage pipeline", N,
                   [](std::size_t i) { return fused_flow_sync_head_coro(static_cast<int>(i)); });
    ok = ok && measure_unspawned_frames<mx::expected<int, mx::error_code>>(
                   "flow(task) 3-stage pipeline", N,
                   [](std::size_t i) { return fused_flow_task_head_coro(static_cast<int>(i)); });
    return ok;
}

struct ConcurrentRunMetrics {
    std::size_t count = 0;
    std::size_t spawn_allocs = 0;
    std::size_t wake_resume_allocs = 0;
    std::size_t requested_bytes = 0;
    std::size_t usable_bytes = 0;
    std::size_t raw_bytes = 0;
    std::size_t rss_before_kb = 0;
    std::size_t rss_peak_kb = 0;
    double spawn_suspend_ms = 0.0;
    double wake_join_ms = 0.0;
    bool leaked = false;
};

mx::task<mx::status<mx::error_code>> run_spawned_event_wave(
    std::size_t count,
    std::vector<mx::JoinHandle<mx::status<mx::error_code>>>& handles,
    mx::sync::Event& gate,
    std::atomic<std::size_t>& completed,
    ConcurrentRunMetrics& out) {
    out.count = count;
    out.rss_before_kb = read_proc_memory().vm_rss_kb;
    mx::detail::FramePool::release_thread_cache();
    const HeapSnapshot before = snapshot_heap();
    const auto t0 = Clock::now();

    for (std::size_t i = 0; i < count; ++i) {
        auto submitted = mx::spawn(event_waiter_coro(gate, completed));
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

    // Yield once so every spawned coroutine runs to its suspension point on `gate.wait()`.
    auto yielded = co_await mx::yield_now();
    if (!yielded) {
        co_return mx::fail(std::move(yielded).error());
    }
    const auto t1 = Clock::now();

    // All `count` coroutines are now simultaneously alive and suspended on `gate`.
    const HeapSnapshot while_suspended = snapshot_heap();
    out.rss_peak_kb = read_proc_memory().vm_rss_kb;
    out.spawn_allocs = while_suspended.alloc_calls - before.alloc_calls;
    out.requested_bytes = while_suspended.requested_bytes - before.requested_bytes;
    out.usable_bytes = while_suspended.live_usable_bytes - before.live_usable_bytes;
    out.raw_bytes = while_suspended.live_raw_bytes - before.live_raw_bytes;
    out.spawn_suspend_ms =
        std::chrono::duration<double, std::milli>(t1 - t0).count();

    // Wake all `count` coroutines at once and join them.
    const auto t2 = Clock::now();
    gate.set();
    for (std::size_t i = 0; i < count; ++i) {
        auto joined = co_await std::move(handles[i]);
        if (!joined) {
            co_return mx::fail(std::move(joined).error());
        }
    }
    const auto t3 = Clock::now();
    const HeapSnapshot after_join = snapshot_heap();

    out.wake_resume_allocs = after_join.alloc_calls - while_suspended.alloc_calls;
    out.wake_join_ms =
        std::chrono::duration<double, std::milli>(t3 - t2).count();
    handles.clear();
    mx::detail::FramePool::release_thread_cache();

    const HeapSnapshot after_clear = snapshot_heap();
    out.leaked = (after_clear.live_allocs != before.live_allocs) ||
                 (after_clear.live_usable_bytes != before.live_usable_bytes);
    co_return mx::status<mx::error_code>{};
}

bool report_10k_concurrent_active() {
    print_section("3. 10,000 Active Concurrent Coroutines in Runtime (Detailed Breakdown)");
    constexpr std::size_t N = 10'000;

    // 3A. 10,000 Spawned + Joined tasks suspended on sync::Event (LocalRuntime)
    {
        mx::LocalRuntime runtime;
        std::vector<mx::JoinHandle<mx::status<mx::error_code>>> handles;
        handles.reserve(N);
        mx::sync::Event gate;
        std::atomic<std::size_t> completed{0};
        ConcurrentRunMetrics m{};

        auto res = runtime.block_on(run_spawned_event_wave(N, handles, gate, completed, m));
        if (!res || completed.load() != N || m.leaked) {
            std::printf("  [FAIL] 3A 10k spawned event wave failed\n");
            return false;
        }

        std::printf("  [3A] 10,000 Spawned Coroutines Concurrently Suspended on sync::Event (LocalRuntime)\n");
        std::printf("       Active suspended coroutines : %zu\n", m.count);
        std::printf("       Allocations to spawn+suspend: %zu (%.2f allocs/coro: 1 pooled frame+control block)\n",
                    m.spawn_allocs,
                    static_cast<double>(m.spawn_allocs) / static_cast<double>(N));
        std::printf("       Allocations during wake+run : %zu (intrusive wake queue + intrusive scheduler)\n",
                    m.wake_resume_allocs);
        std::printf("       Exact requested memory      : %8.2f KB (%6.2f MB)  -> %6.1f B / coroutine\n",
                    static_cast<double>(m.requested_bytes) / 1024.0,
                    static_cast<double>(m.requested_bytes) / (1024.0 * 1024.0),
                    static_cast<double>(m.requested_bytes) / static_cast<double>(N));
        std::printf("       Allocator usable heap       : %8.2f KB (%6.2f MB)  -> %6.1f B / coroutine\n",
                    static_cast<double>(m.usable_bytes) / 1024.0,
                    static_cast<double>(m.usable_bytes) / (1024.0 * 1024.0),
                    static_cast<double>(m.usable_bytes) / static_cast<double>(N));
        std::printf("       Allocator raw chunk total   : %8.2f KB (%6.2f MB)  -> %6.1f B / coroutine\n",
                    static_cast<double>(m.raw_bytes) / 1024.0,
                    static_cast<double>(m.raw_bytes) / (1024.0 * 1024.0),
                    static_cast<double>(m.raw_bytes) / static_cast<double>(N));
        std::printf("       Spawn + suspend 10k latency : %8.2f ms (%6.1f ns / coroutine)\n",
                    m.spawn_suspend_ms, (m.spawn_suspend_ms * 1e6) / static_cast<double>(N));
        std::printf("       Wake + complete 10k latency : %8.2f ms (%6.1f ns / coroutine)\n",
                    m.wake_join_ms, (m.wake_join_ms * 1e6) / static_cast<double>(N));
        std::printf("       Post-join live heap leak    : 0 B (verified)\n\n");
    }

    // 3B. 10,000 Detached coroutines on DefaultRuntime (4 workers)
    {
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 4}};
        mx::sync::Event gate;
        mx::sync::Event all_suspended;
        std::atomic<std::size_t> suspended{0};
        std::atomic<std::size_t> completed{0};

        HeapSnapshot before{};
        HeapSnapshot while_suspended{};
        double spawn_ms = 0.0;
        double wake_ms = 0.0;

        auto driver = [&]() -> mx::task<mx::status<mx::error_code>> {
            before = snapshot_heap();
            const auto t0 = Clock::now();
            for (std::size_t i = 0; i < N; ++i) {
                auto detached = mx::detach(
                    detached_event_waiter_coro(gate, suspended, all_suspended, N, completed));
                if (!detached) {
                    gate.set();
                    co_return mx::fail(detached.error());
                }
            }
            auto waited = co_await all_suspended.wait();
            if (!waited) {
                co_return mx::fail(std::move(waited).error());
            }
            const auto t1 = Clock::now();
            while_suspended = snapshot_heap();
            spawn_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();

            const auto t2 = Clock::now();
            gate.set();
            while (completed.load(std::memory_order_acquire) < N) {
                auto y = co_await mx::yield_now();
                if (!y) {
                    co_return mx::fail(std::move(y).error());
                }
            }
            const auto t3 = Clock::now();
            wake_ms = std::chrono::duration<double, std::milli>(t3 - t2).count();
            co_return mx::status<mx::error_code>{};
        };

        auto res = runtime.block_on(driver());
        if (!res || completed.load() != N) {
            std::printf("  [FAIL] 3B 10k detached tasks failed\n");
            return false;
        }
        const std::size_t req_bytes = while_suspended.requested_bytes - before.requested_bytes;
        const std::size_t usable_bytes =
            while_suspended.live_usable_bytes - before.live_usable_bytes;
        const std::size_t raw_bytes = while_suspended.live_raw_bytes - before.live_raw_bytes;

        std::printf("  [3B] 10,000 Detached Coroutines Concurrently Suspended (WorkStealing 4 Workers)\n");
        std::printf("       Exact requested memory      : %8.2f KB (%6.2f MB)  -> %6.1f B / coroutine\n",
                    static_cast<double>(req_bytes) / 1024.0,
                    static_cast<double>(req_bytes) / (1024.0 * 1024.0),
                    static_cast<double>(req_bytes) / static_cast<double>(N));
        std::printf("       Allocator usable heap       : %8.2f KB (%6.2f MB)  -> %6.1f B / coroutine\n",
                    static_cast<double>(usable_bytes) / 1024.0,
                    static_cast<double>(usable_bytes) / (1024.0 * 1024.0),
                    static_cast<double>(usable_bytes) / static_cast<double>(N));
        std::printf("       Allocator raw chunk total   : %8.2f KB (%6.2f MB)  -> %6.1f B / coroutine\n",
                    static_cast<double>(raw_bytes) / 1024.0,
                    static_cast<double>(raw_bytes) / (1024.0 * 1024.0),
                    static_cast<double>(raw_bytes) / static_cast<double>(N));
        std::printf("       Spawn + suspend 10k (4T)    : %8.2f ms (%6.1f ns / coroutine)\n",
                    spawn_ms, (spawn_ms * 1e6) / static_cast<double>(N));
        std::printf("       Wake + drain 10k (4T)       : %8.2f ms (%6.1f ns / coroutine)\n\n",
                    wake_ms, (wake_ms * 1e6) / static_cast<double>(N));
    }

    // 3C. 10,000 Sleeping Coroutines Armed in TimerQueue (sleep_for)
    {
        mx::LocalRuntime runtime;
        std::vector<mx::JoinHandle<mx::status<mx::error_code>>> handles;
        handles.reserve(N);
        std::atomic<std::size_t> completed{0};

        HeapSnapshot before{};
        HeapSnapshot while_armed{};

        auto driver = [&]() -> mx::task<mx::status<mx::error_code>> {
            before = snapshot_heap();
            for (std::size_t i = 0; i < N; ++i) {
                auto submitted = mx::spawn(timer_sleeper_coro(2ms, completed));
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
            // Yield once so all 10,000 tasks arm their SleepAwaitable in TimerQueue.
            auto y = co_await mx::yield_now();
            if (!y) {
                co_return mx::fail(std::move(y).error());
            }
            while_armed = snapshot_heap();

            for (std::size_t i = 0; i < N; ++i) {
                auto joined = co_await std::move(handles[i]);
                if (!joined) {
                    co_return mx::fail(std::move(joined).error());
                }
            }
            co_return mx::status<mx::error_code>{};
        };

        auto res = runtime.block_on(driver());
        if (!res || completed.load() != N) {
            std::printf("  [FAIL] 3C 10k sleeping coroutines failed\n");
            return false;
        }
        const std::size_t req_bytes = while_armed.requested_bytes - before.requested_bytes;
        const std::size_t usable_bytes =
            while_armed.live_usable_bytes - before.live_usable_bytes;
        const std::size_t allocs = while_armed.live_allocs - before.live_allocs;

        std::printf("  [3C] 10,000 Sleeping Coroutines Armed in TimerQueue (sleep_for)\n");
        std::printf("       Live heap allocations       : %zu (10,000 pooled frame+control blocks + TimerQueue storage)\n",
                    allocs);
        std::printf("       Exact requested memory      : %8.2f KB (%6.2f MB)  -> %6.1f B / coroutine (incl. heap ptr)\n",
                    static_cast<double>(req_bytes) / 1024.0,
                    static_cast<double>(req_bytes) / (1024.0 * 1024.0),
                    static_cast<double>(req_bytes) / static_cast<double>(N));
        std::printf("       Allocator usable heap       : %8.2f KB (%6.2f MB)  -> %6.1f B / coroutine\n\n",
                    static_cast<double>(usable_bytes) / 1024.0,
                    static_cast<double>(usable_bytes) / (1024.0 * 1024.0),
                    static_cast<double>(usable_bytes) / static_cast<double>(N));
    }

    // 3D. 10,000 Coroutines Queued on a Single Contended sync::Mutex
    {
        mx::LocalRuntime runtime;
        std::vector<mx::JoinHandle<mx::status<mx::error_code>>> handles;
        handles.reserve(N);
        mx::sync::Mutex mtx;
        std::size_t counter = 0;
        HeapSnapshot before{};
        HeapSnapshot while_queued{};

        auto driver = [&]() -> mx::task<mx::status<mx::error_code>> {
            auto initial_lock = co_await mtx.lock();
            if (!initial_lock) {
                co_return mx::fail(std::move(initial_lock).error());
            }
            auto holder = std::move(*initial_lock);

            before = snapshot_heap();
            for (std::size_t i = 0; i < N; ++i) {
                auto submitted = mx::spawn(mutex_waiter_coro(mtx, counter));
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
            while_queued = snapshot_heap();

            // Release the lock: all 10,000 waiters acquire and unlock in FIFO order.
            holder.unlock();
            for (std::size_t i = 0; i < N; ++i) {
                auto joined = co_await std::move(handles[i]);
                if (!joined) {
                    co_return mx::fail(std::move(joined).error());
                }
            }
            co_return mx::status<mx::error_code>{};
        };

        auto res = runtime.block_on(driver());
        if (!res || counter != N) {
            std::printf("  [FAIL] 3D 10k mutex waiters failed\n");
            return false;
        }
        const std::size_t req_bytes = while_queued.requested_bytes - before.requested_bytes;
        const std::size_t usable_bytes =
            while_queued.live_usable_bytes - before.live_usable_bytes;
        const std::size_t allocs = while_queued.live_allocs - before.live_allocs;

        std::printf("  [3D] 10,000 Coroutines Queued on Contended sync::Mutex\n");
        std::printf("       Live heap allocations       : %zu (%.2f allocs/coro; WaitNode + inner frame in-place)\n",
                    allocs, static_cast<double>(allocs) / static_cast<double>(N));
        std::printf("       Exact requested memory      : %8.2f KB (%6.2f MB)  -> %6.1f B / coroutine\n",
                    static_cast<double>(req_bytes) / 1024.0,
                    static_cast<double>(req_bytes) / (1024.0 * 1024.0),
                    static_cast<double>(req_bytes) / static_cast<double>(N));
        std::printf("       Allocator usable heap       : %8.2f KB (%6.2f MB)  -> %6.1f B / coroutine\n",
                    static_cast<double>(usable_bytes) / 1024.0,
                    static_cast<double>(usable_bytes) / (1024.0 * 1024.0),
                    static_cast<double>(usable_bytes) / static_cast<double>(N));
    }

    return true;
}

bool report_scaling_table() {
    print_section("4. Concurrency Scaling Curve (1,000 -> 100,000 Concurrent Coroutines)");
    std::printf("  %-8s | %-12s | %-12s | %-12s | %-9s | %-10s | %-11s | %-11s | %-6s\n",
                "Coros", "Requested", "Heap Usable", "Heap Raw", "B / Coro", "VmRSS (MB)",
                "Spawn (ms)", "Wake (ms)", "Leaks");
    std::printf("  ---------+--------------+--------------+--------------+-----------+------------+-------------+-------------+-------\n");

    constexpr std::size_t scales[] = {1'000, 10'000, 50'000, 100'000};
    mx::LocalRuntime runtime;

    for (std::size_t count : scales) {
        std::vector<mx::JoinHandle<mx::status<mx::error_code>>> handles;
        handles.reserve(count);
        mx::sync::Event gate;
        std::atomic<std::size_t> completed{0};
        ConcurrentRunMetrics m{};

        auto res = runtime.block_on(run_spawned_event_wave(count, handles, gate, completed, m));
        if (!res || completed.load() != count || m.leaked) {
            std::printf("  [FAIL] scaling wave N=%zu failed\n", count);
            return false;
        }

        std::printf("  %8zu | %9.2f MB | %9.2f MB | %9.2f MB | %7.1f B | %7.2f MB | %8.2f ms | %8.2f ms | %s\n",
                    count,
                    static_cast<double>(m.requested_bytes) / (1024.0 * 1024.0),
                    static_cast<double>(m.usable_bytes) / (1024.0 * 1024.0),
                    static_cast<double>(m.raw_bytes) / (1024.0 * 1024.0),
                    static_cast<double>(m.requested_bytes) / static_cast<double>(count),
                    static_cast<double>(m.rss_peak_kb) / 1024.0,
                    m.spawn_suspend_ms,
                    m.wake_join_ms,
                    m.leaked ? "FAIL" : "0 B");
    }
    return true;
}

} // namespace

// Global operator new / delete overrides for exact byte-level accounting
void* operator new(std::size_t size) {
    if (void* p = tracked_alloc(size, alignof(std::max_align_t))) {
        return p;
    }
    std::abort();
}

void* operator new(std::size_t size, const std::nothrow_t&) noexcept {
    return tracked_alloc(size, alignof(std::max_align_t));
}

void* operator new[](std::size_t size) {
    if (void* p = tracked_alloc(size, alignof(std::max_align_t))) {
        return p;
    }
    std::abort();
}

void* operator new[](std::size_t size, const std::nothrow_t&) noexcept {
    return tracked_alloc(size, alignof(std::max_align_t));
}

void* operator new(std::size_t size, std::align_val_t alignment) {
    if (void* p = tracked_alloc(size, static_cast<std::size_t>(alignment))) {
        return p;
    }
    std::abort();
}

void* operator new(std::size_t size, std::align_val_t alignment, const std::nothrow_t&) noexcept {
    return tracked_alloc(size, static_cast<std::size_t>(alignment));
}

void* operator new[](std::size_t size, std::align_val_t alignment) {
    if (void* p = tracked_alloc(size, static_cast<std::size_t>(alignment))) {
        return p;
    }
    std::abort();
}

void* operator new[](std::size_t size, std::align_val_t alignment, const std::nothrow_t&) noexcept {
    return tracked_alloc(size, static_cast<std::size_t>(alignment));
}

void operator delete(void* ptr) noexcept { tracked_free(ptr); }
void operator delete(void* ptr, std::size_t) noexcept { tracked_free(ptr); }
void operator delete(void* ptr, const std::nothrow_t&) noexcept { tracked_free(ptr); }

void operator delete[](void* ptr) noexcept { tracked_free(ptr); }
void operator delete[](void* ptr, std::size_t) noexcept { tracked_free(ptr); }
void operator delete[](void* ptr, const std::nothrow_t&) noexcept { tracked_free(ptr); }

void operator delete(void* ptr, std::align_val_t) noexcept { tracked_free(ptr); }
void operator delete(void* ptr, std::size_t, std::align_val_t) noexcept { tracked_free(ptr); }
void operator delete(void* ptr, std::align_val_t, const std::nothrow_t&) noexcept {
    tracked_free(ptr);
}

void operator delete[](void* ptr, std::align_val_t) noexcept { tracked_free(ptr); }
void operator delete[](void* ptr, std::size_t, std::align_val_t) noexcept { tracked_free(ptr); }
void operator delete[](void* ptr, std::align_val_t, const std::nothrow_t&) noexcept {
    tracked_free(ptr);
}

int main() {
    std::printf("Muxio Coroutine Memory Footprint & Scaling Benchmark\n");
    report_static_sizes();
    if (!report_unspawned_10k()) {
        return 1;
    }
    if (!report_10k_concurrent_active()) {
        return 1;
    }
    if (!report_scaling_table()) {
        return 1;
    }
    {
        std::printf("\n================================================================================\n");
        std::printf(" 5. FramePool Steady-State Reuse (1,024 Tasks, Two Waves)\n");
        std::printf("================================================================================\n");
        mx::LocalRuntime runtime;
        std::vector<mx::JoinHandle<mx::status<mx::error_code>>> handles;
        handles.reserve(1024);
        auto warm = runtime.block_on(pool_reuse_wave(handles, 1024));
        if (!warm) {
            std::printf("  [FAIL] warm-up wave failed\n");
            return 1;
        }
        const HeapSnapshot before = snapshot_heap();
        auto reused = runtime.block_on(pool_reuse_wave(handles, 1024));
        const HeapSnapshot after = snapshot_heap();
        if (!reused) {
            std::printf("  [FAIL] reuse wave failed\n");
            return 1;
        }
        std::printf("  Second-wave allocations      : %zu\n",
                    after.alloc_calls - before.alloc_calls);
        std::printf("  Second-wave frees            : %zu\n",
                    after.free_calls - before.free_calls);
        std::printf("  Live heap delta              : %zu allocs / %zu B\n",
                    after.live_allocs - before.live_allocs,
                    after.live_usable_bytes - before.live_usable_bytes);
    }

    const ProcMemory proc = read_proc_memory();
    std::printf("\nPeak Process RSS (VmHWM): %.2f MB (%zu KB)\n",
                static_cast<double>(proc.vm_hwm_kb) / 1024.0, proc.vm_hwm_kb);
    return 0;
}
