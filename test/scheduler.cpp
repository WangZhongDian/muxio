#include <muxio/muxio.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <thread>
#include <vector>

using namespace std::chrono_literals;
namespace mx = muxio;

static int failures = 0;
#define CHECK(value)                                                            \
    do {                                                                        \
        if (!(value)) {                                                         \
            std::printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #value);        \
            ++failures;                                                         \
        }                                                                       \
    } while (false)

mx::task<int> answer() { co_return 42; }

mx::task<mx::status<mx::error_code>> complete_peer() { co_return {}; }

mx::task<bool> yielding_root_progress() {
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    for (int iteration = 0; iteration < 1024; ++iteration) {
        auto spawned = mx::spawn(complete_peer());
        if (!spawned) {
            co_return false;
        }
        auto peer = std::move(*spawned);
        unsigned int yields = 0;
        while (!peer.done()) {
            // A LIFO-only owner never runs peer. Bound both work and time so
            // that regression fails instead of hanging the scheduler test.
            if (++yields > 64 || std::chrono::steady_clock::now() >= deadline) {
                co_return false;
            }
            co_await mx::yield_now();
        }
    }
    co_return true;
}

mx::task<mx::status<mx::error_code>> count_peer(std::atomic<int>& count) {
    count.fetch_add(1, std::memory_order_relaxed);
    co_return {};
}

mx::task<bool> overflowing_local_queue() {
    std::atomic<int> count{0};
    std::array<mx::JoinHandle<mx::status<mx::error_code>>, 64> peers;
    for (auto& peer : peers) {
        auto spawned = mx::spawn(count_peer(count));
        if (!spawned) {
            co_return false;
        }
        peer = std::move(*spawned);
    }
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    unsigned int yields = 0;
    while (std::any_of(peers.begin(), peers.end(),
                       [](const mx::JoinHandle<mx::status<mx::error_code>>& peer) { return !peer.done(); })) {
        if (++yields > 4096 || std::chrono::steady_clock::now() >= deadline) {
            co_return false;
        }
        co_await mx::yield_now();
    }
    co_return count.load(std::memory_order_relaxed) == 64;
}

mx::task<mx::status<mx::error_code>> count_after(std::atomic<int>& count, int delay_ms) {
    co_await mx::sleep_for(std::chrono::milliseconds{delay_ms});
    count.fetch_add(1, std::memory_order_relaxed);
    co_return {};
}

mx::task<int> many_timers() {
    std::atomic<int> count{0};
    auto spawned_a = mx::spawn(count_after(count, 3));
    auto spawned_b = mx::spawn(count_after(count, 6));
    auto spawned_c = mx::spawn(count_after(count, 9));
    if (!spawned_a || !spawned_b || !spawned_c) {
        co_return -1;
    }
    auto a = std::move(*spawned_a);
    auto b = std::move(*spawned_b);
    auto c = std::move(*spawned_c);
    while (!a.done() || !b.done() || !c.done()) {
        co_await mx::yield_now();
    }
    co_return count.load(std::memory_order_relaxed);
}

mx::task<mx::status<mx::error_code>> record_worker(std::atomic<unsigned int>& mask) {
    const unsigned int bit = 1U << mx::t_worker_index;
    mask.fetch_or(bit, std::memory_order_relaxed);
    co_await mx::yield_now();
    mask.fetch_or(1U << mx::t_worker_index, std::memory_order_relaxed);
    co_return {};
}

mx::task<unsigned int> uses_multiple_workers() {
    std::atomic<unsigned int> mask{0};
    std::array<mx::JoinHandle<mx::status<mx::error_code>>, 32> tasks;
    for (auto& task : tasks) {
        auto spawned = mx::spawn(record_worker(mask));
        if (!spawned) {
            co_return 0U;
        }
        task = std::move(*spawned);
    }
    for (auto& task : tasks) {
        while (!task.done()) {
            co_await mx::yield_now();
        }
    }
    co_return mask.load(std::memory_order_relaxed);
}

struct ThreadWakeup {
    std::atomic<bool>& awakened;
    std::chrono::microseconds delay{0};
    mx::Waker waker{};
    std::thread thread{};

    bool await_ready() const noexcept { return false; }

    template <typename P>
        requires mx::PromiseWithWaker<P>
    void await_suspend(std::coroutine_handle<P> h) noexcept {
        waker = h.promise().waker();
        thread = std::thread{[this]() noexcept {
            if (delay != 0us) {
                std::this_thread::sleep_for(delay);
            }
            waker.wake();
        }};
    }

    void await_resume() noexcept { awakened.store(true, std::memory_order_release); }
    ~ThreadWakeup() {
        if (thread.joinable()) {
            thread.join();
        }
    }
};

mx::task<mx::status<mx::error_code>> wake_from_thread(std::atomic<bool>& awakened) {
    co_await ThreadWakeup{awakened};
    co_return {};
}

mx::task<bool> external_wakeup() {
    std::atomic<bool> awakened{false};
    co_await wake_from_thread(awakened);
    co_return awakened.load(std::memory_order_acquire);
}

mx::task<bool> repeated_external_wakeups() {
    // Alternate wakes racing suspend with wakes after the sole worker parks.
    for (int iteration = 0; iteration < 256; ++iteration) {
        std::atomic<bool> awakened{false};
        co_await ThreadWakeup{awakened, iteration % 2 == 0 ? 0us : 100us};
        if (!awakened.load(std::memory_order_acquire)) {
            co_return false;
        }
    }
    co_return true;
}

mx::task<mx::status<mx::error_code>> delayed_external_wakeup(std::atomic<bool>& awakened) {
    co_await ThreadWakeup{awakened, 100us};
    co_return {};
}

mx::task<bool> injected_wakeup_while_yielding() {
    std::atomic<bool> awakened{false};
    auto spawned = mx::spawn(delayed_external_wakeup(awakened));
    if (!spawned) {
        co_return false;
    }
    auto peer = std::move(*spawned);
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (!peer.done()) {
        if (std::chrono::steady_clock::now() >= deadline) {
            co_return false;
        }
        co_await mx::yield_now();
    }
    co_return awakened.load(std::memory_order_acquire);
}

struct CustomScheduler : mx::LocalScheduler {};

int main() {
    {
        mx::LocalRuntime runtime;
        auto result = runtime.block_on(answer());
        CHECK(result && *result == 42);
    }
    {
        mx::Runtime<CustomScheduler> runtime;
        auto result = runtime.block_on(answer());
        CHECK(result && *result == 42);
    }
    for (std::size_t workers : {1U, 4U}) {
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = workers}};
        for (int i = 0; i < 100; ++i) {
            auto result = runtime.block_on(answer());
            CHECK(result && *result == 42);
        }
    }
    for (std::size_t capacity : {2U, 7U, 256U}) {
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{
            .worker_threads = 1, .local_queue_capacity = capacity}};
        CHECK(runtime.scheduler().worker_count() == 1);
        for (int repetition = 0; repetition < 4; ++repetition) {
            auto progress = runtime.block_on(yielding_root_progress());
            CHECK(progress && *progress);
            auto overflow = runtime.block_on(overflowing_local_queue());
            CHECK(overflow && *overflow);
            auto injected = runtime.block_on(injected_wakeup_while_yielding());
            CHECK(injected && *injected);
        }
    }
    for (std::size_t workers : {1U, 4U}) {
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = workers}};
        auto result = runtime.block_on(repeated_external_wakeups());
        CHECK(result && *result);
    }
    {
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 4}};
        auto result = runtime.block_on(many_timers());
        CHECK(result && *result == 3);
    }
    {
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 4}};
        auto result = runtime.block_on(external_wakeup());
        CHECK(result && *result);
    }
    {
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 4}};
        auto result = runtime.block_on(uses_multiple_workers());
        CHECK(result && (*result & 0b1110U) != 0);
    }
    {
        mx::DefaultRuntime runtime;
        CHECK(runtime.scheduler().worker_count() == std::thread::hardware_concurrency());
    }

    if (failures == 0) {
        std::printf("ALL SCHEDULER TESTS PASSED\n");
        return 0;
    }
    std::printf("FAILED (%d)\n", failures);
    return 1;
}
