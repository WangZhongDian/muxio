#include <muxio/muxio.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <memory>
#include <utility>

namespace mx = muxio;

namespace {

#define CHECK(condition)                                                       \
    do {                                                                       \
        if (!(condition)) {                                                    \
            std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__,       \
                         #condition);                                          \
            co_return false;                                                   \
        }                                                                      \
    } while (false)

std::chrono::nanoseconds ms(int value) {
    return std::chrono::milliseconds{value};
}

mx::task<int> delayed_value(int value, std::chrono::nanoseconds delay) {
    auto slept = co_await mx::sleep_for(delay);
    if (!slept) {
        co_return -1;
    }
    co_return value;
}

mx::task<int> cancellable_sleeper(std::atomic<int>* exited) {
    auto point = co_await mx::cancellation_point();
    if (point) {
        auto slept = co_await mx::sleep_for(ms(50));
        if (!slept) {
            exited->fetch_add(1, std::memory_order_relaxed);
            co_return -1;
        }
        co_return -1;
    }
    exited->fetch_add(1, std::memory_order_relaxed);
    co_return -1;
}

mx::task<std::unique_ptr<int>> unique_value() {
    auto slept = co_await mx::sleep_for(ms(2));
    (void)slept;
    co_return std::make_unique<int>(77);
}

mx::task<mx::status<mx::error_code>> join_waiter(mx::JoinSet<int>& set) {
    auto next = co_await set.join_next();
    if (!next) {
        co_return mx::fail(next.error());
    }
    co_return mx::status<mx::error_code>{};
}

mx::task<bool> wait_for_counter(std::atomic<int>& counter, int target) {
    for (int round = 0; round < 100; ++round) {
        if (counter.load(std::memory_order_relaxed) == target) {
            co_return true;
        }
        auto slept = co_await mx::sleep_for(ms(2));
        if (!slept) {
            co_return false;
        }
    }
    co_return counter.load(std::memory_order_relaxed) == target;
}

mx::task<bool> completion_order_probe() {
    mx::JoinSet<int> set;
    CHECK(set.is_empty());
    CHECK(set.state() == mx::JoinSet<int>::State::open);
    for (const int delay : {300, 100, 200}) {
        auto spawned = set.spawn(delayed_value(delay, ms(delay)));
        if (!spawned) co_await set.shutdown();
        CHECK(spawned.has_value());
    }
    CHECK(set.len() == 3);
    for (const int expected : {100, 200, 300}) {
        auto next = co_await set.join_next();
        CHECK(next.has_value());
        CHECK(next->has_value());
        CHECK(**next == expected);
    }
    auto end = co_await set.join_next();
    CHECK(end.has_value());
    CHECK(!end->has_value());
    CHECK(set.is_empty());

    // Move-only results preserve their ownership through the set.
    mx::JoinSet<std::unique_ptr<int>> pointers;
    auto unique = pointers.spawn(unique_value());
    if (!unique) co_await pointers.shutdown();
    CHECK(unique.has_value());
    auto next = co_await pointers.join_next();
    CHECK(next.has_value());
    CHECK(next->has_value());
    CHECK(**next != nullptr && ***next == 77);
    co_return true;
}

mx::task<bool> shutdown_barrier_probe() {
    std::atomic<int> exited{0};
    mx::JoinSet<int> set;
    for (int index = 0; index < 8; ++index) {
        auto spawned = set.spawn(cancellable_sleeper(&exited));
        if (!spawned) co_await set.shutdown();
        CHECK(spawned.has_value());
    }
    co_await set.shutdown();
    CHECK(exited.load(std::memory_order_relaxed) == 8);
    CHECK(set.is_empty());
    CHECK(set.state() == mx::JoinSet<int>::State::drained);
    auto rejected = set.spawn(delayed_value(1, ms(1)));
    CHECK(!rejected.has_value());
    co_return true;
}

mx::task<bool> cancel_all_probe() {
    std::atomic<int> exited{0};
    mx::JoinSet<int> set;
    for (int index = 0; index < 3; ++index) {
        auto spawned = set.spawn(cancellable_sleeper(&exited));
        if (!spawned) co_await set.shutdown();
        CHECK(spawned.has_value());
    }
    // The set stays open after cancel_all, so new work is admitted again.
    set.cancel_all();
    auto respawned = set.spawn(delayed_value(9, ms(2)));
    if (!respawned) co_await set.shutdown();
    CHECK(respawned.has_value());
    auto next = co_await set.join_next();
    CHECK(next.has_value());
    CHECK(next->has_value());
    CHECK(**next == -1 || **next == 9);
    co_await set.shutdown();
    CHECK(exited.load(std::memory_order_relaxed) == 3);
    co_return true;
}

// Ignores cancellation for a bounded CPU interval, then exits. This gives the
// shutdown barrier a real drain window after the parent has been cancelled.
mx::task<int> stubborn_child(std::atomic<int>* exited) {
    const std::uint64_t until = mx::Clock::now_ns() + 2'000'000; // 2 ms
    while (mx::Clock::now_ns() < until) {
        (void)co_await mx::yield_now();
    }
    exited->fetch_add(1, std::memory_order_relaxed);
    co_return 0;
}

mx::task<int> shutdown_owner(mx::JoinSet<int>& set, std::atomic<bool>& returned,
                            std::atomic<bool>& ok) {
    co_await set.shutdown();
    ok.store(true, std::memory_order_release);
    returned.store(true, std::memory_order_release);
    co_return 0;
}

mx::task<bool> shutdown_cancellation_barrier_probe() {
    std::atomic<int> exited{0};
    std::atomic<bool> returned{false};
    std::atomic<bool> ok{false};
    mx::JoinSet<int> set;
    for (int index = 0; index < 32; ++index) {
        auto spawned = set.spawn(stubborn_child(&exited));
        if (!spawned) co_await set.shutdown();
        CHECK(spawned.has_value());
    }
    auto owner_admission = mx::spawn(shutdown_owner(set, returned, ok));
    if (!owner_admission) {
        co_await set.shutdown();
        std::fprintf(stderr, "spawn admission failed: %s\n", owner_admission.error().message().c_str());
        co_return false;
    }
    auto owner = std::move(*owner_admission);
    auto started = co_await mx::sleep_for(ms(3));
    CHECK(started.has_value());
    owner.cancel();
    auto joined = co_await std::move(owner);
    // The owner completes its masked cleanup and returns success even though a
    // cancellation request is pending.
    CHECK(joined == 0);
    // The parent's cancellation must not short-circuit the drain: when the
    // join returns, shutdown has observed every child exit.
    CHECK(returned.load(std::memory_order_acquire));
    CHECK(ok.load(std::memory_order_acquire));
    CHECK(exited.load(std::memory_order_relaxed) == 32);
    co_return true;
}

mx::task<bool> cancel_join_next_probe() {    std::atomic<int> exited{0};
    mx::JoinSet<int> set;
    auto child = set.spawn(cancellable_sleeper(&exited));
    if (!child) co_await set.shutdown();
    CHECK(child.has_value());
    auto waiter_admission = mx::spawn(join_waiter(set));
    if (!waiter_admission) {
        co_await set.shutdown();
        std::fprintf(stderr, "spawn admission failed: %s\n", waiter_admission.error().message().c_str());
        co_return false;
    }
    auto waiter = std::move(*waiter_admission);
    auto started = co_await mx::sleep_for(ms(5));
    CHECK(started.has_value());
    waiter.cancel();
    auto joined = co_await std::move(waiter);
    CHECK(!joined);
    CHECK(joined.error() ==
          std::make_error_code(std::errc::operation_canceled));
    co_await set.shutdown();
    CHECK(exited.load(std::memory_order_relaxed) == 1);
    co_return true;
}

mx::task<bool> destructor_detach_probe() {
    std::atomic<int> exited{0};
    {
        mx::JoinSet<int> set;
        for (int index = 0; index < 4; ++index) {
            auto spawned = set.spawn(cancellable_sleeper(&exited));
            if (!spawned) co_await set.shutdown();
            CHECK(spawned.has_value());
        }
        // The set cancels and detaches on scope exit; the runtime keeps running
        // those children until they observe cancellation and exit.
    }
    CHECK(co_await wait_for_counter(exited, 4));
    co_return true;
}

using Probe = mx::task<bool> (*)();

template <typename Runtime>
bool run_suite(Runtime& runtime, const char* name) {
    const struct {
        Probe fn;
        const char* label;
    } probes[] = {
        {&completion_order_probe, "completion_order"},
        {&shutdown_barrier_probe, "shutdown_barrier"},
        {&cancel_all_probe, "cancel_all"},
        {&shutdown_cancellation_barrier_probe, "shutdown_cancellation_barrier"},
        {&cancel_join_next_probe, "cancel_join_next"},
        {&destructor_detach_probe, "destructor_detach"},
    };
    bool ok = true;
    for (const auto& probe : probes) {
        auto result = runtime.block_on(probe.fn());
        if (!result || !*result) {
            std::fprintf(stderr, "join set probe failed: %s (%s)\n",
                         probe.label, name);
            ok = false;
        }
    }
    return ok;
}

} // namespace

int main() {
    bool ok = true;
    {
        mx::LocalRuntime runtime;
        ok = run_suite(runtime, "local") && ok;
    }
    {
        mx::Runtime<mx::WorkStealingScheduler> runtime{
            mx::WorkStealingOptions{.worker_threads = 4}};
        ok = run_suite(runtime, "work-stealing-4") && ok;
    }
    if (ok) {
        std::printf("ALL JOIN SET TESTS PASSED\n");
        return 0;
    }
    std::printf("JOIN SET TESTS FAILED\n");
    return 1;
}
