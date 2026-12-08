#include <muxio/muxio.hpp>

#include <array>
#include <atomic>
#include <cstdio>
#include <thread>

namespace mx = muxio;

struct ExternalWork : mx::Runnable {
    std::atomic<unsigned>* completed = nullptr;
    ExternalWork() { run_fn_ = [](mx::Runnable* node) noexcept {
        static_cast<ExternalWork*>(node)->completed->fetch_add(1, std::memory_order_relaxed);
    }; }
};

mx::task<bool> fair_reentry(std::atomic<unsigned>& completed) {
    // Drain this poll's cooperative budget; the root then reenters injection_.
    for (unsigned i = 0; i < 256; ++i) (void)co_await mx::cancellation_point();
    co_return completed.load(std::memory_order_relaxed) < 512;
}

mx::task<bool> external_vs_fair() {
    std::atomic<unsigned> completed{0};
    std::array<ExternalWork, 512> external;
    for (auto& node : external) node.completed = &completed;
    auto* runtime = mx::t_runtime;
    // Hold the sole worker here while the foreign publisher fills its lane.
    std::thread producer{[&] {
        for (auto& node : external) runtime->enqueue(&node);
    }};
    producer.join();
    const bool fair = co_await fair_reentry(completed);
    while (completed.load(std::memory_order_relaxed) != external.size()) {
        (void)co_await mx::yield_now();
    }
    co_return fair;
}

struct LocalSpinner : mx::Runnable {
    bool* stopped = nullptr;
    unsigned remaining = 512;
    unsigned* completed = nullptr;
    LocalSpinner() { run_fn_ = [](mx::Runnable* node) noexcept {
        auto& spinner = *static_cast<LocalSpinner*>(node);
        ++*spinner.completed;
        if (!*spinner.stopped && --spinner.remaining != 0) mx::t_runtime->enqueue(&spinner);
    }; }
};

mx::task<bool> external_local_vs_fair(unsigned phase) {
    for (unsigned i = 0; i < phase; ++i) (void)co_await mx::yield_now();
    std::atomic<unsigned> completed{0};
    std::array<ExternalWork, 512> external;
    for (auto& node : external) node.completed = &completed;
    bool stopped = false;
    unsigned local_completed = 0;
    std::array<LocalSpinner, 8> local;
    for (auto& node : local) {
        node.stopped = &stopped;
        node.completed = &local_completed;
        mx::t_runtime->enqueue(&node);
    }
    auto* runtime = mx::t_runtime;
    std::thread producer{[&] {
        for (auto& node : external) runtime->enqueue(&node);
    }};
    producer.join();
    // The first await past the cooperative budget schedules a fair reentry.
    // All three lanes and the private LIFO slot remain populated while this
    // real coroutine reentry waits in injection_. Finite spinners bound failure.
    for (unsigned i = 0; i <= mx::detail::cooperative_poll_budget; ++i) {
        (void)co_await mx::cancellation_point();
    }
    const auto selected = completed.load(std::memory_order_relaxed) + local_completed;
    // Even an immediate turn-4 selection must have begun a fresh poll budget;
    // without budget suspension this would still be exhausted here.
    const bool deferred = mx::detail::t_poll_budget != nullptr &&
        mx::detail::t_poll_budget->remaining == mx::detail::cooperative_poll_budget;
    const bool fair = deferred && selected < 16;
    if (!fair) std::printf("FAIL phase=%u: %u selections before fair reentry\n", phase, selected);
    stopped = true;
    while (completed.load(std::memory_order_relaxed) != external.size() ||
           runtime->ready_runnables() != 1) {
        (void)co_await mx::yield_now();
    }
    co_return fair;
}

int main() {
    mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 1}};
    const auto result = runtime.block_on(external_vs_fair());
    bool ok = result && *result;
    for (unsigned phase = 0; phase < 16; ++phase) {
        mx::DefaultRuntime phased{mx::WorkStealingOptions{.worker_threads = 1}};
        const auto combined = phased.block_on(external_local_vs_fair(phase));
        ok = combined && *combined && ok;
    }
    std::puts(ok ? "ALL SCHEDULER FAIRNESS TESTS PASSED" : "FAIL external lane starves fair reentry");
    return ok ? 0 : 1;
}
