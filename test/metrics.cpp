#include <muxio/muxio.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <vector>

namespace mx = muxio;
using namespace std::chrono_literals;

static int failures = 0;
#define CHECK(value)                                                            \
    do {                                                                        \
        if (!(value)) {                                                         \
            std::printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #value);        \
            ++failures;                                                         \
        }                                                                       \
    } while (false)

namespace {

mx::task<int> leaf(int value) { co_return value; }

mx::task<mx::expected<int, mx::error_code>> workload() {
    auto a_admission = mx::spawn(leaf(1));
    if (!a_admission) co_return mx::fail(a_admission.error());
    auto a = std::move(*a_admission);
    auto b_admission = mx::spawn(leaf(2));
    if (!b_admission) {
        if (a.valid()) a.cancel();
        if (a.valid()) (void)co_await a;
        co_return mx::fail(b_admission.error());
    }
    auto b = std::move(*b_admission);
    auto c_admission = mx::spawn(leaf(3));
    if (!c_admission) {
        if (a.valid()) a.cancel();
        if (b.valid()) b.cancel();
        if (a.valid()) (void)co_await a;
        if (b.valid()) (void)co_await b;
        co_return mx::fail(c_admission.error());
    }
    auto c = std::move(*c_admission);
    auto ra = co_await std::move(a);
    auto rb = co_await std::move(b);
    auto rc = co_await std::move(c);
    auto slept = co_await mx::sleep_for(1ms);
    if (!slept) {
        co_return mx::fail(slept.error());
    }
    co_return ra + rb + rc;
}

void slow_poll_hook(void* context, const mx::SlowPollInfo& info) noexcept {
    auto* count = static_cast<std::atomic<std::uint64_t>*>(context);
    if (info.elapsed_ns > 0) {
        count->fetch_add(1, std::memory_order_relaxed);
    }
}

} // namespace

int main() {
    {
        // A wait admitted on worker 0 may retire on worker 1. Never clamp
        // individual slots: the signed balances must cancel in the aggregate.
        mx::detail::RuntimeMetricsState state;
        state.set_worker_count(2);
        state.record_readiness_wait(0, 1);
        CHECK(state.snapshot().pending_readiness_io == 1);
        state.record_readiness_wait(1, -1);
        const auto metrics = state.snapshot();
        CHECK(metrics.pending_readiness_io == 0);
        CHECK(metrics.workers[0].readiness_io_balance == 1);
        CHECK(metrics.workers[1].readiness_io_balance == -1);
    }
    {
        mx::LocalRuntime runtime;
        auto result = runtime.block_on(workload());
        CHECK(result.has_value());
        CHECK(result && *result == 6);

        const auto metrics = runtime.metrics();
        CHECK(metrics.tasks_spawned >= 4);
        CHECK(metrics.tasks_completed == metrics.tasks_spawned);
        CHECK(metrics.active_tasks == 0);
        CHECK(metrics.ready_runnables == 0);
        CHECK(metrics.polls >= metrics.tasks_spawned);
        CHECK(metrics.poll_time_ns_total > 0);
        CHECK(metrics.poll_time_ns_max > 0);
        CHECK(metrics.poll_time_ns_max <= metrics.poll_time_ns_total);
        CHECK(metrics.workers.size() == 1);
        CHECK(metrics.worker_queue_depths.size() == 1);
        CHECK(metrics.external_injections >= 1); // the root task is injected
    }

    {
        std::atomic<std::uint64_t> hook_calls{0};
        mx::LocalRuntime runtime;
        runtime.set_slow_poll_hook(1ns, &slow_poll_hook, &hook_calls);
        auto result = runtime.block_on(workload());
        CHECK(result.has_value());
        const auto metrics = runtime.metrics();
        CHECK(metrics.slow_polls > 0);
        CHECK(hook_calls.load(std::memory_order_relaxed) == metrics.slow_polls);
    }

    {
        mx::Runtime<mx::WorkStealingScheduler> runtime{
            mx::WorkStealingOptions{.worker_threads = 3}};
        auto result = runtime.block_on(workload());
        CHECK(result.has_value());
        const auto metrics = runtime.metrics();
        CHECK(metrics.active_tasks == 0);
        CHECK(metrics.workers.size() == 3);
        CHECK(metrics.worker_queue_depths.size() == 3);
        CHECK(metrics.polls > 0);
        CHECK(metrics.poll_time_ns_total > 0);
    }

    if (failures == 0) {
        std::puts("ALL METRICS TESTS PASSED");
        return 0;
    }
    return 1;
}
