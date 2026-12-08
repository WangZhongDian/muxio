#include <muxio/muxio.hpp>

#include <cstdio>
#include <type_traits>

namespace mx = muxio;

static_assert(!mx::diagnostics::enabled);
static_assert(std::is_empty_v<mx::detail::RuntimeMetricsState>);

template <std::destructible T>
constexpr bool has_diagnostic_payload() {
    return requires(T& value) { value.diagnostics; };
}
static_assert(!has_diagnostic_payload<mx::detail::TaskControl>());

// Exported separately so -O0 object inspection can verify execute contains no
// clock reads, registry calls, diagnostic RMWs or slow-poll branch.
void production_execute(mx::RuntimeContext& context, mx::Runnable& runnable) {
    context.execute(&runnable);
}

mx::task<int> answer() { co_return 42; }

int main() {
    mx::LocalRuntime runtime;
    int hooks = 0;
    runtime.set_slow_poll_hook(std::chrono::nanoseconds{1},
        [](void* context, const mx::SlowPollInfo&) noexcept {
            ++*static_cast<int*>(context);
        }, &hooks);
    auto result = runtime.block_on(mx::diagnostics::annotate(answer(), "ignored", 123));
    auto metrics = runtime.metrics();
    const bool ok = result && *result == 42 && hooks == 0 &&
        !metrics.diagnostics_enabled && metrics.polls == 0 &&
        metrics.poll_time_ns_total == 0 && metrics.tasks_spawned == 0 &&
        metrics.tasks_completed == 0 && metrics.active_tasks == 0 &&
        metrics.ready_runnables == 0 && metrics.workers.empty() &&
        mx::diagnostics::live_tasks().empty() && runtime.diagnostic_tasks().empty() &&
        runtime.diagnostic_task_count() == 0;
    std::puts(ok ? "ALL DISABLED DIAGNOSTICS TESTS PASSED" : "FAIL disabled diagnostics");
    return ok ? 0 : 1;
}
