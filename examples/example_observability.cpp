#include <muxio/muxio.hpp>

#include <chrono>
#include <cstdint>
#include <cstdio>

namespace mx = muxio;
using namespace std::chrono_literals;

namespace {

constexpr std::uint64_t to_ms(std::uint64_t ns) { return ns / 1'000'000; }

mx::task<mx::expected<int, mx::error_code>> renew_lease(int cycles) {
    int renewals = 0;
    for (int i = 0; i < cycles; ++i) {
        auto slept = co_await mx::sleep_for(100ms);
        if (!slept) {
            co_return mx::fail(slept.error());
        }
        ++renewals;
    }
    co_return renewals;
}

mx::task<mx::expected<int, mx::error_code>> retry_with_backoff(
    int& attempts) {
    for (int attempt = 1; attempt <= 4; ++attempt) {
        auto slept = co_await mx::sleep_for(
            std::chrono::milliseconds{10 * (1 << (attempt - 1))});
        if (!slept) {
            co_return mx::fail(slept.error());
        }
        attempts = attempt;
    }
    co_return attempts;
}

mx::task<int> slow_operation() {
    auto slept = co_await mx::sleep_for(1s);
    co_return slept ? 1 : -1;
}

mx::task<mx::expected<bool, mx::error_code>> timed_work() {
    auto result = co_await mx::timeout(50ms, slow_operation());
    if (result.has_value()) {
        co_return false;
    }
    co_return result.error() == std::make_error_code(std::errc::timed_out);
}

void slow_poll_hook(void* context, const mx::SlowPollInfo& info) noexcept {
    auto* count = static_cast<std::uint64_t*>(context);
    if (info.elapsed_ns > 0) {
        ++*count;
    }
}

} // namespace

int main() {
    std::printf("diagnostics: %s (enable with xmake f --diagnostics=y)\n",
                mx::diagnostics::enabled ? "enabled" : "compiled out");
    mx::ManualClock clock;
    mx::LocalRuntime runtime;
    runtime.set_clock(clock);
    std::uint64_t slow_polls = 0;
    runtime.set_slow_poll_hook(1us, &slow_poll_hook, &slow_polls);

    std::printf("virtual clock starts at %llu ms\n",
                static_cast<unsigned long long>(to_ms(clock.now_ns())));

    auto lease = runtime.block_on(renew_lease(5));
    if (!lease) {
        std::puts("lease simulation failed");
        return 1;
    }
    std::printf("lease renewals: %d, clock=%llu ms\n", *lease,
                static_cast<unsigned long long>(to_ms(clock.now_ns())));

    clock.set_ns(0);
    int attempts = 0;
    auto retry = runtime.block_on(retry_with_backoff(attempts));
    if (!retry) {
        std::puts("retry simulation failed");
        return 1;
    }
    std::printf("retry attempts: %d, virtual elapsed=%llu ms\n", *retry,
                static_cast<unsigned long long>(to_ms(clock.now_ns())));

    clock.set_ns(0);
    auto timeout = runtime.block_on(timed_work());
    if (!timeout || !*timeout) {
        std::puts("timeout simulation failed");
        return 1;
    }
    std::printf("timeout fired at %llu ms\n",
                static_cast<unsigned long long>(to_ms(clock.now_ns())));

    const auto metrics = runtime.metrics();
    std::printf(
        "metrics: tasks=%llu/%llu active=%zu polls=%llu budget-yields=%llu "
        "slow-polls=%llu\n",
        static_cast<unsigned long long>(metrics.tasks_completed),
        static_cast<unsigned long long>(metrics.tasks_spawned),
        metrics.active_tasks,
        static_cast<unsigned long long>(metrics.polls),
        static_cast<unsigned long long>(metrics.budget_yields),
        static_cast<unsigned long long>(metrics.slow_polls));
    std::printf("slow-poll hook calls: %llu\n",
                static_cast<unsigned long long>(slow_polls));
    return 0;
}
