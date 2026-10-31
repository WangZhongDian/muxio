#include <muxio/muxio.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>

namespace mx = muxio;
using namespace std::chrono_literals;

struct CancellationState {
    std::atomic<bool> started{false};
};

mx::task<int> cancellable_task(CancellationState& state) {
    state.started.store(true, std::memory_order_release);
    auto waited = co_await mx::sleep_for(1s);
    if (!waited) {
        std::puts("cancellation received; running cleanup");
        {
            auto shield = co_await mx::cancellation_shield();
            MUXIO_CO_TRY(co_await mx::sleep_for(1ms));
        }
        MUXIO_CO_TRY(co_await mx::cancellation_point());
    }
    co_return 1;
}

mx::task<int> slow_task() {
    MUXIO_CO_TRY(co_await mx::sleep_for(100ms));
    co_return 7;
}

mx::task<void> demo() {
    CancellationState state;
    auto child = mx::spawn(cancellable_task(state));
    while (!state.started.load(std::memory_order_acquire)) {
        MUXIO_CO_TRY(co_await mx::yield_now());
    }

    child.cancel();
    auto cancelled = co_await child;
    if (!cancelled) {
        std::printf("joined cancellation: %s\n", cancelled.error().message().c_str());
    }

    auto timed = co_await mx::timeout(10ms, slow_task());
    if (!timed) {
        std::printf("timeout result: %s\n", timed.error().message().c_str());
    }
    co_return {};
}

int main() {
    mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 2}};
    auto result = runtime.block_on(demo());
    return result ? 0 : 1;
}
