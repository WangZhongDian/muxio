#include <muxio/muxio.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>

namespace mx = muxio;
using namespace std::chrono_literals;

struct CancellationState {
    std::atomic<bool> started{false};
};

mx::task<mx::expected<int, mx::error_code>> cancellable_task(CancellationState& state) {
    state.started.store(true, std::memory_order_release);
    auto waited = co_await mx::sleep_for(1s);
    if (!waited) {
        std::puts("cancellation received; running cleanup");
        {
            auto shield = co_await mx::cancellation_shield();
            auto cleanup = co_await mx::sleep_for(1ms);
            if (!cleanup) {
                co_return mx::fail(std::move(cleanup).error());
            }
        }
        auto cancellation = co_await mx::cancellation_point();
        if (!cancellation) {
            co_return mx::fail(std::move(cancellation).error());
        }
    }
    co_return 1;
}

mx::task<mx::expected<int, mx::error_code>> slow_task() {
    auto slept = co_await mx::sleep_for(100ms);
    if (!slept) {
        co_return mx::fail(std::move(slept).error());
    }
    co_return 7;
}

mx::task<mx::status<mx::error_code>> demo() {
    CancellationState state;
    auto child = mx::spawn(cancellable_task(state));
    if (!child) {
        co_return mx::fail(std::move(child).error());
    }
    while (!state.started.load(std::memory_order_acquire)) {
        auto yielded = co_await mx::yield_now();
        if (!yielded) {
            co_return mx::fail(std::move(yielded).error());
        }
    }

    child->cancel();
    auto cancelled = co_await std::move(*child);
    if (!cancelled) {
        co_return mx::fail(std::move(cancelled).error());
    }
    if (!*cancelled) {
        std::printf("joined cancellation: %s\n", cancelled->error().message().c_str());
    }

    auto timed = co_await mx::timeout(10ms, slow_task());
    if (!timed) {
        std::printf("timeout result: %s\n", timed.error().message().c_str());
    } else if (!*timed) {
        std::printf("timed task result: %s\n", timed->error().message().c_str());
    }
    co_return mx::status<mx::error_code>{};
}

int main() {
    mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 2}};
    auto result = runtime.block_on(demo());
    return result && *result ? 0 : 1;
}
