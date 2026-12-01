#include <muxio/muxio.hpp>

#include <chrono>
#include <cstdio>
#include <expected>
#include <limits>
#include <system_error>
#include <utility>

namespace mx = muxio;

namespace {

using IntResult = std::expected<int, mx::error_code>;

mx::task<IntResult> source() { co_return 1; }

mx::task<IntResult> step_async(int value) { co_return value + 1; }

IntResult step_sync(int value) { return value + 1; }

int step_transform(int value) { return value + 1; }

/// Three-node error-handling chain: two async fallible steps and one sync map.
mx::task<IntResult> chain_pipeline() {
    return mx::flow(source())
        .and_then(step_async)
        .and_then(step_sync)
        .map(step_transform)
        .run();
}

/// Equivalent hand-written coroutine body: one frame instead of one per node.
mx::task<IntResult> baseline_pipeline() {
    auto first = co_await source();
    if (!first) {
        co_return mx::fail(std::move(first).error());
    }
    auto second = co_await step_async(*first);
    if (!second) {
        co_return mx::fail(std::move(second).error());
    }
    auto third = step_sync(*second);
    if (!third) {
        co_return mx::fail(std::move(third).error());
    }
    co_return step_transform(*third);
}

template <typename Factory>
mx::task<mx::status<mx::error_code>> measure_loop(Factory make, int iterations, int& sink) {
    for (int index = 0; index < iterations; ++index) {
        auto result = co_await make();
        auto&& _muxio_try_54 = result;
        if (!_muxio_try_54) co_return mx::fail(std::move(_muxio_try_54).error());
        sink += *result;
    }
    co_return {};
}

template <typename Factory>
long long run_once(Factory make, int iterations, int& sink) {
    mx::LocalRuntime runtime;
    auto started = std::chrono::steady_clock::now();
    auto result = runtime.block_on(measure_loop(make, iterations, sink));
    auto finished = std::chrono::steady_clock::now();
    if (!result || !*result) {
        std::printf("pipeline failed\n");
        return -1;
    }
    return std::chrono::duration_cast<std::chrono::nanoseconds>(finished - started).count();
}

constexpr int iterations = 20000;
constexpr int repeats = 5;

template <typename Factory>
long long best_ns(Factory make) {
    long long best = std::numeric_limits<long long>::max();
    int sink = 0;
    // Warm up once, then keep the best of several runs.
    for (int repeat = 0; repeat <= repeats; ++repeat) {
        sink = 0;
        auto ns = run_once(make, iterations, sink);
        if (ns < 0) {
            return -1;
        }
        if (repeat != 0 && ns < best) {
            best = ns;
        }
    }
    if (sink != iterations * 4) {
        std::printf("unexpected sink %d\n", sink);
        return -1;
    }
    return best;
}

} // namespace

int main() {
    auto chain_ns = best_ns([] { return chain_pipeline(); });
    auto baseline_ns = best_ns([] { return baseline_pipeline(); });
    if (chain_ns < 0 || baseline_ns < 0) {
        return 1;
    }

    const double chain_per_op = static_cast<double>(chain_ns) / iterations;
    const double baseline_per_op = static_cast<double>(baseline_ns) / iterations;
    const double delta = chain_per_op - baseline_per_op;
    std::printf("iterations   : %d\n", iterations);
    std::printf("chain        : %.1f ns/op\n", chain_per_op);
    std::printf("baseline     : %.1f ns/op\n", baseline_per_op);
    std::printf("delta        : %.1f ns/op\n", delta);
    std::printf("per node     : %.1f ns (3 extra chain frames)\n", delta / 3.0);
    return 0;
}
