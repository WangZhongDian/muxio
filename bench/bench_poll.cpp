#include <muxio/muxio.hpp>

#include <chrono>
#include <coroutine>
#include <cstdio>

namespace mx = muxio;

// Suspend once per iteration, resuming directly through the stored handle.
// Measures the raw "poll -> suspend" round trip.
struct SuspendPoint {
    std::coroutine_handle<>* out;
    [[nodiscard]] bool await_ready() const noexcept { return false; }
    void await_suspend(std::coroutine_handle<> h) const noexcept { *out = h; }
    void await_resume() const noexcept {}
};

mx::task<void> pingpong(long n, std::coroutine_handle<>* out) {
    for (long i = 0; i < n; ++i) {
        co_await SuspendPoint{out};
    }
    co_return {};
}

// Suspend and immediately re-schedule through the checked yield API.
// Measures the full "wake -> enqueue -> dequeue -> resume" path.
mx::task<mx::status<mx::error_code>> yield_loop(long n) {
    for (long i = 0; i < n; ++i) {
        auto yielded = co_await mx::yield_now();
        auto&& _muxio_try_30 = yielded;
        if (!_muxio_try_30) co_return mx::fail(std::move(_muxio_try_30).error());
    }
    co_return mx::status<mx::error_code>{};
}

static volatile int g_sink = 0;
static void noop(void*) { g_sink = 1; }

int main() {
    constexpr long N = 5'000'000;

    // Baseline: the same number of indirect calls with no coroutine machinery.
    // The function pointer is volatile so the compiler cannot devirtualize it.
    {
        void (*volatile fn)(void*) = &noop;
        const auto t0 = std::chrono::steady_clock::now();
        for (long i = 0; i < N; ++i) {
            fn(nullptr);
        }
        const auto t1 = std::chrono::steady_clock::now();
        const double ns = std::chrono::duration<double, std::nano>(t1 - t0).count() / N;
        std::printf("baseline indirect call: %7.2f ns\n", ns);
    }

    {
        mx::RuntimeContext context;
        std::coroutine_handle<> h{};
        auto t = pingpong(N, &h);
        auto handle = t.release();
        // Raw resumes bypass scheduling, but final_suspend still needs a bound
        // root control. Keep binding and reclamation outside the timed loop.
        handle.promise().bind(&context, false);
        auto& control = handle.promise().control();
        handle.resume();
        const auto t0 = std::chrono::steady_clock::now();
        for (long i = 0; i < N; ++i) {
            handle.resume();
        }
        const auto t1 = std::chrono::steady_clock::now();
        const double ns = std::chrono::duration<double, std::nano>(t1 - t0).count() / N;
        std::printf("resume+suspend       : %7.2f ns\n", ns);
        const bool succeeded = handle.done() && handle.promise().has_result();
        // There is no executor tail to publish completion for this raw root.
        control.finish_completed();
        control.reclaim_root();
        if (!succeeded) {
            return 1;
        }
    }

    {
        mx::LocalRuntime runtime;
        const auto t0 = std::chrono::steady_clock::now();
        auto result = runtime.block_on(yield_loop(N));
        const auto t1 = std::chrono::steady_clock::now();
        if (!result || !*result) {
            return 1;
        }
        const double ns = std::chrono::duration<double, std::nano>(t1 - t0).count() / N;
        std::printf("wake+schedule+resume : %7.2f ns\n", ns);
    }

    {
        constexpr long M = 2'000'000;
        const auto t0 = std::chrono::steady_clock::now();
        for (long i = 0; i < M; ++i) {
            auto t = pingpong(0, nullptr);
            (void)t;
        }
        const auto t1 = std::chrono::steady_clock::now();
        const double ns = std::chrono::duration<double, std::nano>(t1 - t0).count() / M;
        std::printf("frame create+destroy : %7.2f ns\n", ns);
    }

    return 0;
}
