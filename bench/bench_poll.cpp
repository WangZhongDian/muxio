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

// Suspend and immediately re-schedule through the waker + executor.
// Measures the full "wake -> enqueue -> dequeue -> resume" path.
struct Yield {
    [[nodiscard]] bool await_ready() const noexcept { return false; }
    template <typename P>
    void await_suspend(std::coroutine_handle<P> h) const noexcept {
        h.promise().waker().wake();
    }
    void await_resume() const noexcept {}
};

mx::task<void> yield_loop(long n) {
    for (long i = 0; i < n; ++i) {
        co_await Yield{};
    }
    co_return {};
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
        std::coroutine_handle<> h{};
        auto t = pingpong(N, &h);
        auto handle = t.release();
        handle.resume();
        const auto t0 = std::chrono::steady_clock::now();
        for (long i = 0; i < N; ++i) {
            handle.resume();
        }
        const auto t1 = std::chrono::steady_clock::now();
        const double ns = std::chrono::duration<double, std::nano>(t1 - t0).count() / N;
        std::printf("resume+suspend       : %7.2f ns\n", ns);
        handle.destroy();
    }

    {
        mx::Executor exec;
        mx::ExecutorScope scope{&exec};
        auto t = yield_loop(N);
        auto h = t.release();
        h.promise().exec_ = &exec;
        h.promise().schedule();
        const auto t0 = std::chrono::steady_clock::now();
        exec.run_until([&]() noexcept { return h.done(); });
        const auto t1 = std::chrono::steady_clock::now();
        const double ns = std::chrono::duration<double, std::nano>(t1 - t0).count() / N;
        std::printf("wake+schedule+resume : %7.2f ns\n", ns);
        h.destroy();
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
