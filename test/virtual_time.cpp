#include <muxio/muxio.hpp>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <system_error>
#include <thread>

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

constexpr std::uint64_t ms_ns(std::uint64_t value) { return value * 1'000'000; }

mx::task<void> sleep_mark(std::chrono::nanoseconds delay, int marker,
                          std::array<int, 3>& order, std::atomic<int>& next) {
    auto slept = co_await mx::sleep_for(delay);
    if (slept) {
        const int index = next.fetch_add(1, std::memory_order_acq_rel);
        if (index >= 0 && index < static_cast<int>(order.size())) {
            order[static_cast<std::size_t>(index)] = marker;
        }
    }
    co_return {};
}

mx::task<mx::expected<bool, mx::error_code>> ordered_sleeps(
    std::array<int, 3>& order, std::atomic<int>& next) {
    auto a_admission = mx::spawn(sleep_mark(30ms, 30, order, next));
    if (!a_admission) co_return mx::fail(a_admission.error());
    auto a = std::move(*a_admission);
    auto b_admission = mx::spawn(sleep_mark(10ms, 10, order, next));
    if (!b_admission) {
        if (a.valid()) a.cancel();
        if (a.valid()) (void)co_await a;
        co_return mx::fail(b_admission.error());
    }
    auto b = std::move(*b_admission);
    auto c_admission = mx::spawn(sleep_mark(20ms, 20, order, next));
    if (!c_admission) {
        if (a.valid()) a.cancel();
        if (b.valid()) b.cancel();
        if (a.valid()) (void)co_await a;
        if (b.valid()) (void)co_await b;
        co_return mx::fail(c_admission.error());
    }
    auto c = std::move(*c_admission);
    co_await std::move(a);
    co_await std::move(b);
    co_await std::move(c);
    co_return true;
}

mx::task<int> long_sleeper() {
    auto slept = co_await mx::sleep_for(100ms);
    co_return slept ? 7 : -1;
}

mx::task<mx::expected<bool, mx::error_code>> negative_timeout_case(mx::ManualClock& clock) {
    // A non-positive timeout must expire at the current instant, not become a
    // multi-century unsigned delay.
    auto result = co_await mx::timeout(-1ns, long_sleeper());
    if (result.has_value()) {
        co_return false;
    }
    if (result.error() != std::make_error_code(std::errc::timed_out)) {
        std::printf("negative timeout: %s\n", result.error().message().c_str());
        co_return false;
    }
    if (clock.now_ns() != 0) {
        std::printf("negative timeout advanced clock to %llu\n",
                    static_cast<unsigned long long>(clock.now_ns()));
    }
    co_return clock.now_ns() == 0;
}

mx::task<mx::expected<bool, mx::error_code>> timeout_case(mx::ManualClock& clock) {
    auto result = co_await mx::timeout(50ms, long_sleeper());
    if (result.has_value()) {
        co_return false;
    }
    if (result.error() != std::make_error_code(std::errc::timed_out)) {
        co_return false;
    }
    co_return clock.now_ns() == ms_ns(50);
}

mx::task<bool> retry_backoff() {
    for (int attempt = 0; attempt < 5; ++attempt) {
        auto slept = co_await mx::sleep_for(10ms);
        if (!slept) {
            co_return false;
        }
    }
    co_return true;
}

mx::task<bool> interval_ticks() {
    mx::Interval interval{10ms};
    for (int tick = 0; tick < 3; ++tick) {
        auto result = co_await interval.tick();
        if (!result) {
            co_return false;
        }
    }
    co_return true;
}

mx::task<bool> sleep_until_deadline() {
    auto slept = co_await mx::sleep_until(mx::Clock::now() + 25ms);
    co_return static_cast<bool>(slept);
}

template <typename Runtime>
void run_scenarios(Runtime& runtime, mx::ManualClock& clock) {
    const std::uint64_t real_start = mx::Clock::now_ns();

    {
        std::array<int, 3> order{-1, -1, -1};
        std::atomic<int> next{0};
        auto result = runtime.block_on(ordered_sleeps(order, next));
        CHECK(result.has_value());
        CHECK(result && *result);
        CHECK(order[0] == 10);
        CHECK(order[1] == 20);
        CHECK(order[2] == 30);
        CHECK(clock.now_ns() == ms_ns(30));
    }

    clock.set_ns(0);
    {
        auto result = runtime.block_on(timeout_case(clock));
        CHECK(result.has_value());
        CHECK(result && *result);
        CHECK(clock.now_ns() == ms_ns(50));
    }

    clock.set_ns(0);
    {
        auto result = runtime.block_on(retry_backoff());
        CHECK(result && *result);
        CHECK(clock.now_ns() == ms_ns(50));
    }

    clock.set_ns(0);
    {
        auto result = runtime.block_on(negative_timeout_case(clock));
        CHECK(result.has_value());
        CHECK(result && *result);
        CHECK(clock.now_ns() == 0);
    }

    clock.set_ns(0);
    {
        auto result = runtime.block_on(interval_ticks());
        CHECK(result && *result);
        CHECK(clock.now_ns() == ms_ns(30));
    }

    clock.set_ns(0);
    {
        auto result = runtime.block_on(sleep_until_deadline());
        CHECK(result && *result);
        // sleep_until is expressed in steady-clock terms, so mapping it into
        // virtual time includes the real microseconds between building the
        // time_point and arming the awaiter.
        CHECK(clock.now_ns() >= ms_ns(24));
        CHECK(clock.now_ns() <= ms_ns(26));
    }

    // The five scenarios add up to 185 ms of virtual time. A deterministic
    // fast-forward must finish far below that in wall-clock time.
    const std::uint64_t elapsed = mx::Clock::now_ns() - real_start;
    std::printf("virtual-time scenarios: %llu ms virtual, %llu ms real\n",
                static_cast<unsigned long long>(185),
                static_cast<unsigned long long>(elapsed / 1'000'000));
    CHECK(elapsed < 500'000'000ULL);

    // Real clock helpers stay real even with a manual runtime clock.
    CHECK(mx::Clock::now_ns() >= real_start);
}

// A timer node may be popped and have its waker running while the awaiting
// frame is cancelled and destroyed. remove() must wait for that callback to
// retire before it lets the caller release the node's context.
void timer_callback_retirement() {
    struct FenceState {
        std::atomic<bool> entered{false};
        std::atomic<bool> finished{false};
    } state;
    mx::TimerEntry entry{};
    entry.deadline_ns = 0;
    entry.waker = mx::Waker{&state, [](void* context) noexcept {
        auto* self = static_cast<FenceState*>(context);
        self->entered.store(true, std::memory_order_release);
        std::this_thread::sleep_for(std::chrono::milliseconds{20});
        self->finished.store(true, std::memory_order_release);
    }};
    mx::TimerShards shards;
    shards.push(&entry);
    std::thread reactor{[&shards] { shards.fire_expired(1); }};
    while (!state.entered.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
    shards.remove(&entry);
    CHECK(state.finished.load(std::memory_order_acquire));
    reactor.join();
}

void no_advance_during_poll() {
    mx::ManualClock clock;
    mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 3}};
    runtime.set_clock(clock);
    struct PollGate : mx::Runnable {
        std::atomic<bool> entered{false};
        std::atomic<bool> released{false};
        PollGate() { run_fn_ = [](mx::Runnable* node) noexcept {
            auto& gate = *static_cast<PollGate*>(node);
            gate.entered.store(true, std::memory_order_release);
            gate.released.wait(false, std::memory_order_acquire);
        }; }
    } gate;
    // Test-only blocked poll. Production blocking jobs still use spawn_blocking.
    const auto driver = [&]() -> mx::task<bool> {
        mx::t_runtime->enqueue(&gate);
        auto slept = co_await mx::sleep_for(10ms);
        co_return slept.has_value();
    };
    bool result = false;
    std::thread runner{[&] {
        const auto completed = runtime.block_on(driver());
        result = completed && *completed;
    }};
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (!gate.entered.load(std::memory_order_acquire) &&
           std::chrono::steady_clock::now() < deadline) std::this_thread::yield();
    const bool entered = gate.entered.load(std::memory_order_acquire);
    std::this_thread::sleep_for(10ms);
    const bool stationary = clock.now_ns() == 0;
    gate.released.store(true, std::memory_order_release);
    gate.released.notify_all();
    runner.join();
    CHECK(entered && stationary && result);
    CHECK(clock.now_ns() == ms_ns(10));
}

} // namespace

int main() {
    timer_callback_retirement();
    no_advance_during_poll();
    {
        mx::ManualClock clock;
        mx::LocalRuntime runtime;
        runtime.set_clock(clock);
        run_scenarios(runtime, clock);
    }
    {
        mx::ManualClock clock;
        mx::Runtime<mx::WorkStealingScheduler> runtime{
            mx::WorkStealingOptions{.worker_threads = 3}};
        runtime.set_clock(clock);
        run_scenarios(runtime, clock);
    }

    if (failures == 0) {
        std::puts("ALL VIRTUAL TIME TESTS PASSED");
        return 0;
    }
    return 1;
}
