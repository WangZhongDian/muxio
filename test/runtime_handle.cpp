#include <muxio/muxio.hpp>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <memory>
#include <system_error>
#include <thread>
#include <vector>

using namespace std::chrono_literals;
namespace mx = muxio;

static int failures = 0;
#define CHECK(value)                                                            \
    do {                                                                        \
        if (!(value)) {                                                         \
            std::printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #value);       \
            ++failures;                                                         \
        }                                                                       \
    } while (false)

static_assert(std::copyable<mx::RuntimeHandle>);

static mx::task<int> answer() { co_return 42; }

static mx::task<void> increment(std::atomic<int>& count) {
    count.fetch_add(1, std::memory_order_release);
    co_return {};
}

struct FrameProbe {
    std::shared_ptr<std::atomic<int>> live;

    explicit FrameProbe(std::shared_ptr<std::atomic<int>> value) : live(std::move(value)) {
        live->fetch_add(1, std::memory_order_relaxed);
    }
    FrameProbe(const FrameProbe& other) : live(other.live) {
        live->fetch_add(1, std::memory_order_relaxed);
    }
    FrameProbe(FrameProbe&& other) noexcept : live(std::move(other.live)) {}
    FrameProbe& operator=(const FrameProbe&) = delete;
    FrameProbe& operator=(FrameProbe&&) = delete;
    ~FrameProbe() {
        if (live) {
            live->fetch_sub(1, std::memory_order_release);
        }
    }
};

static mx::task<void> probed_task(FrameProbe probe) {
    (void)probe;
    co_return {};
}

struct Submission {
    mx::expected<mx::JoinHandle<void>, mx::error_code> result;
    ~Submission() {
        // Keep a successful task owned through block_on, then cooperatively
        // cancel and drain it before releasing any referenced state.
        if (result) {
            result->cancel();
        }
    }
};

static mx::task<mx::expected<bool, mx::error_code>> external_root(mx::RuntimeHandle handle, std::atomic<int>& count,
                                                   Submission& submission) {
    std::thread producer{[&]() noexcept {
        submission.result = handle.spawn(increment(count));
    }};
    auto&& _muxio_try_73 = co_await mx::sleep_for(20ms);
    if (!_muxio_try_73) co_return mx::fail(std::move(_muxio_try_73).error());
    producer.join();
    // block_on must drain the already-admitted child after this root returns.
    co_return static_cast<bool>(submission.result);
}

static mx::task<mx::expected<bool, mx::error_code>> local_external_root(mx::RuntimeHandle handle, mx::sync::Event& event,
                                                        std::atomic<int>& count, Submission& submission) {
    std::thread producer{[&]() noexcept {
        submission.result = handle.spawn(increment(count));
        event.set();
    }};
    auto woke = co_await event.wait();
    producer.join();
    auto&& _muxio_try_87 = woke;
    if (!_muxio_try_87) co_return mx::fail(std::move(_muxio_try_87).error());
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> local_yielding_external_root(
    mx::RuntimeHandle handle, unsigned phase) {
    for (unsigned turn = 0; turn < phase; ++turn) (void)co_await mx::yield_now();
    std::atomic<int> count{0};
    auto child = mx::expected<mx::JoinHandle<void>, mx::error_code>{
        mx::fail(std::errc::operation_in_progress)};
    // Publication completes while this root owns the sole scheduler thread.
    // The child is definitely in the foreign lane before any following yield.
    std::thread producer{[&]() noexcept { child = handle.spawn(increment(count)); }};
    producer.join();
    if (!child) co_return mx::fail(child.error());
    for (unsigned turn = 0; turn < 8; ++turn) (void)co_await mx::yield_now();
    // This root has continuously requeued locally, never quiesced or waited on
    // the child. External progress must not depend on draining the local queue.
    const bool progressed = count.load(std::memory_order_acquire) == 1;
    co_await std::move(*child); // Always drain, including the old starvation case.
    co_return progressed;
}

static mx::task<mx::expected<bool, mx::error_code>> drain_root(mx::RuntimeHandle handle, std::atomic<int>& count,
                                               Submission& submission) {
    std::thread producer{[&]() noexcept {
        submission.result = handle.spawn(increment(count));
        if (submission.result) {
            auto stopped = handle.shutdown();
            CHECK(static_cast<bool>(stopped));
        }
    }};
    auto&& _muxio_try_100 = co_await mx::sleep_for(20ms);
    if (!_muxio_try_100) co_return mx::fail(std::move(_muxio_try_100).error());
    producer.join();
    co_return static_cast<bool>(submission.result);
}

static mx::task<void> nested_cleanup(mx::RuntimeHandle handle, std::atomic<int>& count) {
    // A handle copied into an admitted task is still that task's internal
    // cleanup lane. It must not be confused with a foreign-thread submission.
    auto nested = handle.spawn(increment(count));
    CHECK(static_cast<bool>(nested));
    if (nested) {
        co_await std::move(*nested);
    }
    auto detached = handle.spawn_detached(increment(count));
    CHECK(static_cast<bool>(detached));
    co_return {};
}

static mx::task<mx::expected<bool, mx::error_code>> cleanup_root(mx::RuntimeHandle handle, std::atomic<int>& count) {
    auto stopped = handle.shutdown();
    CHECK(static_cast<bool>(stopped));

    std::thread foreign{[handle, &count]() mutable noexcept {
        auto child = handle.spawn(increment(count));
        CHECK(!child && child.error() == std::make_error_code(std::errc::operation_canceled));
        auto detached = handle.spawn_detached(increment(count));
        CHECK(!detached && detached.error() == std::make_error_code(std::errc::operation_canceled));
    }};
    foreign.join();

    // The root itself is already admitted, so its handle may launch cleanup
    // after shutdown. Those children may recursively launch more cleanup.
    auto nested = handle.spawn(nested_cleanup(handle, count));
    CHECK(static_cast<bool>(nested));
    if (nested) {
        co_await std::move(*nested);
    }
    co_return true;
}

struct RaceState {
    std::atomic<bool> start{false};
    std::atomic<int> executed{0};
    std::atomic<int> accepted{0};
    std::atomic<int> rejected{0};
};

static mx::task<void> last_quiescence_task(RaceState& state) {
    state.start.store(true, std::memory_order_release);
    state.executed.fetch_add(1, std::memory_order_relaxed);
    co_return {};
}

static mx::task<void> quiescence_root(mx::RuntimeHandle handle, RaceState& state) {
    auto child = handle.spawn_detached(last_quiescence_task(state));
    CHECK(static_cast<bool>(child));
    co_return {};
}

static mx::task<int> immediate() { co_return 7; }

int main() {
    // A default-constructed task owns no coroutine frame. The external
    // RuntimeHandle boundary still reports the rejection explicitly.
    {
        mx::LocalRuntime runtime;
        auto handle = runtime.handle();
        auto spawned = handle.spawn(mx::task<int>{});
        CHECK(!spawned &&
              spawned.error() == std::make_error_code(std::errc::invalid_argument));
        auto detached = handle.spawn_detached(mx::task<void>{});
        CHECK(!detached &&
              detached.error() == std::make_error_code(std::errc::invalid_argument));
    }
    {
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 2}};
        auto handle = runtime.handle();
        auto rejected = handle.spawn(answer());
        CHECK(!rejected && rejected.error() == std::make_error_code(std::errc::operation_not_permitted));

        std::atomic<int> count{0};
        Submission submission;
        auto result = runtime.block_on(external_root(handle, count, submission));
        CHECK(result && *result && count.load(std::memory_order_acquire) == 1);

        auto stopped = handle.spawn(answer());
        CHECK(!stopped && stopped.error() == std::make_error_code(std::errc::operation_not_permitted));
        auto shutdown = handle.shutdown();
        CHECK(!shutdown && shutdown.error() == std::make_error_code(std::errc::operation_not_permitted));

        auto reused = runtime.block_on(immediate());
        CHECK(reused && *reused == 7);
        auto after_reuse = handle.spawn(answer());
        CHECK(!after_reuse && after_reuse.error() == std::make_error_code(std::errc::operation_not_permitted));
    }
    {
        mx::LocalRuntime runtime;
        auto handle = runtime.handle();
        mx::sync::Event event;
        std::atomic<int> count{0};
        Submission submission;
        auto result = runtime.block_on(local_external_root(handle, event, count, submission));
        CHECK(result && *result && count.load(std::memory_order_acquire) == 1);
    }
    for (unsigned phase = 0; phase < 4; ++phase) {
        mx::LocalRuntime runtime;
        const auto result = runtime.block_on(local_yielding_external_root(runtime.handle(), phase));
        CHECK(result && *result);
    }
    {
        auto live = std::make_shared<std::atomic<int>>(0);
        mx::RuntimeHandle handle;
        {
            mx::LocalRuntime runtime;
            handle = runtime.handle();
            auto copy = handle;
            auto inactive = copy.spawn(probed_task(FrameProbe{live}));
            CHECK(!inactive && live->load(std::memory_order_acquire) == 0);
        }
        auto stopped = handle.spawn(probed_task(FrameProbe{live}));
        CHECK(!stopped && stopped.error() == std::make_error_code(std::errc::operation_not_permitted));
        CHECK(live->load(std::memory_order_acquire) == 0);
        auto detached = handle.spawn_detached(probed_task(FrameProbe{live}));
        CHECK(!detached && detached.error() == std::make_error_code(std::errc::operation_not_permitted));
        CHECK(live->load(std::memory_order_acquire) == 0);
        auto shutdown = handle.shutdown();
        CHECK(!shutdown && shutdown.error() == std::make_error_code(std::errc::operation_not_permitted));
    }
    {
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 2}};
        std::atomic<int> count{0};
        Submission submission;
        auto result = runtime.block_on(drain_root(runtime.handle(), count, submission));
        CHECK(result && *result && count.load(std::memory_order_acquire) == 1);
        auto rejected = runtime.handle().spawn(answer());
        CHECK(!rejected && rejected.error() == std::make_error_code(std::errc::operation_not_permitted));
    }
    {
        mx::LocalRuntime runtime;
        std::atomic<int> count{0};
        auto result = runtime.block_on(cleanup_root(runtime.handle(), count));
        CHECK(result && *result && count.load(std::memory_order_acquire) == 2);
    }
    {
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 2}};
        auto handle = runtime.handle();
        for (int iteration = 0; iteration < 200; ++iteration) {
            RaceState state;
            std::thread producer{[handle, &state]() mutable noexcept {
                while (!state.start.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                auto child = handle.spawn(increment(state.executed));
                if (child) {
                    state.accepted.fetch_add(1, std::memory_order_relaxed);
                    // The runtime owns completion before block_on returns.
                    // Releasing the completed owner is safe outside the run.
                } else {
                    const auto error = child.error();
                    CHECK(error == std::make_error_code(std::errc::operation_canceled) ||
                          error == std::make_error_code(std::errc::operation_not_permitted));
                    state.rejected.fetch_add(1, std::memory_order_relaxed);
                }
            }};
            auto result = runtime.block_on(quiescence_root(handle, state));
            // Startup failure may prevent the root from releasing this thread.
            state.start.store(true, std::memory_order_release);
            producer.join();
            CHECK(result.has_value());
            CHECK(state.executed.load(std::memory_order_acquire) == 1 + state.accepted.load());
            CHECK(state.accepted.load() + state.rejected.load() == 1);
        }
    }
    if (failures == 0) {
        std::printf("ALL RUNTIME HANDLE TESTS PASSED\n");
        return 0;
    }
    std::printf("FAILED (%d)\n", failures);
    return 1;
}
