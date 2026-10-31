#include <muxio/muxio.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <system_error>
#include <string_view>
#include <thread>

using namespace std::chrono_literals;
namespace mx = muxio;

template <typename T>
auto run(mx::task<T> t) {
    mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 4}};
    return runtime.block_on(std::move(t));
}

static int g_fail = 0;

#define CHECK(cond)                                                          \
    do {                                                                     \
        if (!(cond)) {                                                       \
            std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); \
            ++g_fail;                                                        \
        }                                                                    \
    } while (0)

mx::task<int> answer() { co_return 42; }

mx::task<int> add_tasks() {
    auto a = co_await answer();
    MUXIO_CO_TRY(a);
    auto b = co_await answer();
    MUXIO_CO_TRY(b);
    co_return *a + *b;
}

mx::task<int> fail_now() { co_return mx::fail(std::errc::invalid_argument); }

mx::task<int> propagate() {
    auto r = co_await fail_now();
    MUXIO_CO_TRY(r);
    co_return *r;
}

mx::task<void> sleep_ms(int ms) {
    MUXIO_CO_TRY(co_await mx::sleep_for(std::chrono::milliseconds{ms}));
    co_return {};
}

mx::task<int> slow_ms(int ms) {
    MUXIO_CO_TRY(co_await mx::sleep_for(std::chrono::milliseconds{ms}));
    co_return 7;
}

mx::task<bool> test_timeout_success() {
    auto r = co_await mx::timeout(1s, answer());
    co_return r.has_value() && *r == 42;
}

mx::task<bool> test_timeout_expire() {
    auto r = co_await mx::timeout(10ms, slow_ms(1000));
    co_return !r.has_value() && r.error() == std::make_error_code(std::errc::timed_out);
}

mx::task<void> inc_after(std::atomic<int>* c, int ms) {
    MUXIO_CO_TRY(co_await mx::sleep_for(std::chrono::milliseconds{ms}));
    c->fetch_add(1, std::memory_order_relaxed);
    co_return {};
}

mx::task<int> test_spawn() {
    std::atomic<int> counter{0};
    auto h = mx::spawn(inc_after(&counter, 5));
    auto result = co_await std::move(h);
    MUXIO_CO_TRY(result);
    co_return counter.load(std::memory_order_relaxed);
}

static_assert(mx::Awaitable<mx::JoinHandle<int>>);
static_assert(mx::Awaitable<mx::JoinHandle<int>&>);
static_assert(mx::Awaitable<mx::JoinHandle<void>>);

struct JoinValue {
    int value;
    explicit JoinValue(int v) noexcept : value(v) {}
    JoinValue(JoinValue&&) noexcept = default;
    JoinValue(const JoinValue&) = delete;
};

mx::task<JoinValue> join_value() { co_return JoinValue{23}; }

mx::task<bool> test_join_results() {
    // Exercise both completion-before-registration and the registration race.
    for (int i = 0; i < 128; ++i) {
        auto child = mx::spawn(answer());
        if (i % 4 == 0) {
            while (!child.done()) {
                MUXIO_CO_TRY(co_await mx::yield_now());
            }
        }
        auto result = co_await child;
        if (!result || *result != 42 || child.valid()) {
            co_return false;
        }
    }
    auto delayed = co_await mx::spawn(slow_ms(1));
    auto failed = co_await mx::spawn(fail_now());
    auto moved = co_await mx::spawn(join_value());
    mx::JoinHandle<int> empty;
    auto invalid = co_await empty;
    co_return delayed && *delayed == 7 &&
              !failed && failed.error() == std::make_error_code(std::errc::invalid_argument) &&
              moved && moved->value == 23 &&
              !invalid && invalid.error() == std::make_error_code(std::errc::state_not_recoverable);
}

struct JoinCancellationState {
    std::atomic<bool> started{false};
    std::atomic<bool> resumed{false};
    std::atomic<bool> rolled_back{false};
    std::atomic<bool> parent_waiting{false};
    std::atomic<bool> parent_resumed{false};
    std::atomic<bool> suspended{false};
    mx::Waker child_waker{};
    std::atomic<int> destroyed{0};
};

struct JoinCancellationGuard {
    JoinCancellationState* state;
    ~JoinCancellationGuard() { state->destroyed.fetch_add(1, std::memory_order_release); }
};

// No timer/reactor dependency: suspend until explicitly woken or cancelled.
// The destructor also checks that the cancellation root outlives
// frame teardown (ASan catches deleting TaskControl before destroying a frame).
class JoinPendingAwaiter {
public:
    explicit JoinPendingAwaiter(JoinCancellationState* state) noexcept {
        cancellation_.ctx = state;
        cancellation_.fn = [](mx::detail::CancellationNode* node) noexcept {
            auto* state = static_cast<JoinCancellationState*>(node->ctx);
            const auto wake = state->child_waker;
            state->rolled_back.store(true, std::memory_order_release);
            wake.wake();
        };
    }
    JoinPendingAwaiter(const JoinPendingAwaiter&) = delete;
    JoinPendingAwaiter& operator=(const JoinPendingAwaiter&) = delete;
    ~JoinPendingAwaiter() { (void)cancellation_.disarm(); }

    [[nodiscard]] bool await_ready() const noexcept { return false; }
    bool await_suspend(mx::task<void>::Handle h) noexcept {
        auto* state = static_cast<JoinCancellationState*>(cancellation_.ctx);
        state->child_waker = h.promise().waker();
        control_ = &h.promise().control();
        if (!h.promise().cancellation_root().arm(cancellation_)) {
            state->rolled_back.store(true, std::memory_order_release);
            return false;
        }
        state->suspended.store(true, std::memory_order_release);
        return true;
    }
    mx::status await_resume() noexcept {
        (void)cancellation_.disarm();
        return control_->cancellation_status();
    }

private:
    mx::detail::TaskControl* control_ = nullptr;
    mx::detail::CancellationNode cancellation_{};
};

mx::task<void> join_cancellable_child(JoinCancellationState* state) {
    JoinCancellationGuard guard{state};
    state->started.store(true, std::memory_order_release);
    MUXIO_CO_TRY(co_await JoinPendingAwaiter{state});
    state->resumed.store(true, std::memory_order_release);
    co_return {};
}

mx::task<bool> test_join_cancel_completion() {
    JoinCancellationState state;
    auto child = mx::spawn(join_cancellable_child(&state));
    while (!state.started.load(std::memory_order_acquire)) {
        MUXIO_CO_TRY(co_await mx::yield_now());
    }
    child.cancel();
    auto result = co_await std::move(child);
    co_return !result && result.error() == std::make_error_code(std::errc::operation_canceled) &&
              !child.valid() && !state.resumed.load(std::memory_order_acquire) &&
              state.rolled_back.load(std::memory_order_acquire) &&
              state.destroyed.load(std::memory_order_acquire) == 1;
}

mx::task<void> join_cancellable_parent(JoinCancellationState* state) {
    auto child = mx::spawn(join_cancellable_child(state));
    state->parent_waiting.store(true, std::memory_order_release);
    auto result = co_await std::move(child);
    state->parent_resumed.store(true, std::memory_order_release);
    MUXIO_CO_TRY(result);
    co_return {};
}

mx::task<bool> test_join_parent_cancellation() {
    for (int i = 0; i < 32; ++i) {
        JoinCancellationState state;
        auto parent = mx::spawn(join_cancellable_parent(&state));
        while (!state.started.load(std::memory_order_acquire) ||
               !state.parent_waiting.load(std::memory_order_acquire)) {
            MUXIO_CO_TRY(co_await mx::yield_now());
        }
        parent.cancel();
        auto result = co_await std::move(parent);
        // A cancelled join is a barrier: child teardown is already complete.
        if (result || result.error() != std::make_error_code(std::errc::operation_canceled) ||
            !state.parent_resumed.load(std::memory_order_acquire) ||
            state.resumed.load(std::memory_order_acquire) ||
            !state.rolled_back.load(std::memory_order_acquire) ||
            state.destroyed.load(std::memory_order_acquire) != 1) {
            co_return false;
        }
    }
    co_return true;
}

mx::task<bool> test_join_parent_completion_race() {
    for (int i = 0; i < 64; ++i) {
        JoinCancellationState state;
        auto parent = mx::spawn(join_cancellable_parent(&state));
        while (!state.suspended.load(std::memory_order_acquire) ||
               !state.parent_waiting.load(std::memory_order_acquire)) {
            MUXIO_CO_TRY(co_await mx::yield_now());
        }
        // Child completion may already be notifying the parent on another
        // worker when cancellation tears down that parent's JoinHandle awaiter.
        state.child_waker.wake();
        parent.cancel();
        auto result = co_await std::move(parent);
        if ((!result && result.error() != std::make_error_code(std::errc::operation_canceled)) ||
            (result && (!state.parent_resumed.load(std::memory_order_acquire) ||
                        !state.resumed.load(std::memory_order_acquire))) ||
            state.destroyed.load(std::memory_order_acquire) != 1) {
            co_return false;
        }
    }
    co_return true;
}

class JoinFrameToken {
public:
    explicit JoinFrameToken(std::atomic<int>& destroyed) noexcept : destroyed_(&destroyed) {}
    JoinFrameToken(JoinFrameToken&& other) noexcept
        : destroyed_(std::exchange(other.destroyed_, nullptr)) {}
    JoinFrameToken(const JoinFrameToken&) = delete;
    JoinFrameToken& operator=(const JoinFrameToken&) = delete;
    ~JoinFrameToken() {
        if (destroyed_ != nullptr) {
            destroyed_->fetch_add(1, std::memory_order_release);
        }
    }

private:
    std::atomic<int>* destroyed_;
};

// Observe completed registration rather than a flag just before co_await.
struct JoinObservedEventWait {
    mx::sync::Event::WaitAwaitable& wait;
    std::atomic<bool>& registered;

    [[nodiscard]] bool await_ready() noexcept { return wait.await_ready(); }
    bool await_suspend(mx::task<void>::Handle h) noexcept {
        auto* signal = &registered;
        const bool suspended = wait.await_suspend(h);
        signal->store(true, std::memory_order_release);
        return suspended;
    }
    [[nodiscard]] mx::status await_resume() noexcept { return wait.await_resume(); }
};

mx::task<void> join_event_child(JoinFrameToken token, mx::sync::Event& event,
                                std::atomic<bool>& registered, std::atomic<bool>& resumed) {
    (void)token;
    mx::sync::Event::WaitAwaitable wait{event};
    JoinObservedEventWait observed{wait, registered};
    MUXIO_CO_TRY(co_await observed);
    resumed.store(true, std::memory_order_release);
    co_return {};
}

mx::task<void> join_queued_child(JoinFrameToken token, std::atomic<bool>& entered) {
    (void)token;
    entered.store(true, std::memory_order_release);
    co_return {};
}

// Run only on LocalRuntime: the owner drops before either queued poll can run.
mx::task<bool> test_join_queued_cancellation() {
    std::atomic<int> destroyed{0};
    std::atomic<bool> entered{false};
    {
        auto child = mx::spawn(join_queued_child(JoinFrameToken{destroyed}, entered));
    }
    MUXIO_CO_TRY(co_await mx::yield_now());
    if (!entered.load(std::memory_order_acquire) ||
        destroyed.load(std::memory_order_acquire) != 1) {
        co_return false;
    }

    mx::sync::Event event;
    std::atomic<bool> registered{false};
    std::atomic<bool> resumed{false};
    auto child = mx::spawn(join_event_child(JoinFrameToken{destroyed}, event, registered, resumed));
    while (!registered.load(std::memory_order_acquire)) {
        MUXIO_CO_TRY(co_await mx::yield_now());
    }
    // Event notification queued a cooperative poll. Dropping ownership must
    // leave the control retained until cancellation is delivered and propagated.
    event.set();
    child = {};
    MUXIO_CO_TRY(co_await mx::yield_now());
    co_return !resumed.load(std::memory_order_acquire) &&
              destroyed.load(std::memory_order_acquire) == 2;
}

mx::task<bool> test_join_sync_wake_cancellation() {
    for (int i = 0; i < 64; ++i) {
        mx::sync::Event event;
        std::atomic<bool> registered{false};
        std::atomic<bool> resumed{false};
        std::atomic<int> destroyed{0};
        auto child = mx::spawn(join_event_child(
            JoinFrameToken{destroyed}, event, registered, resumed));
        while (!registered.load(std::memory_order_acquire)) {
            MUXIO_CO_TRY(co_await mx::yield_now());
        }
        // Exercise a copied Waker on an external notifier against both the
        // cancellation callback and the awaiter's ordinary destructor cleanup.
        std::thread notifier{[&event]() noexcept { event.set(); }};
        child.cancel();
        auto result = co_await child;
        notifier.join();
        if ((!result && result.error() != std::make_error_code(std::errc::operation_canceled)) ||
            (result && !resumed.load(std::memory_order_acquire)) ||
            destroyed.load(std::memory_order_acquire) != 1) {
            co_return false;
        }
    }
    co_return true;
}

struct CooperativeState {
    std::atomic<bool> started{false};
    std::atomic<bool> cleanup_started{false};
    std::atomic<bool> release_cleanup{true};
    std::atomic<bool> cleaned{false};
    std::atomic<bool> request_returned{false};
    std::atomic<bool> parent_saw_cleanup{false};
};

mx::task<int> cooperative_cleanup_child(CooperativeState& state) {
    state.started.store(true, std::memory_order_release);
    auto interrupted = co_await mx::sleep_for(1h);
    if (interrupted || interrupted.error() != std::make_error_code(std::errc::operation_canceled)) {
        co_return mx::fail(std::errc::state_not_recoverable);
    }
    {
        auto shield = co_await mx::cancellation_shield();
        auto moved = std::move(shield);
        auto nested = co_await mx::cancellation_shield();
        state.cleanup_started.store(true, std::memory_order_release);
        while (!state.release_cleanup.load(std::memory_order_acquire)) {
            MUXIO_CO_TRY(co_await mx::yield_now());
        }
        MUXIO_CO_TRY(co_await mx::sleep_for(1ms));
        MUXIO_CO_TRY(co_await mx::cancellation_point());
        state.cleaned.store(true, std::memory_order_release);
    }
    const auto sticky = co_await mx::cancellation_point();
    if (sticky || sticky.error() != std::make_error_code(std::errc::operation_canceled)) {
        co_return mx::fail(std::errc::state_not_recoverable);
    }
    // Cancellation was handled; child.cancel() followed by join must retain
    // this real successful result, not map the sticky request to an error.
    co_return 77;
}

mx::task<void> cooperative_parent(CooperativeState& state, bool timed) {
    auto result = timed
        ? co_await mx::timeout(0ns, cooperative_cleanup_child(state))
        : co_await mx::spawn(cooperative_cleanup_child(state));
    state.parent_saw_cleanup.store(state.cleaned.load(std::memory_order_acquire),
                                   std::memory_order_release);
    MUXIO_CO_TRY(result);
    co_return {};
}

mx::task<int> requested_while_running_child(CooperativeState& state) {
    state.started.store(true, std::memory_order_release);
    while (!state.request_returned.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
    // The worker has not returned from resume() to deliver cancellation yet.
    // arm() must nevertheless reject this long timer from the sticky request.
    auto interrupted = co_await mx::sleep_for(1h);
    auto checkpoint = co_await mx::cancellation_point();
    co_return !interrupted && !checkpoint &&
                      interrupted.error() == std::make_error_code(std::errc::operation_canceled)
                  ? 19 : -1;
}

struct ForeignSuspension {
    JoinCancellationState& state;
    [[nodiscard]] bool await_ready() const noexcept { return false; }
    void await_suspend(mx::task<void>::Handle h) noexcept {
        state.child_waker = h.promise().waker();
        state.suspended.store(true, std::memory_order_release);
    }
    void await_resume() noexcept { state.resumed.store(true, std::memory_order_release); }
};

mx::task<void> foreign_child(JoinCancellationState& state) {
    JoinCancellationGuard guard{&state};
    co_await ForeignSuspension{state};
    MUXIO_CO_TRY(co_await mx::cancellation_point());
    co_return {};
}

mx::task<bool> test_cancellation_contract() {
    {
        CooperativeState state;
        auto child = mx::spawn(cooperative_cleanup_child(state));
        while (!state.started.load(std::memory_order_acquire)) {
            MUXIO_CO_TRY(co_await mx::yield_now());
        }
        child.cancel();
        auto result = co_await child;
        if (!result || *result != 77 || !state.cleaned.load(std::memory_order_acquire)) {
            co_return false;
        }
    }
    for (bool timed : {false, true}) {
        CooperativeState state;
        state.release_cleanup.store(false, std::memory_order_relaxed);
        auto parent = mx::spawn(cooperative_parent(state, timed));
        while (!(timed ? state.cleanup_started : state.started).load(std::memory_order_acquire)) {
            MUXIO_CO_TRY(co_await mx::yield_now());
        }
        parent.cancel();
        state.release_cleanup.store(true, std::memory_order_release);
        auto result = co_await parent;
        if (result || result.error() != std::make_error_code(std::errc::operation_canceled) ||
            !state.parent_saw_cleanup.load(std::memory_order_acquire)) {
            co_return false;
        }
    }
    {
        CooperativeState state;
        auto child = mx::spawn(requested_while_running_child(state));
        auto* control = &child.handle().promise().control();
        std::thread requester{[&state, control]() noexcept {
            while (!state.started.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            control->cancel();
            state.request_returned.store(true, std::memory_order_release);
        }};
        auto result = co_await child;
        requester.join();
        if (!result || *result != 19) {
            co_return false;
        }
    }
    for (bool abrupt : {false, true}) {
        JoinCancellationState state;
        auto child = mx::spawn(foreign_child(state));
        while (!state.suspended.load(std::memory_order_acquire)) {
            MUXIO_CO_TRY(co_await mx::yield_now());
        }
        if (abrupt) {
            child.abort();
        } else {
            child.cancel();
            for (int poll = 0; poll < 64; ++poll) {
                MUXIO_CO_TRY(co_await mx::yield_now());
                if (child.done() || state.resumed.load(std::memory_order_acquire)) {
                    co_return false;
                }
            }
            state.child_waker.wake();
        }
        auto result = co_await child;
        if (result || result.error() != std::make_error_code(std::errc::operation_canceled) ||
            state.resumed.load(std::memory_order_acquire) == abrupt ||
            state.destroyed.load(std::memory_order_acquire) != 1) {
            co_return false;
        }
    }
    co_return true;
}

mx::task<bool> test_cancel_and_abort_before_start() {
    auto child = mx::spawn(answer());
    child.cancel();
    auto result = co_await child;
    if (!result || *result != 42) {
        co_return false;
    }
    std::atomic<int> destroyed{0};
    std::atomic<bool> entered{false};
    auto aborted = mx::spawn(join_queued_child(JoinFrameToken{destroyed}, entered));
    aborted.abort();
    auto stopped = co_await aborted;
    co_return !stopped && stopped.error() == std::make_error_code(std::errc::operation_canceled) &&
              !entered.load(std::memory_order_acquire) &&
              destroyed.load(std::memory_order_acquire) == 1;
}

mx::task<int> test_detach() {
    std::atomic<int> counter{0};
    mx::detach(inc_after(&counter, 5));
    while (counter.load(std::memory_order_relaxed) != 1) {
        MUXIO_CO_TRY(co_await mx::yield_now());
    }
    co_return counter.load(std::memory_order_relaxed);
}

mx::task<int> test_many_sleeps() {
    std::atomic<int> fired{0};
    auto a = mx::spawn(inc_after(&fired, 3));
    auto b = mx::spawn(inc_after(&fired, 6));
    auto c = mx::spawn(inc_after(&fired, 9));
    while (!a.done() || !b.done() || !c.done()) {
        MUXIO_CO_TRY(co_await mx::yield_now());
    }
    co_return fired.load(std::memory_order_relaxed);
}

int main(int argc, char** argv) {
    const bool cancellation_only = argc == 2 && std::string_view{argv[1]} == "--cancellation-only";
    for (std::size_t workers : {1U, 4U}) {
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = workers}};
        auto result = runtime.block_on(test_cancellation_contract());
        CHECK(result && *result);
        if (cancellation_only) {
            for (auto regression : {&test_join_results, &test_join_cancel_completion,
                                    &test_join_parent_cancellation, &test_join_parent_completion_race}) {
                auto joined = runtime.block_on(regression());
                CHECK(joined && *joined);
            }
        }
    }
    if (cancellation_only) {
        mx::LocalRuntime runtime;
        auto contract = runtime.block_on(test_cancellation_contract());
        CHECK(contract && *contract);
        auto before_start = runtime.block_on(test_cancel_and_abort_before_start());
        CHECK(before_start && *before_start);
        for (auto regression : {&test_join_results, &test_join_cancel_completion,
                                &test_join_parent_cancellation, &test_join_parent_completion_race}) {
            auto joined = runtime.block_on(regression());
            CHECK(joined && *joined);
        }
        std::printf("COOPERATIVE CANCELLATION TESTS: %s\n", g_fail == 0 ? "PASS" : "FAIL");
        return g_fail == 0 ? 0 : 1;
    }
    {
        auto r = run(answer());
        CHECK(r.has_value());
        CHECK(r.value_or(-1) == 42);
    }
    {
        auto r = run(add_tasks());
        CHECK(r.has_value() && *r == 84);
    }
    {
        auto r = run(propagate());
        CHECK(!r.has_value());
        CHECK(r.error() == std::make_error_code(std::errc::invalid_argument));
    }
    {
        auto t0 = std::chrono::steady_clock::now();
        auto r = run(sleep_ms(30));
        auto dt = std::chrono::steady_clock::now() - t0;
        CHECK(r.has_value());
        CHECK(dt >= 25ms);
        CHECK(dt < 200ms);
    }
    {
        auto r = run(test_timeout_success());
        CHECK(r.has_value() && *r);
    }
    {
        auto r = run(test_timeout_expire());
        CHECK(r.has_value() && *r);
    }
    {
        auto r = run(test_spawn());
        CHECK(r.has_value() && *r == 1);
    }
    {
        auto r = run(test_join_results());
        CHECK(r.has_value() && *r);
    }
    {
        auto r = run(test_join_cancel_completion());
        CHECK(r.has_value() && *r);
    }
    {
        auto r = run(test_join_parent_cancellation());
        CHECK(r.has_value() && *r);
    }
    {
        auto r = run(test_join_parent_completion_race());
        CHECK(r.has_value() && *r);
    }
    {
        auto r = run(test_join_sync_wake_cancellation());
        CHECK(r.has_value() && *r);
    }
    {
        mx::LocalRuntime runtime;
        auto contract = runtime.block_on(test_cancellation_contract());
        CHECK(contract && *contract);
        auto before_start = runtime.block_on(test_cancel_and_abort_before_start());
        CHECK(before_start && *before_start);
        auto queued = runtime.block_on(test_join_queued_cancellation());
        CHECK(queued.has_value() && *queued);
        auto synced = runtime.block_on(test_join_sync_wake_cancellation());
        CHECK(synced.has_value() && *synced);
        auto joined = runtime.block_on(test_join_results());
        CHECK(joined.has_value() && *joined);
        auto cancelled = runtime.block_on(test_join_cancel_completion());
        CHECK(cancelled.has_value() && *cancelled);
        auto parent_cancelled = runtime.block_on(test_join_parent_cancellation());
        CHECK(parent_cancelled.has_value() && *parent_cancelled);
        auto raced = runtime.block_on(test_join_parent_completion_race());
        CHECK(raced.has_value() && *raced);
    }
    {
        auto r = run(test_detach());
        CHECK(r.has_value() && *r == 1);
    }
    {
        auto r = run(test_many_sleeps());
        CHECK(r.has_value() && *r == 3);
    }

    if (g_fail == 0) {
        std::printf("ALL PASSED\n");
        return 0;
    }
    std::printf("FAILED (%d)\n", g_fail);
    return 1;
}
