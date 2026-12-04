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
    const auto a = co_await answer();
    const auto b = co_await answer();
    co_return a + b;
}

mx::task<mx::expected<int, mx::error_code>> fail_now() {
    co_return mx::fail(std::errc::invalid_argument);
}

mx::task<mx::expected<int, mx::error_code>> propagate() {
    auto r = co_await fail_now();
    auto&& _muxio_try_43 = r;
    if (!_muxio_try_43) co_return mx::fail(std::move(_muxio_try_43).error());
    co_return *r;
}

mx::task<mx::status<mx::error_code>> sleep_ms(int ms) {
    auto&& _muxio_try_48 = co_await mx::sleep_for(std::chrono::milliseconds{ms});
    if (!_muxio_try_48) co_return mx::fail(std::move(_muxio_try_48).error());
    co_return {};
}

mx::task<mx::expected<int, mx::error_code>> slow_ms(int ms) {
    auto&& _muxio_try_53 = co_await mx::sleep_for(std::chrono::milliseconds{ms});
    if (!_muxio_try_53) co_return mx::fail(std::move(_muxio_try_53).error());
    co_return 7;
}

mx::task<mx::expected<bool, mx::error_code>> test_timeout_success() {
    auto r = co_await mx::timeout(1s, answer());
    co_return r.has_value() && *r == 42;
}

mx::task<mx::expected<bool, mx::error_code>> test_timeout_expire() {
    auto r = co_await mx::timeout(10ms, slow_ms(1000));
    co_return !r.has_value() && r.error() == std::make_error_code(std::errc::timed_out);
}

mx::task<mx::status<mx::error_code>> inc_after(std::atomic<int>* c, int ms) {
    auto&& _muxio_try_68 = co_await mx::sleep_for(std::chrono::milliseconds{ms});
    if (!_muxio_try_68) co_return mx::fail(std::move(_muxio_try_68).error());
    c->fetch_add(1, std::memory_order_relaxed);
    co_return {};
}

mx::task<mx::expected<int, mx::error_code>> test_spawn() {
    std::atomic<int> counter{0};
    auto h_admission = mx::spawn(inc_after(&counter, 5));
    if (!h_admission) co_return mx::fail(h_admission.error());
    auto h = std::move(*h_admission);
    auto result = co_await std::move(h);
    if (!result) co_return mx::fail(result.error());
    co_return counter.load(std::memory_order_relaxed);
}

static_assert(mx::Awaitable<mx::JoinHandle<int>>);
static_assert(mx::Awaitable<mx::JoinHandle<int>&>);
static_assert(mx::Awaitable<mx::JoinHandle<mx::status<mx::error_code>>>);

struct JoinValue {
    int value;
    explicit JoinValue(int v) noexcept : value(v) {}
    JoinValue(JoinValue&&) noexcept = default;
    JoinValue(const JoinValue&) = delete;
};

mx::task<JoinValue> join_value() { co_return JoinValue{23}; }

mx::task<mx::expected<bool, mx::error_code>> test_join_results() {
    // Exercise both completion-before-registration and the registration race.
    for (int i = 0; i < 128; ++i) {
        auto child_admission = mx::spawn(answer());
        if (!child_admission) co_return mx::fail(child_admission.error());
        auto child = std::move(*child_admission);
        if (i % 4 == 0) {
            while (!child.done()) {
                auto&& _muxio_try_106 = co_await mx::yield_now();
                if (!_muxio_try_106) co_return mx::fail(std::move(_muxio_try_106).error());
            }
        }
        auto result = co_await child;
        if (result != 42 || child.valid()) {
            co_return false;
        }
    }
    auto delayed_admission = mx::spawn(slow_ms(1));
    if (!delayed_admission) co_return mx::fail(delayed_admission.error());
    auto delayed = co_await std::move(*delayed_admission);
    auto failed_admission = mx::spawn(fail_now());
    if (!failed_admission) co_return mx::fail(failed_admission.error());
    auto failed = co_await std::move(*failed_admission);
    auto moved_admission = mx::spawn(join_value());
    if (!moved_admission) co_return mx::fail(moved_admission.error());
    auto moved = co_await std::move(*moved_admission);
    co_return delayed && *delayed == 7 &&
              !failed && failed.error() == std::make_error_code(std::errc::invalid_argument) &&
              moved.value == 23;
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
    bool await_suspend(mx::task<mx::status<mx::error_code>>::Handle h) noexcept {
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
    mx::status<mx::error_code> await_resume() noexcept {
        (void)cancellation_.disarm();
        return control_->cancellation_status();
    }

private:
    mx::detail::TaskControl* control_ = nullptr;
    mx::detail::CancellationNode cancellation_{};
};

mx::task<mx::status<mx::error_code>> join_cancellable_child(JoinCancellationState* state) {
    JoinCancellationGuard guard{state};
    state->started.store(true, std::memory_order_release);
    auto&& _muxio_try_190 = co_await JoinPendingAwaiter{state};
    if (!_muxio_try_190) co_return mx::fail(std::move(_muxio_try_190).error());
    state->resumed.store(true, std::memory_order_release);
    co_return {};
}

mx::task<mx::expected<bool, mx::error_code>> test_join_cancel_completion() {
    JoinCancellationState state;
    auto child_admission = mx::spawn(join_cancellable_child(&state));
    if (!child_admission) co_return mx::fail(child_admission.error());
    auto child = std::move(*child_admission);
    while (!state.started.load(std::memory_order_acquire)) {
        auto&& _muxio_try_203 = co_await mx::yield_now();
        if (!_muxio_try_203) co_return mx::fail(std::move(_muxio_try_203).error());
    }
    child.cancel();
    auto result = co_await std::move(child);
    co_return !result && result.error() == std::make_error_code(std::errc::operation_canceled) &&
              !child.valid() && !state.resumed.load(std::memory_order_acquire) &&
              state.rolled_back.load(std::memory_order_acquire) &&
              state.destroyed.load(std::memory_order_acquire) == 1;
}

mx::task<mx::status<mx::error_code>> join_cancellable_parent(JoinCancellationState* state) {
    auto child_admission = mx::spawn(join_cancellable_child(state));
    if (!child_admission) co_return mx::fail(child_admission.error());
    auto child = std::move(*child_admission);
    state->parent_waiting.store(true, std::memory_order_release);
    auto result = co_await std::move(child);
    state->parent_resumed.store(true, std::memory_order_release);
    if (!result) co_return mx::fail(result.error());
    co_return {};
}

mx::task<mx::expected<bool, mx::error_code>> test_join_parent_cancellation() {
    for (int i = 0; i < 32; ++i) {
        JoinCancellationState state;
        auto parent_admission = mx::spawn(join_cancellable_parent(&state));
        if (!parent_admission) co_return mx::fail(parent_admission.error());
        auto parent = std::move(*parent_admission);
        while (!state.started.load(std::memory_order_acquire) ||
               !state.parent_waiting.load(std::memory_order_acquire)) {
            auto&& _muxio_try_234 = co_await mx::yield_now();
            if (!_muxio_try_234) co_return mx::fail(std::move(_muxio_try_234).error());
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

mx::task<mx::expected<bool, mx::error_code>> test_join_parent_completion_race() {
    for (int i = 0; i < 64; ++i) {
        JoinCancellationState state;
        auto parent_admission = mx::spawn(join_cancellable_parent(&state));
        if (!parent_admission) co_return mx::fail(parent_admission.error());
        auto parent = std::move(*parent_admission);
        while (!state.suspended.load(std::memory_order_acquire) ||
               !state.parent_waiting.load(std::memory_order_acquire)) {
            auto&& _muxio_try_260 = co_await mx::yield_now();
            if (!_muxio_try_260) co_return mx::fail(std::move(_muxio_try_260).error());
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
    bool await_suspend(mx::task<mx::status<mx::error_code>>::Handle h) noexcept {
        auto* signal = &registered;
        const bool suspended = wait.await_suspend(h);
        signal->store(true, std::memory_order_release);
        return suspended;
    }
    [[nodiscard]] mx::status<mx::error_code> await_resume() noexcept { return wait.await_resume(); }
};

mx::task<mx::status<mx::error_code>> join_event_child(JoinFrameToken token, mx::sync::Event& event,
                                      std::atomic<bool>& registered, std::atomic<bool>& resumed) {
    (void)token;
    mx::sync::Event::WaitAwaitable wait{event};
    JoinObservedEventWait observed{wait, registered};
    auto&& _muxio_try_314 = co_await observed;
    if (!_muxio_try_314) co_return mx::fail(std::move(_muxio_try_314).error());
    resumed.store(true, std::memory_order_release);
    co_return {};
}

mx::task<mx::status<mx::error_code>> join_queued_child(JoinFrameToken token, std::atomic<bool>& entered) {
    (void)token;
    entered.store(true, std::memory_order_release);
    co_return {};
}

// Run only on LocalRuntime: the owner drops before either queued poll can run.
mx::task<mx::expected<bool, mx::error_code>> test_join_queued_cancellation() {
    std::atomic<int> destroyed{0};
    std::atomic<bool> entered{false};
    {
        auto dropped_admission = mx::spawn(
            join_queued_child(JoinFrameToken{destroyed}, entered));
        if (!dropped_admission) co_return mx::fail(dropped_admission.error());
        auto dropped = std::move(*dropped_admission);
        (void)dropped;
    }
    auto&& _muxio_try_335 = co_await mx::yield_now();
    if (!_muxio_try_335) co_return mx::fail(std::move(_muxio_try_335).error());
    if (!entered.load(std::memory_order_acquire) ||
        destroyed.load(std::memory_order_acquire) != 1) {
        co_return false;
    }

    mx::sync::Event event;
    std::atomic<bool> registered{false};
    std::atomic<bool> resumed{false};
    auto child_admission = mx::spawn(
        join_event_child(JoinFrameToken{destroyed}, event, registered, resumed));
    if (!child_admission) co_return mx::fail(child_admission.error());
    auto child = std::move(*child_admission);
    while (!registered.load(std::memory_order_acquire)) {
        auto&& _muxio_try_350 = co_await mx::yield_now();
        if (!_muxio_try_350) co_return mx::fail(std::move(_muxio_try_350).error());
    }
    // Event notification queued a cooperative poll. Dropping ownership must
    // leave the control retained until cancellation is delivered and propagated.
    event.set();
    child = {};
    auto&& _muxio_try_356 = co_await mx::yield_now();
    if (!_muxio_try_356) co_return mx::fail(std::move(_muxio_try_356).error());
    co_return !resumed.load(std::memory_order_acquire) &&
              destroyed.load(std::memory_order_acquire) == 2;
}

mx::task<mx::expected<bool, mx::error_code>> test_join_sync_wake_cancellation() {
    for (int i = 0; i < 64; ++i) {
        mx::sync::Event event;
        std::atomic<bool> registered{false};
        std::atomic<bool> resumed{false};
        std::atomic<int> destroyed{0};
        auto child_admission = mx::spawn(join_event_child(
            JoinFrameToken{destroyed}, event, registered, resumed));
        if (!child_admission) co_return mx::fail(child_admission.error());
        auto child = std::move(*child_admission);
        while (!registered.load(std::memory_order_acquire)) {
            auto&& _muxio_try_374 = co_await mx::yield_now();
            if (!_muxio_try_374) co_return mx::fail(std::move(_muxio_try_374).error());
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

mx::task<mx::expected<int, mx::error_code>> cooperative_cleanup_child(CooperativeState& state) {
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
            auto&& _muxio_try_412 = co_await mx::yield_now();
            if (!_muxio_try_412) co_return mx::fail(std::move(_muxio_try_412).error());
        }
        auto&& _muxio_try_414 = co_await mx::sleep_for(1ms);
        if (!_muxio_try_414) co_return mx::fail(std::move(_muxio_try_414).error());
        auto&& _muxio_try_415 = co_await mx::cancellation_point();
        if (!_muxio_try_415) co_return mx::fail(std::move(_muxio_try_415).error());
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

mx::task<mx::status<mx::error_code>> cooperative_parent(CooperativeState& state, bool timed) {
    mx::expected<int, mx::error_code> result;
    if (timed) {
        auto timed_result = co_await mx::timeout(0ns, cooperative_cleanup_child(state));
        state.parent_saw_cleanup.store(state.cleaned.load(std::memory_order_acquire),
                                       std::memory_order_release);
        if (!timed_result) {
            co_return mx::fail(timed_result.error());
        }
        result = std::move(timed_result);
    } else {
        auto child_admission = mx::spawn(cooperative_cleanup_child(state));
        if (!child_admission) co_return mx::fail(child_admission.error());
        auto child = std::move(*child_admission);
        auto joined = co_await std::move(child);
        state.parent_saw_cleanup.store(state.cleaned.load(std::memory_order_acquire),
                                       std::memory_order_release);
        if (!joined) {
            co_return mx::fail(joined.error());
        }
        result = std::move(joined);
    }
    if (!result) co_return mx::fail(result.error());
    co_return {};
}

mx::task<mx::expected<int, mx::error_code>> requested_while_running_child(CooperativeState& state) {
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
    void await_suspend(mx::task<mx::status<mx::error_code>>::Handle h) noexcept {
        state.child_waker = h.promise().waker();
        state.suspended.store(true, std::memory_order_release);
    }
    void await_resume() noexcept { state.resumed.store(true, std::memory_order_release); }
};

mx::task<mx::status<mx::error_code>> foreign_child(JoinCancellationState& state) {
    JoinCancellationGuard guard{&state};
    co_await ForeignSuspension{state};
    auto&& _muxio_try_478 = co_await mx::cancellation_point();
    if (!_muxio_try_478) co_return mx::fail(std::move(_muxio_try_478).error());
    co_return {};
}

mx::task<mx::expected<bool, mx::error_code>> test_cancellation_contract() {
    {
        CooperativeState state;
        auto child_admission = mx::spawn(cooperative_cleanup_child(state));
        if (!child_admission) co_return mx::fail(child_admission.error());
        auto child = std::move(*child_admission);
        while (!state.started.load(std::memory_order_acquire)) {
            auto&& _muxio_try_491 = co_await mx::yield_now();
            if (!_muxio_try_491) co_return mx::fail(std::move(_muxio_try_491).error());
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
        auto parent_admission = mx::spawn(cooperative_parent(state, timed));
        if (!parent_admission) co_return mx::fail(parent_admission.error());
        auto parent = std::move(*parent_admission);
        while (!(timed ? state.cleanup_started : state.started).load(std::memory_order_acquire)) {
            auto&& _muxio_try_508 = co_await mx::yield_now();
            if (!_muxio_try_508) co_return mx::fail(std::move(_muxio_try_508).error());
        }
        parent.cancel();
        state.release_cleanup.store(true, std::memory_order_release);
        auto result = co_await parent;
        // The parent may return success after completing its masked cleanup, or
        // propagate the child's cancellation error. Both must have drained the
        // child before returning.
        if ((!result &&
             result.error() != std::make_error_code(std::errc::operation_canceled) &&
             result.error() != std::make_error_code(std::errc::timed_out)) ||
            !state.parent_saw_cleanup.load(std::memory_order_acquire)) {
            co_return false;
        }
    }
    {
        CooperativeState state;
        auto child_admission = mx::spawn(requested_while_running_child(state));
        if (!child_admission) co_return mx::fail(child_admission.error());
        auto child = std::move(*child_admission);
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
    {
        JoinCancellationState state;
        auto child_admission = mx::spawn(foreign_child(state));
        if (!child_admission) co_return mx::fail(child_admission.error());
        auto child = std::move(*child_admission);
        while (!state.suspended.load(std::memory_order_acquire)) {
            auto&& _muxio_try_547 = co_await mx::yield_now();
            if (!_muxio_try_547) co_return mx::fail(std::move(_muxio_try_547).error());
        }
        child.cancel();
        for (int poll = 0; poll < 64; ++poll) {
            auto&& _muxio_try_554 = co_await mx::yield_now();
            if (!_muxio_try_554) co_return mx::fail(std::move(_muxio_try_554).error());
            if (child.done() || state.resumed.load(std::memory_order_acquire)) {
                co_return false;
            }
        }
        state.child_waker.wake();
        auto result = co_await child;
        if (result || result.error() != std::make_error_code(std::errc::operation_canceled) ||
            !state.resumed.load(std::memory_order_acquire) ||
            state.destroyed.load(std::memory_order_acquire) != 1) {
            co_return false;
        }
    }
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> test_cancel_before_start() {
    auto child_admission = mx::spawn(answer());
    if (!child_admission) co_return mx::fail(child_admission.error());
    auto child = std::move(*child_admission);
    child.cancel();
    auto result = co_await child;
    co_return result == 42;
}

mx::task<mx::expected<int, mx::error_code>> test_detach() {
    std::atomic<int> counter{0};
    auto detached = mx::detach(inc_after(&counter, 5));
    if (!detached) co_return mx::fail(detached.error());
    while (counter.load(std::memory_order_relaxed) != 1) {
        auto&& _muxio_try_602 = co_await mx::yield_now();
        if (!_muxio_try_602) co_return mx::fail(std::move(_muxio_try_602).error());
    }
    co_return counter.load(std::memory_order_relaxed);
}

mx::task<mx::expected<int, mx::error_code>> test_many_sleeps() {
    std::atomic<int> fired{0};
    auto a_admission = mx::spawn(inc_after(&fired, 3));
    if (!a_admission) co_return mx::fail(a_admission.error());
    auto a = std::move(*a_admission);
    auto b_admission = mx::spawn(inc_after(&fired, 6));
    if (!b_admission) {
        if (a.valid()) a.cancel();
        if (a.valid()) (void)co_await a;
        co_return mx::fail(b_admission.error());
    }
    auto b = std::move(*b_admission);
    auto c_admission = mx::spawn(inc_after(&fired, 9));
    if (!c_admission) {
        if (a.valid()) a.cancel();
        if (b.valid()) b.cancel();
        if (a.valid()) (void)co_await a;
        if (b.valid()) (void)co_await b;
        co_return mx::fail(c_admission.error());
    }
    auto c = std::move(*c_admission);
    while (!a.done() || !b.done() || !c.done()) {
        auto&& _muxio_try_619 = co_await mx::yield_now();
        if (!_muxio_try_619) co_return mx::fail(std::move(_muxio_try_619).error());
    }
    co_return fired.load(std::memory_order_relaxed);
}

mx::task<mx::expected<int, mx::error_code>> test_interval() {
    mx::Interval interval{5ms};
    int ticks = 0;
    for (int i = 0; i < 3; ++i) {
        auto ticked = co_await interval.tick();
        if (!ticked) {
            co_return mx::fail(ticked.error());
        }
        ++ticks;
    }
    co_return ticks;
}

// An awaiter that parks without arming a timer. It is the sharpest test for a
// cancellation delivered while the task is still running its poll: the cancel
// reason must schedule a follow-up poll that delivers cancel_all().
struct GateAwaiter {
    std::atomic<bool> entered{false};
    std::atomic<bool> release{false};
    mx::Waker waker{};
    mx::detail::CancellationNode node{};
    bool cancelled = false;

    GateAwaiter() noexcept {
        node.ctx = this;
        node.fn = [](mx::detail::CancellationNode* n) noexcept {
            auto* self = static_cast<GateAwaiter*>(n->ctx);
            self->cancelled = true;
            self->waker.wake();
        };
    }

    [[nodiscard]] bool await_ready() const noexcept { return false; }

    template <typename Promise>
        requires mx::PromiseWithWaker<Promise> && mx::PromiseWithCancellation<Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        waker = h.promise().waker();
        if (!h.promise().cancellation_root().arm(node)) {
            cancelled = true;
            return false;
        }
        // Tell the canceller we are inside the poll, then keep the running bit
        // set until the request has been published.
        entered.store(true, std::memory_order_release);
        while (!release.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        return true;
    }

    [[nodiscard]] mx::status<mx::error_code> await_resume() noexcept {
        (void)node.disarm();
        return cancelled ? mx::status<mx::error_code>{
                               mx::fail(std::errc::operation_canceled)}
                         : mx::status<mx::error_code>{};
    }
};

mx::task<int> gated_child(GateAwaiter& gate) {
    auto point = co_await gate;
    co_return point ? 1 : -1;
}

mx::task<mx::expected<bool, mx::error_code>> test_cancel_while_running() {
    GateAwaiter gate;
    auto child_admission = mx::spawn(gated_child(gate));
    if (!child_admission) co_return mx::fail(child_admission.error());
    auto child = std::move(*child_admission);
    while (!gate.entered.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
    child.cancel();
    gate.release.store(true, std::memory_order_release);
    for (int attempt = 0; attempt < 200 && !child.done(); ++attempt) {
        auto slept = co_await mx::sleep_for(5ms);
        if (!slept) {
            co_return mx::fail(slept.error());
        }
    }
    if (!child.done()) {
        // The cancellation was lost: the child is parked with no pending poll.
        co_return false;
    }
    auto joined = co_await std::move(child);
    co_return joined == -1;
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
        auto before_start = runtime.block_on(test_cancel_before_start());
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
        auto result = run(answer());
        CHECK(result && *result == 42);
    }
    {
        auto result = run(add_tasks());
        CHECK(result && *result == 84);
    }
    {
        auto r = run(propagate());
        CHECK(!r);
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
        auto before_start = runtime.block_on(test_cancel_before_start());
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
    {
        const auto started = std::chrono::steady_clock::now();
        auto r = run(test_interval());
        const auto elapsed = std::chrono::steady_clock::now() - started;
        CHECK(r.has_value() && *r == 3);
        CHECK(elapsed >= 10ms);
        CHECK(elapsed < 500ms);
    }

    if (g_fail == 0) {
        std::printf("ALL PASSED\n");
        return 0;
    }
    std::printf("FAILED (%d)\n", g_fail);
    return 1;
}
