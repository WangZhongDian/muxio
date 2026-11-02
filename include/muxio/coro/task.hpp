#pragma once

#include <atomic>
#include <cassert>
#include <concepts>
#include <condition_variable>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <mutex>
#include <new>
#include <optional>
#include <type_traits>
#include <variant>
#include <utility>

#include <muxio/core/concepts.hpp>
#include <muxio/core/config.hpp>
#include <muxio/core/error.hpp>
#include <muxio/core/runnable.hpp>
#include <muxio/core/waker.hpp>
#include <muxio/runtime/context.hpp>

namespace muxio {

template <TaskValue T>
class task;

namespace detail {

struct CancellationNode;

struct CancellationState {
    std::mutex mutex;
    std::condition_variable callback_done;
    CancellationNode* head = nullptr;
    // Sticky request publication is independent of worker-side delivery. arm()
    // must observe a request made while its coroutine is still running.
    std::atomic<bool> terminal{false};
    std::atomic<std::uint32_t> mask_depth{0};

    [[nodiscard]] bool pending() const noexcept {
        return terminal.load(std::memory_order_acquire) &&
               mask_depth.load(std::memory_order_acquire) == 0;
    }
    [[nodiscard]] bool arm(CancellationNode& node) noexcept;
    void cancel_all(bool force = false) noexcept;
};

struct CancellationNode {
    CancellationNode* next = nullptr;
    void (*fn)(CancellationNode*) noexcept = nullptr;
    void* ctx = nullptr;
    CancellationState* owner = nullptr;
    bool active = false;
    bool in_callback = false;
    bool disarm_waiting = false;

    // Returns false when cancellation already detached the node. Otherwise the
    // node is unlinked and no callback can still be using its awaiter.
    [[nodiscard]] bool disarm() noexcept;
};

/// Execution state of one independently scheduled task. Unlike a coroutine
/// frame, this object survives every nested awaiter and the root frame itself.
/// It is allocated when a root task is bound, never on the poll/wake hot path.
struct TaskControl : Runnable, CancellationState {
    // scheduled_bit retains the control from the winning schedule() through
    // queue publication/pop; execute() transfers that retain to running_bit.
    // A wake during execution only requests a subsequent poll, not another
    // queue entry. Terminal completion can discard that unqueued request.
    static constexpr std::uint8_t scheduled_bit = 1;
    static constexpr std::uint8_t running_bit = 2;
    static constexpr std::uint8_t cancelling_bit = 4;
    static constexpr std::uint8_t orphaned_bit = 8;
    static constexpr std::uint8_t reclaiming_bit = 16;
    static constexpr std::uint8_t completed_bit = 32;
    static constexpr std::uint8_t resume_bit = 64;
    static constexpr std::uint8_t abort_bit = 128;

    RuntimeContext* runtime = nullptr;
    std::coroutine_handle<> root{};
    std::coroutine_handle<> current{};
    void (*completion_fn)(void*) noexcept = nullptr;
    void* completion_ctx = nullptr;
    std::atomic<std::uint8_t> state{0};
    // An aborted outcome only. A cooperative request preserves the body's
    // actual result, including success after handling cancellation.
    std::atomic<bool> cancelled{false};
    std::atomic<bool> root_done{false};
    bool detached = false;
    bool tracked = false;

    TaskControl() noexcept { run_fn_ = &run; }

    static void run(Runnable* r) noexcept { static_cast<TaskControl*>(r)->execute(); }

    static void wake(void* p) noexcept { static_cast<TaskControl*>(p)->schedule(); }

    void enqueue_reason(std::uint8_t reason) noexcept {
        auto previous = state.load(std::memory_order_acquire);
        do {
            if ((previous & (completed_bit | reclaiming_bit)) != 0) {
                return;
            }
        } while (!state.compare_exchange_weak(previous, previous | scheduled_bit | reason,
                                               std::memory_order_acq_rel,
                                               std::memory_order_acquire));
        if ((previous & (scheduled_bit | running_bit)) == 0) {
            runtime->enqueue(this);
        }
    }

    // Only readiness (including the initial poll) grants permission to resume.
    // Cancellation control work alone cannot resume an unknown foreign awaiter.
    void schedule() noexcept { enqueue_reason(resume_bit); }

    void cancel() noexcept {
        terminal.store(true, std::memory_order_release);
        enqueue_reason(cancelling_bit);
    }

    void abort() noexcept {
        terminal.store(true, std::memory_order_release);
        enqueue_reason(abort_bit);
    }

    [[nodiscard]] bool cancellation_pending() const noexcept { return pending(); }
    [[nodiscard]] status<error_code> cancellation_status() const noexcept {
        return pending() ? status<error_code>{fail(std::errc::operation_canceled)}
                         : status<error_code>{};
    }

    void finish_task() noexcept {
        if (tracked) {
            tracked = false;
            runtime->finish_task();
        }
    }

    [[nodiscard]] bool completed() const noexcept {
        return (state.load(std::memory_order_acquire) & completed_bit) != 0;
    }

    // The single owner may register one completion callback. Registration and
    // terminal publication share the existing per-task cancellation mutex, so
    // completing between await_ready and await_suspend cannot lose a wakeup.
    [[nodiscard]] bool arm_completion(void* ctx, void (*fn)(void*) noexcept) noexcept {
        std::lock_guard lock{mutex};
        if (completed()) {
            return false;
        }
        completion_ctx = ctx;
        completion_fn = fn;
        return true;
    }

    void disarm_completion(void* ctx) noexcept {
        std::lock_guard lock{mutex};
        if (completion_ctx == ctx) {
            completion_fn = nullptr;
            completion_ctx = nullptr;
        }
        // Acquiring this mutex also waits out a callback already in flight.
    }

    // Called with mutex held. Callbacks only wake a waiter; they must not
    // reenter this control. The waiter must disarm before reclaiming its frame.
    void notify_completion() noexcept {
        auto fn = std::exchange(completion_fn, nullptr);
        void* ctx = std::exchange(completion_ctx, nullptr);
        if (fn != nullptr) {
            fn(ctx);
        }
    }

    // true transfers exclusive reclamation to the owner. Otherwise the owner
    // relinquishes ALL access at mutex unlock; cancellation and reclamation are
    // handed to a worker atomically with respect to terminal completion.
    [[nodiscard]] bool release_owner() noexcept {
        std::lock_guard lock{mutex};
        if (completed()) {
            // Completion's mutex-unlock joins the worker tail, including the
            // completion Waker. A queued/running control cannot be reclaimed.
            assert((state.load(std::memory_order_relaxed) &
                    (scheduled_bit | running_bit | reclaiming_bit)) == 0);
            state.fetch_or(reclaiming_bit, std::memory_order_acq_rel);
            return true;
        }
        state.fetch_or(orphaned_bit, std::memory_order_acq_rel);
        cancel();
        return false;
    }

    void reclaim_root() noexcept {
        assert((state.load(std::memory_order_acquire) & (scheduled_bit | running_bit)) == 0);
        // Suspended awaiters may still disarm nodes owned by this control when
        // their destructors run. Keep the control alive through frame teardown,
        // including sync registration/wake fences and cancellation callbacks.
        root.destroy();
        delete this;
    }

    void finish_completed() noexcept {
        bool reclaim = false;
        {
            std::lock_guard lock{mutex};
            finish_task();
            state.fetch_or(completed_bit, std::memory_order_release);
            notify_completion();
            reclaim = detached || (state.load(std::memory_order_relaxed) & orphaned_bit) != 0;
            state.fetch_and(~(running_bit | scheduled_bit), std::memory_order_acq_rel);
            // For an owned task, unlocking is the worker's LAST access to the
            // control or frame. An awakened owner cannot reclaim before this.
        }
        if (reclaim) {
            reclaim_root();
        }
    }

    void execute() noexcept {
        state.fetch_xor(scheduled_bit | running_bit, std::memory_order_acq_rel);
        if ((state.load(std::memory_order_acquire) & abort_bit) != 0) {
            finish_aborted();
            return;
        }

        state.fetch_and(~cancelling_bit, std::memory_order_acq_rel);
        if (pending()) {
            // Worker delivery precedes readiness consumption. A built-in's
            // rollback callback must explicitly wake after unregistering.
            cancel_all();
        }
        if ((state.load(std::memory_order_acquire) & abort_bit) != 0) {
            finish_aborted();
            return;
        }
        const auto reasons = state.fetch_and(~resume_bit, std::memory_order_acq_rel);
        if ((reasons & resume_bit) != 0) {
            current.resume();
        }
        // No frame access after resume: nested awaits transfer symmetrically.
        if ((state.load(std::memory_order_acquire) & abort_bit) != 0) {
            finish_aborted();
            return;
        }
        if (root_done.load(std::memory_order_acquire)) {
            finish_completed();
            return;
        }
        RuntimeContext* context = runtime;
        const auto previous = state.fetch_and(~running_bit, std::memory_order_acq_rel);
        // The queued/running state retains the control. No member access after
        // publishing the next poll, which may complete and reclaim this object.
        if ((previous & scheduled_bit) != 0) {
            context->enqueue(this);
        }
    }

    void finish_aborted() noexcept {
        cancel_all(true);
        cancelled.store(true, std::memory_order_release);
        finish_completed();
    }
};

template <TaskValue T>
struct TaskResultStorage {
    std::optional<T> result_{};

    [[nodiscard]] bool has_result() const noexcept { return result_.has_value(); }
};

template <>
struct TaskResultStorage<void> {
    bool result_ = false;

    [[nodiscard]] bool has_result() const noexcept { return result_; }
};

template <TaskPromiseType Derived, TaskValue T>
struct TaskPromiseBase : TaskResultStorage<T> {
    using Handle = std::coroutine_handle<Derived>;
    using result_type = T;

    std::coroutine_handle<> continuation_{};
    TaskControl* control_ = nullptr;
    CancellationState* cancellation_root_ = nullptr;

    [[nodiscard]] task<T> get_return_object() noexcept {
        return task<T>{Handle::from_promise(*static_cast<Derived*>(this))};
    }

    void bind(RuntimeContext* runtime, bool tracked) noexcept {
        control_ = new (std::nothrow) TaskControl{};
        if (control_ == nullptr) {
            std::terminate();
        }
        control_->runtime = runtime;
        control_->root = Handle::from_promise(*static_cast<Derived*>(this));
        control_->current = control_->root;
        control_->tracked = tracked;
        if (tracked) {
            runtime->add_task();
        }
    }

    [[nodiscard]] TaskControl& control() noexcept { return *control_; }

    [[nodiscard]] Waker waker() noexcept {
        control().current = Handle::from_promise(*static_cast<Derived*>(this));
        return Waker{control_, &TaskControl::wake};
    }

    void schedule() noexcept { control().schedule(); }
    void cancel() noexcept { control().cancel(); }
    void abort() noexcept { control().abort(); }
    [[nodiscard]] bool completed(Handle) const noexcept { return control_->completed(); }

    [[nodiscard]] RuntimeContext* runtime() const noexcept { return control_->runtime; }

    [[nodiscard]] CancellationState& cancellation_root() noexcept {
        return cancellation_root_ != nullptr ? *cancellation_root_ : *control_;
    }

    std::suspend_always initial_suspend() noexcept { return {}; }

    struct FinalAwaiter {
        [[nodiscard]] bool await_ready() const noexcept { return false; }
        std::coroutine_handle<> await_suspend(Handle h) noexcept {
            auto& p = h.promise();
            TaskControl& control = p.control();
            if (h == control.root) {
                // Notify only after resume() has returned to the worker. The
                // frame remains suspended here; nested tasks still transfer
                // symmetrically to their continuation below.
                control.root_done.store(true, std::memory_order_release);
                return std::noop_coroutine();
            }
            control.current = p.continuation_;
            return p.continuation_;
        }
        void await_resume() const noexcept {}
    };

    FinalAwaiter final_suspend() noexcept { return {}; }
    void unhandled_exception() noexcept { std::terminate(); }
};

inline bool CancellationState::arm(CancellationNode& node) noexcept {
    std::lock_guard lock{mutex};
    assert(!node.active && !node.in_callback);
    node.owner = this;
    if (mask_depth.load(std::memory_order_acquire) != 0) {
        // Shielded async cleanup accepts registration but is not cancellable.
        // The guard is tied to the control, so migration between workers is OK.
        return true;
    }
    if (terminal.load(std::memory_order_acquire)) {
        return false;
    }
    node.next = head;
    node.active = true;
    head = &node;
    return true;
}

inline void CancellationState::cancel_all(bool force) noexcept {
    terminal.store(true, std::memory_order_release);
    for (;;) {
        CancellationNode* node = nullptr;
        {
            std::lock_guard lock{mutex};
            if ((!force && mask_depth.load(std::memory_order_acquire) != 0) || head == nullptr) {
                return;
            }
            node = std::exchange(head, head->next);
            node->active = false;
            node->in_callback = true;
        }
        // Rollback may take another mutex or issue reactor commands. Neither is
        // permitted while holding the cancellation-state mutex.
        node->fn(node);
        const bool notify = [&]() noexcept {
            std::lock_guard lock{mutex};
            node->in_callback = false;
            return node->disarm_waiting;
        }();
        if (notify) {
            callback_done.notify_all();
        }
    }
}

inline bool CancellationNode::disarm() noexcept {
    if (owner == nullptr) {
        return false;
    }
    std::unique_lock lock{owner->mutex};
    for (;;) {
        if (active) {
            CancellationNode** link = &owner->head;
            while (*link != nullptr && *link != this) {
                link = &(*link)->next;
            }
            if (*link == this) {
                *link = next;
            }
            active = false;
            next = nullptr;
            return true;
        }
        if (!in_callback) {
            return false;
        }
        // cancel_all deliberately invokes rollback outside its mutex. Wait for
        // that callback before allowing the awaiting frame to be reclaimed.
        disarm_waiting = true;
        owner->callback_done.wait(lock, [this]() noexcept { return !in_callback; });
    }
}

} // namespace detail

class CancellationPointAwaitable {
public:
    [[nodiscard]] bool await_ready() const noexcept { return false; }
    template <PromiseWithCancellation Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        control_ = &h.promise().control();
        return false;
    }
    [[nodiscard]] status<error_code> await_resume() const noexcept {
        return control_->cancellation_status();
    }

private:
    detail::TaskControl* control_ = nullptr;
};

[[nodiscard]] inline auto cancellation_point() noexcept -> CancellationPointAwaitable { return {}; }

/// Move-only, task-local cancellation mask. It may span asynchronous cleanup;
/// dropping the last mask schedules delivery, never an unsolicited resumption.
class CancellationShield {
public:
    CancellationShield() noexcept = default;
    explicit CancellationShield(detail::TaskControl& control) noexcept : control_(&control) {
        control_->mask_depth.fetch_add(1, std::memory_order_acq_rel);
    }
    CancellationShield(CancellationShield&& other) noexcept
        : control_(std::exchange(other.control_, nullptr)) {}
    CancellationShield& operator=(CancellationShield&& other) noexcept {
        if (this != &other) {
            reset();
            control_ = std::exchange(other.control_, nullptr);
        }
        return *this;
    }
    CancellationShield(const CancellationShield&) = delete;
    CancellationShield& operator=(const CancellationShield&) = delete;
    ~CancellationShield() { reset(); }

private:
    void reset() noexcept {
        auto* control = std::exchange(control_, nullptr);
        if (control != nullptr &&
            control->mask_depth.fetch_sub(1, std::memory_order_acq_rel) == 1 &&
            control->terminal.load(std::memory_order_acquire)) {
            control->enqueue_reason(detail::TaskControl::cancelling_bit);
        }
    }
    detail::TaskControl* control_ = nullptr;
};

class CancellationShieldAwaitable {
public:
    [[nodiscard]] bool await_ready() const noexcept { return false; }
    template <PromiseWithCancellation Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        control_ = &h.promise().control();
        return false;
    }
    [[nodiscard]] CancellationShield await_resume() const noexcept {
        return CancellationShield{*control_};
    }

private:
    detail::TaskControl* control_ = nullptr;
};

[[nodiscard]] inline auto cancellation_shield() noexcept -> CancellationShieldAwaitable { return {}; }

template <TaskValue T>
struct TaskPromise : detail::TaskPromiseBase<TaskPromise<T>, T> {
    using Base = detail::TaskPromiseBase<TaskPromise<T>, T>;
    using Base::Base;
    // Keep the ordinary value path source-compatible, including `co_return {}`
    // for expected<void, E>. The deleted overload below prevents an
    // unexpected<E2> from silently selecting this converting overload.
    void return_value(T value) { this->result_.emplace(std::move(value)); }

    template <typename U>
        requires TaskReturnValue<T, U>
    void return_value(U&& value) {
        this->result_.emplace(std::forward<U>(value));
    }

    template <typename U>
        requires ((UnexpectedValue<U> && !MatchingResultError<T, U>) ||
                  (ExpectedResult<T> && ExpectedResult<U> &&
                   !std::same_as<std::remove_cvref_t<T>, std::remove_cvref_t<U>>))
    void return_value(U&&) = delete;
};

template <>
struct TaskPromise<void> : detail::TaskPromiseBase<TaskPromise<void>, void> {
    using Base = detail::TaskPromiseBase<TaskPromise<void>, void>;
    using Base::Base;

    // `task<void>` has no business-result channel. `co_return {};` is the
    // only successful completion form; errors must be represented explicitly
    // by task<expected<T, E>> or another value-bearing task type.
    void return_value(std::monostate) noexcept { this->result_ = true; }
};

template <TaskValue T>
class task {
public:
    using promise_type = TaskPromise<T>;
    using Handle = std::coroutine_handle<promise_type>;
    using value_type = T;
    using result_type = T;

    task() noexcept = default;
    explicit task(Handle h) noexcept : h_(h) {}
    task(task&& o) noexcept : h_(std::exchange(o.h_, {})) {}
    task& operator=(task&& o) noexcept {
        if (this != &o) {
            if (h_) h_.destroy();
            h_ = std::exchange(o.h_, {});
        }
        return *this;
    }
    task(const task&) = delete;
    task& operator=(const task&) = delete;
    ~task() {
        if (h_) h_.destroy();
    }

    [[nodiscard]] Handle release() noexcept { return std::exchange(h_, {}); }
    [[nodiscard]] Handle handle() const noexcept { return h_; }
    [[nodiscard]] bool valid() const noexcept { return static_cast<bool>(h_); }

    class Awaiter {
    public:
        explicit Awaiter(Handle h) noexcept : h_(h) {}
        Awaiter(Awaiter&& other) noexcept : h_(std::exchange(other.h_, {})) {}
        Awaiter(const Awaiter&) = delete;
        Awaiter& operator=(const Awaiter&) = delete;
        ~Awaiter() {
            if (h_) h_.destroy();
        }

        [[nodiscard]] bool await_ready() const noexcept { return false; }

        template <typename Promise>
            requires PromiseWithRuntime<Promise>
        std::coroutine_handle<> await_suspend(std::coroutine_handle<Promise> cont) noexcept {
            auto& p = h_.promise();
            p.control_ = &cont.promise().control();
            p.cancellation_root_ = &cont.promise().cancellation_root();
            p.continuation_ = cont;
            p.control().current = h_;
            return h_;
        }

        [[nodiscard]] decltype(auto) await_resume() {
            if (h_ == nullptr || !h_.promise().has_result()) [[unlikely]] {
                std::terminate();
            }
            if constexpr (std::is_void_v<T>) {
                std::exchange(h_, {}).destroy();
                return;
            } else {
                result_type result = std::move(*h_.promise().result_);
                std::exchange(h_, {}).destroy();
                return result;
            }
        }

    private:
        Handle h_;
    };

    [[nodiscard]] Awaiter operator co_await() && noexcept {
        return Awaiter{std::exchange(h_, {})};
    }

    // Low-level error adapters retained for compatibility. Prefer flow(...)
    // with and_then/map/map_error/recover/tap/tap_error in new code. They exist
    // only when the task value is an expected/status result and each node still
    // returns an ordinary task. Error domains are never converted implicitly.
    template <typename F>
        requires AsyncThenStep<T, F>
    [[nodiscard]] auto and_then(F f) &&;

    template <typename F>
        requires SyncThenStep<T, F>
    [[nodiscard]] auto and_then(F f) &&;

    template <typename F>
        requires TransformStep<T, F>
    [[nodiscard]] auto transform(F f) &&;

    template <typename F>
        requires TransformErrorStep<T, F>
    [[nodiscard]] auto transform_error(F f) &&;

    template <typename F>
        requires AsyncRecoverStep<T, F>
    [[nodiscard]] auto or_else(F f) &&;

    template <typename F>
        requires SyncRecoverStep<T, F>
    [[nodiscard]] auto or_else(F f) &&;

    template <typename F>
        requires InspectValueStep<T, F>
    [[nodiscard]] auto inspect(F f) &&;

    template <typename F>
        requires InspectErrorStep<T, F>
    [[nodiscard]] auto inspect_error(F f) &&;

private:
    Handle h_{};
};

namespace detail {

/// Awaits `source`, then runs a fallible async continuation.  The public member
/// is a plain forwarder instead of a coroutine: `*this` refers to a temporary
/// task whose lifetime ends before a coroutine body would first run, so the
/// task moves into this helper frame at call time.
template <typename V, typename E, typename F>
    requires AsyncThenStep<std::expected<V, E>, F>
auto chain_and_then_async(task<std::expected<V, E>> source, F f) -> invoke_step_result_t<V, F> {
    auto result = co_await std::move(source);
    if (!result) {
        co_return ::muxio::fail(std::move(result).error());
    }
    if constexpr (std::is_void_v<V>) {
        co_return co_await std::invoke(std::move(f));
    } else {
        co_return co_await std::invoke(std::move(f), std::move(*result));
    }
}

/// Awaits `source`, then runs a fallible synchronous continuation.
template <typename V, typename E, typename F>
    requires SyncThenStep<std::expected<V, E>, F>
auto chain_and_then_sync(task<std::expected<V, E>> source, F f)
    -> task<std::remove_cvref_t<invoke_step_result_t<V, F>>> {
    auto result = co_await std::move(source);
    if (!result) {
        co_return ::muxio::fail(std::move(result).error());
    }
    if constexpr (std::is_void_v<V>) {
        co_return std::invoke(std::move(f));
    } else {
        co_return std::invoke(std::move(f), std::move(*result));
    }
}

/// Awaits `source`, then maps the value synchronously.
template <typename V, typename E, typename F>
    requires TransformStep<std::expected<V, E>, F>
auto chain_transform(task<std::expected<V, E>> source, F f)
    -> task<std::expected<std::remove_cvref_t<invoke_step_result_t<V, F>>, E>> {
    using mapped_value = std::remove_cvref_t<invoke_step_result_t<V, F>>;
    auto result = co_await std::move(source);
    if (!result) {
        co_return ::muxio::fail(std::move(result).error());
    }
    if constexpr (std::is_void_v<V>) {
        if constexpr (std::is_void_v<mapped_value>) {
            std::invoke(std::move(f));
            co_return std::expected<void, E>{};
        } else {
            co_return std::expected<mapped_value, E>{std::invoke(std::move(f))};
        }
    } else {
        if constexpr (std::is_void_v<mapped_value>) {
            std::invoke(std::move(f), std::move(*result));
            co_return std::expected<void, E>{};
        } else {
            co_return std::expected<mapped_value, E>{
                std::invoke(std::move(f), std::move(*result))};
        }
    }
}

/// Awaits `source`, then maps the error synchronously, keeping the value.
template <typename V, typename E, typename F>
    requires TransformErrorStep<std::expected<V, E>, F>
auto chain_transform_error(task<std::expected<V, E>> source, F f)
    -> task<std::expected<V, std::remove_cvref_t<invoke_step_result_t<E, F>>>> {
    using mapped_error = std::remove_cvref_t<invoke_step_result_t<E, F>>;
    auto result = co_await std::move(source);
    if (!result) {
        co_return ::muxio::fail(std::invoke(std::move(f), std::move(result).error()));
    }
    if constexpr (std::is_void_v<V>) {
        co_return std::expected<void, mapped_error>{};
    } else {
        co_return std::expected<V, mapped_error>{std::move(*result)};
    }
}

/// Awaits `source`; on failure awaits an async recovery, otherwise forwards the
/// original value.  The recovery keeps the value type and may select a new E.
template <typename V, typename E, typename F>
    requires AsyncRecoverStep<std::expected<V, E>, F>
auto chain_or_else_async(task<std::expected<V, E>> source, F f) -> invoke_step_result_t<E, F> {
    using recovery_result = invoke_step_result_t<E, F>;
    using mapped_error = task_expected_error_t<recovery_result>;
    auto result = co_await std::move(source);
    if (result) {
        if constexpr (std::is_void_v<V>) {
            co_return std::expected<void, mapped_error>{};
        } else {
            co_return std::expected<V, mapped_error>{std::move(*result)};
        }
    }
    co_return co_await std::invoke(std::move(f), std::move(result).error());
}

/// Awaits `source`; on failure runs a synchronous recovery.
template <typename V, typename E, typename F>
    requires SyncRecoverStep<std::expected<V, E>, F>
auto chain_or_else_sync(task<std::expected<V, E>> source, F f)
    -> task<std::remove_cvref_t<invoke_step_result_t<E, F>>> {
    using recovery_result = std::remove_cvref_t<invoke_step_result_t<E, F>>;
    using mapped_error = typename ExpectedTraits<recovery_result>::error_type;
    auto result = co_await std::move(source);
    if (result) {
        if constexpr (std::is_void_v<V>) {
            co_return std::expected<void, mapped_error>{};
        } else {
            co_return std::expected<V, mapped_error>{std::move(*result)};
        }
    }
    co_return std::invoke(std::move(f), std::move(result).error());
}

/// Observes a successful value without changing the result.
template <typename V, typename E, typename F>
    requires InspectValueStep<std::expected<V, E>, F>
auto chain_inspect(task<std::expected<V, E>> source, F f) -> task<std::expected<V, E>> {
    auto result = co_await std::move(source);
    if (!result) {
        co_return std::move(result);
    }
    if constexpr (std::is_void_v<V>) {
        std::invoke(std::move(f));
        co_return std::expected<void, E>{};
    } else {
        std::invoke(std::move(f), std::as_const(*result));
        co_return std::move(result);
    }
}

/// Observes a failure without changing the result.
template <typename V, typename E, typename F>
    requires InspectErrorStep<std::expected<V, E>, F>
auto chain_inspect_error(task<std::expected<V, E>> source, F f) -> task<std::expected<V, E>> {
    auto result = co_await std::move(source);
    if (!result) {
        std::invoke(std::move(f), std::as_const(result.error()));
        co_return std::move(result);
    }
    if constexpr (std::is_void_v<V>) {
        co_return std::expected<void, E>{};
    } else {
        co_return std::move(result);
    }
}

} // namespace detail

template <TaskValue T>
template <typename F>
    requires AsyncThenStep<T, F>
auto task<T>::and_then(F f) && {
    return detail::chain_and_then_async(std::move(*this), std::move(f));
}

template <TaskValue T>
template <typename F>
    requires SyncThenStep<T, F>
auto task<T>::and_then(F f) && {
    return detail::chain_and_then_sync(std::move(*this), std::move(f));
}

template <TaskValue T>
template <typename F>
    requires TransformStep<T, F>
auto task<T>::transform(F f) && {
    return detail::chain_transform(std::move(*this), std::move(f));
}

template <TaskValue T>
template <typename F>
    requires TransformErrorStep<T, F>
auto task<T>::transform_error(F f) && {
    return detail::chain_transform_error(std::move(*this), std::move(f));
}

template <TaskValue T>
template <typename F>
    requires AsyncRecoverStep<T, F>
auto task<T>::or_else(F f) && {
    return detail::chain_or_else_async(std::move(*this), std::move(f));
}

template <TaskValue T>
template <typename F>
    requires SyncRecoverStep<T, F>
auto task<T>::or_else(F f) && {
    return detail::chain_or_else_sync(std::move(*this), std::move(f));
}

template <TaskValue T>
template <typename F>
    requires InspectValueStep<T, F>
auto task<T>::inspect(F f) && {
    return detail::chain_inspect(std::move(*this), std::move(f));
}

template <TaskValue T>
template <typename F>
    requires InspectErrorStep<T, F>
auto task<T>::inspect_error(F f) && {
    return detail::chain_inspect_error(std::move(*this), std::move(f));
}

} // namespace muxio
