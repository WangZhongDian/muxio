#pragma once

#include <atomic>
#include <cassert>
#include <concepts>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <new>
#include <optional>
#include <source_location>
#include <thread>
#include <type_traits>
#include <variant>
#include <utility>

#include <muxio/core/budget.hpp>
#include <muxio/core/concepts.hpp>
#include <muxio/core/config.hpp>
#include <muxio/core/error.hpp>
#include <muxio/core/runnable.hpp>
#include <muxio/core/waker.hpp>
#include <muxio/detail/frame_pool.hpp>
#include <muxio/runtime/context.hpp>
#include <muxio/runtime/diagnostics.hpp>

namespace muxio {

template <TaskValue T>
class task;

namespace detail {

struct CancellationNode;

struct CancellationState {
    // A task-local spinlock keeps the control block trivially destructible so
    // it can live inside the coroutine frame allocation. Contention only
    // occurs on cancellation and completion registration, never on wake/poll.
    std::atomic_flag lock_ = ATOMIC_FLAG_INIT;
    CancellationNode* head = nullptr;
    // Sticky request publication is independent of worker-side delivery. arm()
    // must observe a request made while its coroutine is still running.
    std::atomic<bool> terminal{false};
    std::atomic<std::uint32_t> mask_depth{0};

    void acquire() noexcept {
        while (lock_.test_and_set(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }
    void release() noexcept { lock_.clear(std::memory_order_release); }

    [[nodiscard]] bool pending() const noexcept {
        return terminal.load(std::memory_order_acquire) &&
               mask_depth.load(std::memory_order_acquire) == 0;
    }
    [[nodiscard]] bool arm(CancellationNode& node) noexcept;
    void cancel_all() noexcept;
};

struct CancellationNode {
    CancellationNode* next = nullptr;
    void (*fn)(CancellationNode*) noexcept = nullptr;
    void* ctx = nullptr;
    CancellationState* owner = nullptr;
    bool active = false;
    std::atomic<bool> in_callback{false};

    // Returns false when cancellation already detached the node. Otherwise the
    // node is unlinked and no callback can still be using its awaiter.
    [[nodiscard]] bool disarm() noexcept;
};

/// Execution state of one independently scheduled task. Unlike a coroutine
/// frame, this object survives every nested awaiter and the root frame itself.
/// It lives in the same pooled block as the root frame and is constructed when
/// the root task is bound, never on the poll/wake hot path.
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

    RuntimeContext* runtime = nullptr;
    std::coroutine_handle<> root{};
    std::coroutine_handle<> current{};
    // A built-in awaiter may need another readiness wait before its coroutine
    // can consume a result. Re-poll it on this task's existing intrusive node,
    // never on the reactor and never through an extra coroutine allocation.
    void* resume_context = nullptr;
    bool (*resume_ready)(void*) noexcept = nullptr;
    void (*completion_fn)(void*) noexcept = nullptr;
    void* completion_ctx = nullptr;
    std::atomic<std::uint8_t> state{0};
    std::atomic<bool> root_done{false};
    bool detached = false;
    bool tracked = false;
    detail::PollBudget budget{};
#if MUXIO_DIAGNOSTICS
    detail::TaskDiagnostics diagnostics{};
#endif
    RuntimeTaskNode runtime_node{};

    TaskControl() noexcept { run_fn_ = &run; }

    static void run(Runnable* r) noexcept { static_cast<TaskControl*>(r)->execute(); }

    static void wake(void* p) noexcept { static_cast<TaskControl*>(p)->schedule(); }

    void set_resume_poll(void* context, bool (*ready)(void*) noexcept) noexcept {
        assert(resume_ready == nullptr);
        resume_context = context;
        resume_ready = ready;
    }

    void clear_resume_poll(void* context) noexcept {
        if (resume_context == context) {
            resume_context = nullptr;
            resume_ready = nullptr;
        }
    }

    void enqueue_reason(std::uint8_t reason) noexcept {
        auto previous = state.load(std::memory_order_acquire);
        for (;;) {
            if ((previous & (completed_bit | reclaiming_bit)) != 0) {
                return;
            }
            // A running body observes scheduled_bit at the end of execute() and
            // re-enqueues itself; a queued control already retains its entry.
            // The reason and scheduled_bit share one CAS so a cancellation
            // delivered while the body is running cannot be lost between its
            // final running-bit clear and the next poll.
            const auto next =
                static_cast<std::uint8_t>(previous | scheduled_bit | reason);
            if (state.compare_exchange_weak(previous, next,
                                            std::memory_order_acq_rel,
                                            std::memory_order_acquire)) {
                if ((previous & (scheduled_bit | running_bit)) == 0) {
                    runtime->enqueue(this);
                }
                return;
            }
        }
    }

    // Only readiness (including the initial poll) grants permission to resume.
    // Cancellation control work alone cannot resume an unknown foreign awaiter.
    void schedule() noexcept { enqueue_reason(resume_bit); }

    void cancel() noexcept {
        terminal.store(true, std::memory_order_release);
        enqueue_reason(cancelling_bit);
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
    // terminal publication share the existing per-task lock, so completing
    // between await_ready and await_suspend cannot lose a wakeup.
    [[nodiscard]] bool arm_completion(void* ctx, void (*fn)(void*) noexcept) noexcept {
        acquire();
        if (completed()) {
            release();
            return false;
        }
        completion_ctx = ctx;
        completion_fn = fn;
        release();
        return true;
    }

    void disarm_completion(void* ctx) noexcept {
        acquire();
        if (completion_ctx == ctx) {
            completion_fn = nullptr;
            completion_ctx = nullptr;
        }
        // Acquiring this lock also waits out a callback already in flight.
        release();
    }

    // Called with the state lock held. Callbacks only wake a waiter; they must
    // not reenter this control. The waiter must disarm before reclaiming its
    // frame.
    void notify_completion() noexcept {
        auto fn = std::exchange(completion_fn, nullptr);
        void* ctx = std::exchange(completion_ctx, nullptr);
        if (fn != nullptr) {
            fn(ctx);
        }
    }

    // true transfers exclusive reclamation to the owner. Otherwise the owner
    // relinquishes ALL access at lock release; cancellation and reclamation are
    // handed to a worker atomically with respect to terminal completion.
    [[nodiscard]] bool release_owner() noexcept {
        acquire();
        if (completed()) {
            // Completion's lock release joins the worker tail, including the
            // completion Waker. A queued/running control cannot be reclaimed.
            assert((state.load(std::memory_order_relaxed) &
                    (scheduled_bit | running_bit | reclaiming_bit)) == 0);
            state.fetch_or(reclaiming_bit, std::memory_order_acq_rel);
            release();
            return true;
        }
        state.fetch_or(orphaned_bit, std::memory_order_acq_rel);
        // Cancel under the lock: completion cannot reclaim the frame between
        // publishing the orphan bit and delivering the request.
        cancel();
        release();
        return false;
    }

    void reclaim_root() noexcept {
        assert((state.load(std::memory_order_acquire) & (scheduled_bit | running_bit)) == 0);
        // Suspended awaiters may still disarm nodes owned by this control when
        // their destructors run. Keep the control alive through frame teardown,
        // including sync registration/wake fences and cancellation callbacks.
        // The control is trivially destructible and lives in the same pooled
        // block, so frame destruction releases both at once.
        root.destroy();
    }

    void finish_completed() noexcept {
        bool reclaim = false;
        acquire();
        runtime->unregister_task(runtime_node);
        finish_task();
#if MUXIO_DIAGNOSTICS
        diagnostics.unregister_task();
#endif
        // Publish completion and retire running/scheduled in one transition.
        // A wake that won scheduled_bit before this CAS had already decided not
        // to publish (it observed running), and its request is discarded with
        // the terminal outcome. A wake after this CAS observes completed_bit.
        auto previous = state.load(std::memory_order_acquire);
        for (;;) {
            const auto next = static_cast<std::uint8_t>(
                (previous | completed_bit) & ~(running_bit | scheduled_bit));
            if (state.compare_exchange_weak(previous, next,
                                            std::memory_order_acq_rel,
                                            std::memory_order_acquire)) {
                break;
            }
        }
        notify_completion();
        reclaim = detached || (previous & orphaned_bit) != 0;
        // For an owned task, unlocking is the worker's LAST access to the
        // control or frame. An awakened owner cannot reclaim before this.
        release();
        if (reclaim) {
            reclaim_root();
        }
    }

    void execute() noexcept {
        state.fetch_xor(scheduled_bit | running_bit, std::memory_order_acq_rel);
#if MUXIO_DIAGNOSTICS
        diagnostics.begin_poll(t_worker_index);
#endif
        fair_.store(false, std::memory_order_relaxed);
        budget.reset();
        detail::PollBudgetScope budget_scope{budget};

        state.fetch_and(~cancelling_bit, std::memory_order_acq_rel);
        if (pending()) {
            // Worker delivery precedes readiness consumption. A built-in's
            // rollback callback must explicitly wake after unregistering.
            cancel_all();
        }
        const auto reasons = state.fetch_and(~resume_bit, std::memory_order_acq_rel);
        RuntimeContext* context = runtime;
        if ((reasons & resume_bit) != 0) {
            if (resume_ready == nullptr || resume_ready(resume_context)) {
                resume_context = nullptr;
                resume_ready = nullptr;
#if MUXIO_DIAGNOSTICS
                diagnostics.update_wait(diagnostics::WaitKind::none, 0);
#endif
                current.resume();
            }
        }
        if (budget.exhausted) {
#if MUXIO_DIAGNOSTICS
            context->record_budget_yield();
#endif
            // Re-queue behind other work instead of reusing the LIFO slot.
            fair_.store(true, std::memory_order_relaxed);
        }
#if MUXIO_DIAGNOSTICS
        diagnostics.end_poll();
#endif
        // No frame access after resume: nested awaits transfer symmetrically.
        if (root_done.load(std::memory_order_acquire)) {
            finish_completed();
            return;
        }
        const auto previous = state.fetch_and(~running_bit, std::memory_order_acq_rel);
        // The queued/running state retains the control. No member access after
        // publishing the next poll, which may complete and reclaim this object.
        if ((previous & scheduled_bit) != 0) {
            context->enqueue(this);
        }
    }
};

static_assert(std::is_trivially_destructible_v<TaskControl>,
              "TaskControl is embedded in the coroutine frame allocation");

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

    // The control block precedes the coroutine frame in one pooled allocation.
    // Only root tasks construct it; nested task frames reserve but ignore it.
    // The frame must keep the compiler's default-new alignment: MSVC defines
    // alignof(std::max_align_t) as 8 but emits 16-byte-aligned frame accesses,
    // so rounding to max_align_t alone produces a misaligned coroutine frame.
#if defined(__STDCPP_DEFAULT_NEW_ALIGNMENT__)
    static constexpr std::size_t frame_alignment = __STDCPP_DEFAULT_NEW_ALIGNMENT__;
#else
    static constexpr std::size_t frame_alignment = alignof(std::max_align_t);
#endif
    static constexpr std::size_t control_prefix =
        (sizeof(TaskControl) + frame_alignment - 1) & ~(frame_alignment - 1);

    [[nodiscard]] static void* operator new(std::size_t frame_size) {
        void* block = FramePool::allocate(control_prefix + frame_size);
        if (block == nullptr) {
            std::terminate();
        }
        return static_cast<char*>(block) + control_prefix;
    }

    static void operator delete(void* frame, std::size_t frame_size) noexcept {
        if (frame == nullptr) {
            return;
        }
        FramePool::deallocate(static_cast<char*>(frame) - control_prefix,
                              control_prefix + frame_size);
    }

    std::coroutine_handle<> continuation_{};
    TaskControl* control_ = nullptr;
    CancellationState* cancellation_root_ = nullptr;
#if MUXIO_DIAGNOSTICS
    diagnostics::TaskLabel diagnostic_label_{};
#endif

    [[nodiscard]] task<T> get_return_object() noexcept {
        return task<T>{Handle::from_promise(*static_cast<Derived*>(this))};
    }

    void bind(RuntimeContext* runtime, bool tracked,
              std::source_location created = std::source_location::current()) noexcept {
        auto* frame = Handle::from_promise(*static_cast<Derived*>(this)).address();
        control_ = new (static_cast<void*>(static_cast<char*>(frame) - control_prefix))
            TaskControl{};
        control_->runtime = runtime;
        control_->root = Handle::from_promise(*static_cast<Derived*>(this));
        control_->current = control_->root;
        control_->tracked = tracked;
#if MUXIO_DIAGNOSTICS
        control_->diagnostics.register_task(created, reinterpret_cast<std::uintptr_t>(runtime),
                                            diagnostic_label_);
        control_->diagnostics_ = &control_->diagnostics;
#else
        (void)created;
#endif
        if (tracked) {
            runtime->add_task();
        }
    }

    [[nodiscard]] TaskControl& control() noexcept { return *control_; }

    [[nodiscard]] Waker waker() noexcept {
        control().current = Handle::from_promise(*static_cast<Derived*>(this));
        return Waker{control_, &TaskControl::wake};
    }

    void schedule() noexcept {
        auto& root = control();
        root.runtime_node.task = &root;
        root.runtime_node.cancel = [](void* task) noexcept {
            static_cast<TaskControl*>(task)->cancel();
        };
        root.runtime->register_task(root.runtime_node);
        root.schedule();
    }
    void cancel() noexcept { control().cancel(); }
    [[nodiscard]] bool completed(Handle) const noexcept { return control_->completed(); }

    [[nodiscard]] RuntimeContext* runtime() const noexcept { return control_->runtime; }

    [[nodiscard]] CancellationState& cancellation_root() noexcept {
        return cancellation_root_ != nullptr ? *cancellation_root_ : *control_;
    }

    std::suspend_always initial_suspend() noexcept { return {}; }

#if MUXIO_DIAGNOSTICS
    /// Diagnostic builds record the await site before the awaiter runs. The
    /// awaiter is forwarded unchanged: no wrapper, no extra suspension.
    template <Awaitable Awaiter>
    decltype(auto) await_transform(
        Awaiter&& awaiter,
        std::source_location location = std::source_location::current()) noexcept {
        if (control_ != nullptr) {
            control_->diagnostics.update_awaited(location);
        }
        return std::forward<Awaiter>(awaiter);
    }
#endif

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
    acquire();
    assert(!node.active && !node.in_callback.load(std::memory_order_relaxed));
    node.owner = this;
    if (mask_depth.load(std::memory_order_acquire) != 0) {
        // Shielded async cleanup accepts registration but is not cancellable.
        // The guard is tied to the control, so migration between workers is OK.
        release();
        return true;
    }
    if (terminal.load(std::memory_order_acquire)) {
        release();
        return false;
    }
    node.next = head;
    node.active = true;
    head = &node;
    release();
    return true;
}

inline void CancellationState::cancel_all() noexcept {
    terminal.store(true, std::memory_order_release);
    for (;;) {
        CancellationNode* node = nullptr;
        acquire();
        if (mask_depth.load(std::memory_order_acquire) != 0 || head == nullptr) {
            release();
            return;
        }
        node = std::exchange(head, head->next);
        node->active = false;
        node->in_callback.store(true, std::memory_order_release);
        release();
        // Rollback may take another lock or issue reactor commands. Neither is
        // permitted while holding the cancellation-state lock.
        node->fn(node);
        node->in_callback.store(false, std::memory_order_release);
    }
}

inline bool CancellationNode::disarm() noexcept {
    if (owner == nullptr) {
        return false;
    }
    for (;;) {
        owner->acquire();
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
            owner->release();
            return true;
        }
        if (!in_callback.load(std::memory_order_acquire)) {
            owner->release();
            return false;
        }
        // cancel_all deliberately invokes rollback outside its lock. Wait for
        // that callback before allowing the awaiting frame to be reclaimed.
        owner->release();
        while (in_callback.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }
}

} // namespace detail

class CancellationPointAwaitable {
public:
    [[nodiscard]] bool await_ready() const noexcept { return false; }
    template <PromiseWithCancellation Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        control_ = &h.promise().control();
        if (!detail::poll_budget_consume()) {
            // A cancellation point normally resumes inline; count it so a tight
            // loop cannot bypass the cooperative budget.
            h.promise().waker().wake();
            return true;
        }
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
        if (!detail::poll_budget_consume()) {
            h.promise().waker().wake();
            return true;
        }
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
            // Use contextual bool (!h_) rather than h_ == nullptr: ADL on the
            // handle's promise type can find std::expected's operator== and
            // recurse when T is an expected specialization.
            if (!h_ || !h_.promise().has_result()) [[unlikely]] {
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

private:
    Handle h_{};
};

namespace diagnostics {

/// Label a lazy root before spawn/detach/block_on. No wrapper coroutine, no
/// extra await/checkpoint; disabled builds simply move the original task.
template <TaskValue T>
[[nodiscard]] inline auto annotate(task<T> value, std::string_view name,
                                  std::uint64_t correlation_id = 0) noexcept -> task<T> {
#if MUXIO_DIAGNOSTICS
    if (value.valid()) {
        auto& label = value.handle().promise().diagnostic_label_;
        label = {};
        label.correlation_id = correlation_id;
        for (std::size_t i = 0; i < name.size() && i + 1 < sizeof(label.name); ++i) {
            label.name[i] = name[i];
        }
    }
#else
    (void)name;
    (void)correlation_id;
#endif
    return value;
}

} // namespace diagnostics


using ChainConceptProbe = std::expected<int, error_code>;
using AsyncChainStepProbe = task<ChainConceptProbe> (*)(int);
using SyncChainStepProbe = ChainConceptProbe (*)(int);
using PlainTaskStepProbe = task<int> (*)(int);

static_assert(AsyncThenStep<ChainConceptProbe, AsyncChainStepProbe>);
static_assert(!AsyncThenStep<ChainConceptProbe, SyncChainStepProbe>);
static_assert(!AsyncThenStep<ChainConceptProbe, PlainTaskStepProbe>);
static_assert(SyncThenStep<ChainConceptProbe, SyncChainStepProbe>);
static_assert(!SyncThenStep<ChainConceptProbe, AsyncChainStepProbe>);
static_assert(TransformStep<ChainConceptProbe, long (*)(int)>);
static_assert(!TransformStep<int, long (*)(int)>);
static_assert(TransformErrorStep<ChainConceptProbe, error_code (*)(error_code)>);
static_assert(!TransformErrorStep<ChainConceptProbe, std::errc (*)(error_code)>);
static_assert(AsyncRecoverStep<ChainConceptProbe,
                               task<ChainConceptProbe> (*)(error_code)>);
static_assert(!AsyncRecoverStep<ChainConceptProbe,
                                task<std::expected<long, error_code>> (*)(error_code)>);
static_assert(SyncRecoverStep<ChainConceptProbe, ChainConceptProbe (*)(error_code)>);
static_assert(InspectValueStep<ChainConceptProbe, void (*)(const int&)>);
static_assert(InspectErrorStep<ChainConceptProbe, void (*)(const error_code&)>);

} // namespace muxio
