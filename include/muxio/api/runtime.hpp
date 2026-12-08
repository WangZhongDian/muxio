#pragma once

#include <atomic>
#include <chrono>
#include <coroutine>
#include <cstdint>
#include <expected>
#include <memory>
#include <optional>
#include <source_location>
#include <type_traits>
#include <utility>

#include <muxio/core/clock.hpp>
#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>
#include <muxio/core/waker.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/runtime/blocking_pool.hpp>
#include <muxio/runtime/context.hpp>
#include <muxio/runtime/metrics.hpp>
#include <muxio/sched/local.hpp>
#include <muxio/sched/timer.hpp>
#include <muxio/sched/work_stealing.hpp>

namespace muxio {

class RuntimeHandle;

/// Owns one scheduler policy and its event services. A Runtime is reusable for
/// sequential block_on calls, but is not itself a concurrently callable API.
template <Scheduler S>
class Runtime {
private:
    class EntryGuard {
    public:
        explicit EntryGuard(std::atomic_flag& gate) noexcept
            : gate_(gate), acquired_(!gate.test_and_set(std::memory_order_acquire)) {}
        ~EntryGuard() {
            if (acquired_) gate_.clear(std::memory_order_release);
        }
        [[nodiscard]] bool acquired() const noexcept { return acquired_; }
        EntryGuard(const EntryGuard&) = delete;
        EntryGuard& operator=(const EntryGuard&) = delete;

    private:
        std::atomic_flag& gate_;
        bool acquired_;
    };

    class RunGuard {
    public:
        explicit RunGuard(RuntimeContext& context) noexcept : context_(context) {
            activated_ = static_cast<bool>(context_.activate());
        }
        ~RunGuard() {
            if (activated_) {
                context_.deactivate();
            }
        }

        RunGuard(const RunGuard&) = delete;
        RunGuard& operator=(const RunGuard&) = delete;

        [[nodiscard]] bool activated() const noexcept { return activated_; }

    private:
        RuntimeContext& context_;
        bool activated_ = false;
    };

public:
    using scheduler_type = S;

    Runtime()
        requires std::default_initializable<S>
    {
        bind_context();
    }

    template <typename Options>
        requires std::constructible_from<S, Options>
    explicit Runtime(Options&& options) : scheduler_(std::forward<Options>(options)) {
        bind_context();
    }

    Runtime(const Runtime&) = delete;
    Runtime& operator=(const Runtime&) = delete;

    ~Runtime() {
        // block_on drains all admitted work before returning, so ordinary
        // destruction has no pending controls. A shutdown racing an active
        // block_on is rejected by the Runtime's non-concurrent API contract.
        // Retire blocking workers before the event loop so a late completion
        // cannot wake a task through a closed context.
        blocking_.shutdown();
        events_.stop();
        context_.close();
    }

    [[nodiscard]] S& scheduler() noexcept { return scheduler_; }

    /// Blocking-pool sizing is configurable before the first submission.
    [[nodiscard]] BlockingPool& blocking_pool() noexcept { return blocking_; }
    [[nodiscard]] const BlockingPool& blocking_pool() const noexcept { return blocking_; }

    [[nodiscard]] RuntimeHandle handle() const noexcept;

    /// Install a custom time source. Must be called before the first block_on;
    /// a ManualClock enables deterministic virtual-time tests.
    void set_clock(ClockSource& clock) noexcept {
        clock_ = &clock;
        context_.set_clock(clock_);
        events_.set_clock(clock_);
    }
    [[nodiscard]] ClockSource& clock() const noexcept { return *clock_; }

    /// Install a slow-poll threshold and callback. A zero threshold disables
    /// detection. The hook runs on the polling worker and must not block.
    void set_slow_poll_hook(std::chrono::nanoseconds threshold, SlowPollHook hook,
                            void* context = nullptr) noexcept {
        const auto count = threshold.count();
        context_.set_slow_poll(
            count > 0 ? static_cast<std::uint64_t>(count) : std::uint64_t{0}, hook,
            context);
    }

    /// Point-in-time observability snapshot. Safe to call after or between
    /// block_on calls; concurrent calls while tasks run are also supported.
    [[nodiscard]] RuntimeMetrics metrics() const {
        RuntimeMetrics out = context_.metrics_snapshot();
        if constexpr (requires(const S& s) {
                          { s.queue_depths() } -> std::convertible_to<std::vector<std::size_t>>;
                      }) {
            out.worker_queue_depths = scheduler_.queue_depths();
            for (std::size_t i = 0;
                 i < out.worker_queue_depths.size() && i < out.workers.size(); ++i) {
                out.workers[i].queue_depth = out.worker_queue_depths[i];
            }
        }
        return out;
    }

    /// Runtime-scoped task view; never includes another runtime's roots.
    /// Safe concurrently with block_on, but not with Runtime destruction.
    [[nodiscard]] auto diagnostic_tasks() const -> std::vector<diagnostics::TaskSnapshot> {
        return diagnostics::live_tasks(reinterpret_cast<std::uintptr_t>(&context_));
    }

    [[nodiscard]] auto diagnostic_task_count() const -> std::size_t {
        return diagnostics::live_task_count(reinterpret_cast<std::uintptr_t>(&context_));
    }

    /// Stop new foreign submissions while allowing admitted tasks to finish,
    /// including cooperative cleanup spawned from their runtime context. The
    /// next block_on reopens the runtime.
    status<error_code> shutdown() noexcept { return context_.shutdown(); }

    /// Start all execution services without admitting tasks. Optional: block_on
    /// performs the same fallible initialization before binding its root task.
    [[nodiscard]] status<error_code> start() noexcept {
        EntryGuard entry{entry_gate_};
        if (!entry.acquired()) return fail(std::errc::operation_in_progress);
        return start_services();
    }

    /// Run to quiescence with one error channel. An expected task value keeps
    /// its domain; plain values and void gain the system error domain.
    template <RuntimeResult T>
    [[nodiscard]] auto block_on(
        task<T> t,
        std::source_location created = std::source_location::current())
        -> typename detail::ResultTraits<T>::result_type {
        using Result = typename detail::ResultTraits<T>::result_type;
        EntryGuard entry{entry_gate_};
        if (!entry.acquired()) {
            return detail::fail_result<Result>(
                std::make_error_code(std::errc::operation_in_progress));
        }
        if (!t.valid()) {
            return detail::fail_result<Result>(
                std::make_error_code(std::errc::invalid_argument));
        }
        if (auto started = start_services(); !started) {
            return detail::fail_result<Result>(started.error());
        }
        RunGuard run{context_};
        if (!run.activated()) {
            if (auto error = events_.io_error(); error) {
                return detail::fail_result<Result>(error);
            }
            return detail::fail_result<Result>(
                std::make_error_code(std::errc::operation_not_permitted));
        }

        auto h = t.release();
        h.promise().bind(&context_, true, created);
        h.promise().schedule();

        scheduler_.run(context_);

        auto& p = h.promise();
        if (!context_.quiescent() || !p.control().completed()) [[unlikely]] {
            detail::fatal("scheduler returned before accepted work retired");
        }
        if (auto error = events_.io_error(); error) {
            // The executor must still drain every accepted task and kernel
            // request. A backend fault never permits force-destroying frames.
            p.control().reclaim_root();
            return detail::fail_result<Result>(error);
        }
        if (!p.has_result()) {
            detail::fatal("block_on task did not produce a result");
        }
        if constexpr (std::is_void_v<T>) {
            p.control().reclaim_root();
            return Result{};
        } else {
            Result out{std::move(*p.result_)};
            p.control().reclaim_root();
            return out;
        }
    }

private:
    [[nodiscard]] status<error_code> start_services() noexcept {
        if (auto error = events_.io_error(); error) return fail(error);
        if constexpr (requires(S& scheduler) {
                          { scheduler.start() } -> std::same_as<status<error_code>>;
                      }) {
            if (auto started = scheduler_.start(); !started) return started;
        }
        return events_.start(S::background_events);
    }

    void bind_context() noexcept {
        // A policy without its own worker wake path (Local) must fall back to
        // the reactor notification lane.
        RuntimeContext::NotifyFn notify = nullptr;
        if constexpr (requires(S& s) { s.wake(); }) {
            notify = [](void* scheduler) noexcept {
                static_cast<S*>(scheduler)->wake();
            };
        }
        context_.bind(&scheduler_,
                      [](void* scheduler, Runnable* r) noexcept {
                          static_cast<S*>(scheduler)->schedule(r);
                      },
                      &events_,
                      notify,
                      [](void* scheduler, Runnable* r) noexcept {
                          if constexpr (requires(S& s) { s.prepare_schedule(r); }) {
                              static_cast<S*>(scheduler)->prepare_schedule(r);
                          }
                      });
        context_.set_blocking_pool(&blocking_);
        context_.set_clock(clock_);
        events_.set_clock(clock_);
        // Publish immutable metric slots during construction, before any
        // external snapshot or worker can race first-block_on initialization.
        if constexpr (requires(const S& s) { s.worker_count(); }) {
            context_.set_worker_count(scheduler_.worker_count());
        } else {
            context_.set_worker_count(1);
        }
    }

    S scheduler_{};
    EventLoop events_{};
    RuntimeContext context_{};
    BlockingPool blocking_{};
    ClockSource* clock_ = &default_clock();
    std::atomic_flag entry_gate_ = ATOMIC_FLAG_INIT;
};

using DefaultRuntime = Runtime<WorkStealingScheduler>;
using LocalRuntime = Runtime<LocalScheduler>;

/// Default entry point: cooperative work stealing on the detected core count.
template <RuntimeResult T>
[[nodiscard]] auto block_on(
    task<T> t, std::source_location created = std::source_location::current())
    -> typename detail::ResultTraits<T>::result_type {
    DefaultRuntime runtime;
    return runtime.block_on(std::move(t), created);
}

/// Owning handle to a spawned task. cancel() requests sticky cooperative
/// cancellation. A cancelled child can handle its request and return success;
/// awaiting the handle always yields the child's actual value, never a
/// fabricated outer error. Cancelling the awaiting parent requests child
/// cancellation and waits for actual child exit. Dropping the awaiter
/// cancels/orphans the child, just like dropping the handle.
template <TaskValue T>
class JoinHandle {
public:
    using Handle = std::coroutine_handle<TaskPromise<T>>;
    using result_type = T;

    JoinHandle() noexcept = default;
    explicit JoinHandle(Handle h) noexcept : h_(h) {}
    JoinHandle(JoinHandle&& o) noexcept : h_(std::exchange(o.h_, {})) {}

    JoinHandle& operator=(JoinHandle&& o) noexcept {
        if (this != &o) {
            reset();
            h_ = std::exchange(o.h_, {});
        }
        return *this;
    }

    JoinHandle(const JoinHandle&) = delete;
    JoinHandle& operator=(const JoinHandle&) = delete;
    ~JoinHandle() { reset(); }

    void cancel() noexcept {
        if (h_ && !done()) {
            h_.promise().cancel();
        }
    }

    [[nodiscard]] bool done() const noexcept {
        return h_ && h_.promise().completed(h_);
    }
    [[nodiscard]] bool valid() const noexcept { return static_cast<bool>(h_); }
    [[nodiscard]] Handle handle() const noexcept { return h_; }

    class Awaiter {
    public:
        explicit Awaiter(Handle h) noexcept : h_(h) {
            cancellation_.ctx = this;
            cancellation_.fn = [](detail::CancellationNode* node) noexcept {
                auto* self = static_cast<Awaiter*>(node->ctx);
                // Join is a cancellation barrier: request the child's cleanup,
                // but only its actual completion is allowed to wake the parent.
                // Keep the completion registration and all frame-owned state.
                self->h_.promise().cancel();
            };
        }

        Awaiter(const Awaiter&) = delete;
        Awaiter& operator=(const Awaiter&) = delete;
        Awaiter(Awaiter&&) = delete;
        Awaiter& operator=(Awaiter&&) = delete;

        ~Awaiter() {
            (void)cancellation_.disarm();
            unregister();
            release(std::exchange(h_, {}));
        }

        [[nodiscard]] bool await_ready() const noexcept { return !h_; }

        template <typename Promise>
            requires PromiseWithWaker<Promise> && PromiseWithCancellation<Promise>
        bool await_suspend(std::coroutine_handle<Promise> parent) noexcept {
            parent_ = parent.promise().waker();
            if (!parent.promise().cancellation_root().arm(cancellation_)) {
                h_.promise().cancel();
                // Even an already-sticky parent waits for actual child exit.
            }
            const bool suspended = h_.promise().control().arm_completion(this, [](void* ctx) noexcept {
                static_cast<Awaiter*>(ctx)->parent_.wake();
            });
#if MUXIO_DIAGNOSTICS
            if (suspended) {
                parent.promise().control().diagnostics.update_wait(
                    diagnostics::WaitKind::join, h_.promise().control().diagnostics.id);
            }
#endif
            return suspended;
        }

        [[nodiscard]] result_type await_resume() {
            (void)cancellation_.disarm();
            unregister();
            if (!h_) [[unlikely]] {
                detail::fatal("join requires a valid handle");
            }
            auto& promise = h_.promise();
            if (!promise.control().completed() || !promise.has_result()) [[unlikely]] {
                detail::fatal("join observed an incomplete task");
            }
            // The awaiter retains ownership until its destructor; reclamation
            // is serialized with the worker's final control/frame access.
            if constexpr (std::is_void_v<T>) {
                return;
            } else {
                return std::move(*promise.result_);
            }
        }

    private:
        void unregister() noexcept {
            if (h_) {
                h_.promise().control().disarm_completion(this);
            }
        }

        Handle h_{};
        Waker parent_{};
        detail::CancellationNode cancellation_{};
    };

    [[nodiscard]] Awaiter operator co_await() & noexcept {
        return Awaiter{std::exchange(h_, {})};
    }

    [[nodiscard]] Awaiter operator co_await() && noexcept {
        return Awaiter{std::exchange(h_, {})};
    }

private:
    static void release(Handle h) noexcept {
        if (h && h.promise().control().release_owner()) {
            h.promise().control().reclaim_root();
        }
    }

    void reset() noexcept { release(std::exchange(h_, {})); }

    Handle h_{};
};

/// Copyable scheduler-erased admission handle. It retains only the shared
/// controller, never a running Runtime. A stopped handle returns
/// operation_not_permitted; foreign submissions during shutdown/draining return
/// operation_canceled. Admitted runtime tasks retain an internal cleanup lane.
class RuntimeHandle {
public:
    RuntimeHandle() noexcept = default;
    explicit RuntimeHandle(std::shared_ptr<detail::RuntimeService> service) noexcept
        : service_(std::move(service)) {}

    template <TaskValue T>
    [[nodiscard]] auto spawn(
        task<T> t,
        std::source_location created = std::source_location::current())
        -> expected<JoinHandle<T>, error_code> {
        if (!t.valid()) {
            // A default-constructed task has no coroutine frame; admitting it
            // would dereference a null handle.
            return fail(std::errc::invalid_argument);
        }
        if (!service_) {
            return fail(std::errc::operation_not_permitted);
        }
        // A handle used by an already-admitted task belongs to that task's
        // internal cleanup context. Foreign threads have no runtime TLS and
        // remain excluded once draining starts. RuntimeScope is established by
        // both scheduler worker loops before executing admitted tasks.
        auto admitted = service_->try_admit(true);
        if (!admitted) {
            // t still owns and destroys its frame on this error path.
            return fail(admitted.error());
        }
        auto h = t.release();
        // bind() uses the existing nothrow-allocation/terminate contract. The
        // admission is published before schedule(), so quiescence cannot pass.
        h.promise().bind(*admitted, true, created);
        service_->finish_admission();
        h.promise().schedule();
        return JoinHandle<T>{h};
    }

    template <TaskValue T>
    [[nodiscard]] auto spawn_detached(
        task<T> t,
        std::source_location created = std::source_location::current())
        -> status<error_code> {
        if (!t.valid()) {
            return fail(std::errc::invalid_argument);
        }
        if (!service_) {
            return fail(std::errc::operation_not_permitted);
        }
        auto admitted = service_->try_admit(true);
        if (!admitted) {
            // The still-owned task destroys the rejected frame exactly once.
            return fail(admitted.error());
        }
        auto h = t.release();
        h.promise().bind(*admitted, true, created);
        h.promise().control().detached = true;
        service_->finish_admission();
        h.promise().schedule();
        return {};
    }

    [[nodiscard]] status<error_code> shutdown() const noexcept {
        if (!service_) {
            return fail(std::errc::operation_not_permitted);
        }
        auto context = service_->begin_drain();
        if (!context) {
            return fail(context.error());
        }
        (*context)->notify_scheduler();
        return {};
    }

    [[nodiscard]] bool valid() const noexcept { return static_cast<bool>(service_); }

private:
    std::shared_ptr<detail::RuntimeService> service_{};
};

template <Scheduler S>
[[nodiscard]] auto Runtime<S>::handle() const noexcept -> RuntimeHandle {
    return RuntimeHandle{context_.service()};
}

namespace detail {

/// Fallible admission shared by public spawn and structured owners.
template <TaskValue T>
[[nodiscard]] auto spawn_admitted(
    task<T> t, std::source_location created = std::source_location::current())
    -> expected<JoinHandle<T>, error_code> {
    if (!t.valid()) {
        return fail(std::errc::invalid_argument);
    }
    if (!t_runtime) {
        return fail(std::errc::operation_not_permitted);
    }
    auto admitted = t_runtime->try_admit();
    if (!admitted) {
        return fail(admitted.error());
    }
    auto h = t.release();
    h.promise().bind(*admitted, true, created);
    t_runtime->finish_admission();
    h.promise().schedule();
    return JoinHandle<T>{h};
}

template <TaskValue T>
[[nodiscard]] auto detach_admitted(
    task<T> t, std::source_location created = std::source_location::current())
    -> status<error_code> {
    if (!t.valid()) {
        return fail(std::errc::invalid_argument);
    }
    if (!t_runtime) {
        return fail(std::errc::operation_not_permitted);
    }
    auto admitted = t_runtime->try_admit();
    if (!admitted) {
        return fail(admitted.error());
    }
    auto h = t.release();
    h.promise().bind(*admitted, true, created);
    t_runtime->finish_admission();
    h.promise().control().detached = true;
    h.promise().schedule();
    return {};
}

} // namespace detail

/// Admit a child into the current runtime. Submission has its own result;
/// awaiting an admitted handle still returns the child's value unchanged.
template <TaskValue T>
[[nodiscard]] auto spawn(
    task<T> t, std::source_location created = std::source_location::current())
    -> expected<JoinHandle<T>, error_code> {
    return detail::spawn_admitted(std::move(t), created);
}

template <TaskValue T>
[[nodiscard]] status<error_code> detach(
    task<T> t, std::source_location created = std::source_location::current()) {
    return detail::detach_admitted(std::move(t), created);
}

class YieldAwaitable {
public:
    [[nodiscard]] bool await_ready() const noexcept { return false; }

    template <typename Promise>
        requires PromiseWithWaker<Promise> && PromiseWithCancellation<Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        control_ = &h.promise().control();
        if (control_->cancellation_pending()) {
            return false;
        }
        h.promise().waker().wake();
        return true;
    }

    [[nodiscard]] status<error_code> await_resume() const noexcept { return control_->cancellation_status(); }

private:
    detail::TaskControl* control_ = nullptr;
};

[[nodiscard]] inline auto yield_now() noexcept -> YieldAwaitable { return {}; }

class SleepAwaitable {
public:
    explicit SleepAwaitable(std::chrono::nanoseconds delay) noexcept
        : delay_ns_(delay.count() > 0 ? static_cast<std::uint64_t>(delay.count())
                                      : std::uint64_t{0}) {
        init();
    }

    /// Absolute deadline in the installed runtime clock's domain.
    struct DeadlineTag {};
    SleepAwaitable(std::uint64_t deadline_ns, DeadlineTag) noexcept
        : absolute_(true), delay_ns_(deadline_ns) {
        init();
    }

    /// Absolute steady-clock deadline. Keeps the historical `sleep_until`
    /// contract on real-time runtimes; a virtual clock treats it as a relative
    /// delay from the moment the awaiter was created.
    struct SystemDeadlineTag {};
    SleepAwaitable(std::uint64_t deadline_ns, std::uint64_t delay_ns,
                   SystemDeadlineTag) noexcept
        : system_absolute_(true),
          delay_ns_(delay_ns),
          system_deadline_ns_(deadline_ns) {
        init();
    }

    SleepAwaitable(const SleepAwaitable&) = delete;
    SleepAwaitable& operator=(const SleepAwaitable&) = delete;

    [[nodiscard]] bool await_ready() const noexcept { return false; }

    template <typename Promise>
        requires PromiseWithWaker<Promise> && PromiseWithCancellation<Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        runtime_ = h.promise().runtime();
        if (absolute_) {
            entry_.deadline_ns = delay_ns_;
        } else if (system_absolute_) {
            const std::uint64_t now = runtime_->now_ns();
            entry_.deadline_ns = runtime_->virtual_time()
                                     ? (delay_ns_ > UINT64_MAX - now ? UINT64_MAX
                                                                     : now + delay_ns_)
                                     : system_deadline_ns_;
        } else {
            const std::uint64_t now = runtime_->now_ns();
            entry_.deadline_ns =
                delay_ns_ > UINT64_MAX - now ? UINT64_MAX : now + delay_ns_;
        }
        entry_.waker = h.promise().waker();
        control_ = &h.promise().control();
        if (!h.promise().cancellation_root().arm(cancellation_)) {
            cancelled_ = true;
            return false;
        }
        submitted_ = true;
#if MUXIO_DIAGNOSTICS
        control_->diagnostics.update_wait(diagnostics::WaitKind::timer, entry_.deadline_ns);
#endif
        runtime_->add_timer(&entry_);
        return true;
    }

    [[nodiscard]] status<error_code> await_resume() noexcept {
        (void)cancellation_.disarm();
        retire();
        if (entry_.error) return fail(entry_.error);
        if (cancelled_) {
            return fail(std::errc::operation_canceled);
        }
        return control_->cancellation_status();
    }

    ~SleepAwaitable() noexcept {
        (void)cancellation_.disarm();
        retire();
    }

private:
    void init() noexcept {
        cancellation_.ctx = this;
        cancellation_.fn = [](detail::CancellationNode* node) noexcept {
            auto* self = static_cast<SleepAwaitable*>(node->ctx);
            const Waker wake = self->entry_.waker;
            self->cancelled_ = true;
            self->retire();
            wake.wake();
        };
    }

    void retire() noexcept {
        if (submitted_) {
            runtime_->events().remove_timer(&entry_);
            submitted_ = false;
        }
    }

    bool absolute_ = false;
    bool system_absolute_ = false;
    std::uint64_t delay_ns_;
    std::uint64_t system_deadline_ns_ = 0;
    TimerEntry entry_{};
    RuntimeContext* runtime_ = nullptr;
    detail::TaskControl* control_ = nullptr;
    detail::CancellationNode cancellation_{};
    bool submitted_ = false;
    bool cancelled_ = false;
};

[[nodiscard]] inline auto sleep_for(std::chrono::nanoseconds d) noexcept -> SleepAwaitable {
    return SleepAwaitable{d};
}

[[nodiscard]] inline auto sleep_until(Clock::time_point tp) noexcept -> SleepAwaitable {
    const auto target = static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            tp.time_since_epoch())
            .count());
    const auto now = Clock::now_ns();
    const std::uint64_t delay =
        target > now ? target - now : std::uint64_t{0};
    return SleepAwaitable{target, delay, SleepAwaitable::SystemDeadlineTag{}};
}

namespace detail {

/// The first of timeout and parent cancellation to arrive owns the outcome.
/// Completion only wins when it is observed before either event.
template <TaskValue T>
struct TimeoutState {
    static constexpr int outcome_none = 0;
    static constexpr int outcome_timed_out = 1;
    static constexpr int outcome_cancelled = 2;

    std::atomic<int> winner{outcome_none};
    TimerEntry timer{};
    RuntimeContext* runtime = nullptr;
    TaskControl* child = nullptr;
    CancellationNode cancellation{};

    TimeoutState() noexcept {
        cancellation.ctx = this;
        cancellation.fn = [](CancellationNode* node) noexcept {
            auto* self = static_cast<TimeoutState*>(node->ctx);
            int expected = outcome_none;
            (void)self->winner.compare_exchange_strong(
                expected, outcome_cancelled, std::memory_order_acq_rel,
                std::memory_order_acquire);
            self->disarm();
            self->child->cancel();
        };
    }

    void disarm() noexcept {
        if (runtime != nullptr) {
            runtime->events().remove_timer(&timer);
            runtime = nullptr;
        }
    }

    void retire() noexcept {
        (void)cancellation.disarm();
        disarm();
    }

    ~TimeoutState() { retire(); }
};

template <TaskValue T>
void timeout_on_timer(void* p) noexcept {
    auto* st = static_cast<TimeoutState<T>*>(p);
    int expected = TimeoutState<T>::outcome_none;
    (void)st->winner.compare_exchange_strong(
        expected, st->timer.error ? TimeoutState<T>::outcome_cancelled
                                  : TimeoutState<T>::outcome_timed_out, std::memory_order_acq_rel,
        std::memory_order_acquire);
    st->child->cancel();
}

/// A timeout keeps the producer's error domain when it already has one; only a
/// plain value or void gains the runtime error layer.
template <typename T>
struct TimeoutErrorOk : std::true_type {};

template <typename V, typename E>
struct TimeoutErrorOk<std::expected<V, E>> : std::bool_constant<RuntimeError<E>> {};

template <typename T>
concept TimeoutValue = TaskValue<T> && TimeoutErrorOk<std::remove_cvref_t<T>>::value;

// Keep the child owned until the timer callback has also retired. Both normal
// completion and parent cancellation reuse JoinHandle's registration protocol.
template <TaskValue T>
struct TimeoutAwaiter {
    TimeoutState<T>* st;
    typename JoinHandle<T>::Awaiter join;

    [[nodiscard]] bool await_ready() const noexcept { return join.await_ready(); }

    template <typename Promise>
        requires PromiseWithWaker<Promise> && PromiseWithCancellation<Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        if (!h.promise().cancellation_root().arm(st->cancellation)) {
            int expected = TimeoutState<T>::outcome_none;
            (void)st->winner.compare_exchange_strong(
                expected, TimeoutState<T>::outcome_cancelled,
                std::memory_order_acq_rel, std::memory_order_acquire);
            st->disarm();
            st->child->cancel();
        }
        return join.await_suspend(h);
    }

    [[nodiscard]] auto await_resume() {
        st->retire();
        if constexpr (std::is_void_v<T>) {
            join.await_resume();
        } else {
            return join.await_resume();
        }
    }

    ~TimeoutAwaiter() { st->retire(); }
};

} // namespace detail

template <detail::TimeoutValue T>
auto timeout(std::chrono::nanoseconds d, task<T> inner)
    -> task<typename detail::ResultTraits<T>::result_type> {
    using result_type = typename detail::ResultTraits<T>::result_type;
    detail::TimeoutState<T> st;
    auto admitted = spawn(std::move(inner));
    if (!admitted) co_return detail::fail_result<result_type>(admitted.error());
    auto handle = std::move(*admitted);
    st.child = &handle.handle().promise().control();
    st.runtime = t_runtime;
    // A non-positive timeout expires immediately. Casting a negative count
    // straight to uint64_t would instead produce a multi-century delay.
    const std::uint64_t delay_ns =
        d.count() > 0 ? static_cast<std::uint64_t>(d.count()) : std::uint64_t{0};
    const std::uint64_t now_ns = st.runtime->now_ns();
    st.timer.deadline_ns = delay_ns > UINT64_MAX - now_ns ? UINT64_MAX
                                                         : now_ns + delay_ns;
    st.timer.waker = Waker{&st, &detail::timeout_on_timer<T>};
    st.runtime->add_timer(&st.timer);

    if constexpr (std::is_void_v<T>) {
        co_await detail::TimeoutAwaiter<T>{
            &st, std::move(handle).operator co_await()};
        const int outcome = st.winner.load(std::memory_order_acquire);
        if (outcome == detail::TimeoutState<T>::outcome_cancelled) {
            co_return detail::fail_result<result_type>(
                std::make_error_code(std::errc::operation_canceled));
        }
        if (outcome == detail::TimeoutState<T>::outcome_timed_out) {
            co_return detail::fail_result<result_type>(
                std::make_error_code(std::errc::timed_out));
        }
        co_return result_type{};
    } else {
        T value = co_await detail::TimeoutAwaiter<T>{
            &st, std::move(handle).operator co_await()};
        const int outcome = st.winner.load(std::memory_order_acquire);
        if (outcome == detail::TimeoutState<T>::outcome_cancelled) {
            co_return detail::fail_result<result_type>(
                std::make_error_code(std::errc::operation_canceled));
        }
        if (outcome == detail::TimeoutState<T>::outcome_timed_out) {
            co_return detail::fail_result<result_type>(
                std::make_error_code(std::errc::timed_out));
        }
        co_return result_type{std::move(value)};
    }
}

/// Policy applied by Interval when the caller falls behind.
enum class MissedTickBehavior {
    /// Fire once per missed period, catching up without drift.
    burst,
    /// Skip missed periods and resume one full period from now.
    delay,
    /// Skip missed periods and align subsequent ticks to the original phase.
    skip,
};

/// Drift-resistant periodic timer. Each tick is a cancellable coroutine; on
/// cancellation the pending deadline is left unchanged for a later retry.
class Interval {
public:
    explicit Interval(std::chrono::nanoseconds period,
                      MissedTickBehavior behavior = MissedTickBehavior::burst) noexcept
        : period_ns_(period.count() > 0
                         ? static_cast<std::uint64_t>(period.count())
                         : std::uint64_t{1}),
          behavior_(behavior) {}

    Interval(const Interval&) = delete;
    Interval& operator=(const Interval&) = delete;

    [[nodiscard]] auto tick() -> task<status<error_code>> {
        RuntimeContext* runtime = t_runtime;
        if (runtime == nullptr) {
            co_return fail(std::errc::operation_not_permitted);
        }
        if (!initialized_) {
            // Resolve lazily so an Interval constructed outside a runtime still
            // follows the installed runtime clock (including virtual time).
            next_ns_ = runtime->now_ns() + period_ns_;
            initialized_ = true;
        }
        auto slept = co_await SleepAwaitable{next_ns_, SleepAwaitable::DeadlineTag{}};
        if (!slept) {
            co_return fail(std::move(slept).error());
        }
        const std::uint64_t now = runtime->now_ns();
        switch (behavior_) {
        case MissedTickBehavior::burst:
            next_ns_ += period_ns_;
            break;
        case MissedTickBehavior::delay:
            next_ns_ = now + period_ns_;
            break;
        case MissedTickBehavior::skip:
            next_ns_ += period_ns_;
            while (next_ns_ <= now) {
                next_ns_ += period_ns_;
            }
            break;
        }
        co_return {};
    }

    /// Restart the phase from the clock's current time at the next tick.
    void reset() noexcept { initialized_ = false; }

    [[nodiscard]] std::chrono::nanoseconds period() const noexcept {
        return std::chrono::nanoseconds{static_cast<std::chrono::nanoseconds::rep>(period_ns_)};
    }
    [[nodiscard]] MissedTickBehavior missed_tick_behavior() const noexcept {
        return behavior_;
    }

private:
    std::uint64_t period_ns_;
    MissedTickBehavior behavior_;
    std::uint64_t next_ns_ = 0;
    bool initialized_ = false;
};

} // namespace muxio
