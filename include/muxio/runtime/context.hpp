#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>

#include <muxio/core/clock.hpp>
#include <muxio/core/error.hpp>
#include <muxio/core/runnable.hpp>
#include <muxio/runtime/event_loop.hpp>
#include <muxio/runtime/execution_context.hpp>
#include <muxio/runtime/metrics.hpp>
#include <muxio/sched/queue.hpp>

namespace muxio {

class BlockingPool;
class RuntimeContext;

namespace detail {

/// Intrusive lifetime pin for fault cancellation of independently scheduled
/// roots. Only root admission/completion and the exceptional fault path lock;
/// ordinary polls and wakes never traverse this list.
struct RuntimeTaskNode {
    RuntimeTaskNode* previous = nullptr;
    RuntimeTaskNode* next = nullptr;
    void* task = nullptr;
    void (*cancel)(void*) noexcept = nullptr;
};

/// Shared, scheduler-erased lifetime and admission controller. RuntimeContext
/// owns the execution objects; handles own only this controller. Closing the
/// controller therefore invalidates submissions without leaving a dangling
/// scheduler or event-loop pointer in a copied RuntimeHandle.
class RuntimeService {
public:
    enum class State : std::uint8_t { stopped, running, draining };

    explicit RuntimeService(RuntimeContext* context) noexcept : context_(context) {}

    RuntimeService(const RuntimeService&) = delete;
    RuntimeService& operator=(const RuntimeService&) = delete;

    [[nodiscard]] status<error_code> activate(RuntimeContext* context) noexcept {
        std::lock_guard lock{mutex_};
        if (closed_ || failed_ || context_ != context || state_ != State::stopped) {
            return fail(std::errc::operation_not_permitted);
        }
        state_ = State::running;
        return {};
    }

    void deactivate(RuntimeContext* context) noexcept {
        std::lock_guard lock{mutex_};
        if (context_ == context && !closed_) {
            state_ = State::stopped;
        }
    }

    [[nodiscard]] expected<RuntimeContext*, error_code> try_admit(bool nested = false) noexcept {
        std::lock_guard lock{mutex_};
        if (closed_ || context_ == nullptr || state_ == State::stopped) {
            return fail(std::errc::operation_not_permitted);
        }
        if (failed_) return fail(std::errc::operation_canceled);
        // Once draining begins, only an already-admitted runtime task may spawn
        // cooperative cleanup. RuntimeHandle remains an external admission API.
        if (state_ == State::draining && (!nested || t_runtime != context_)) {
            return fail(std::errc::operation_canceled);
        }
        // This count closes the last-task/submission gap: quiescence rechecks
        // it under the same mutex before changing running to draining.
        admissions_.fetch_add(1, std::memory_order_relaxed);
        return context_;
    }

    void finish_admission() noexcept {
        // bind() publishes the admitted task's active count before retirement.
        // Retire under the quiescence mutex so the gate either observes this
        // admission or the active task it handed off, never the gap between.
        std::lock_guard lock{mutex_};
        admissions_.fetch_sub(1, std::memory_order_release);
    }


    [[nodiscard]] expected<RuntimeContext*, error_code> begin_drain() noexcept {
        std::lock_guard lock{mutex_};
        if (closed_ || context_ == nullptr || state_ == State::stopped) {
            return fail(std::errc::operation_not_permitted);
        }
        state_ = State::draining;
        return context_;
    }

    [[nodiscard]] bool finish_if_quiescent(
        const std::atomic<std::size_t>& active,
        const std::atomic<std::size_t>& pending) noexcept {
        std::lock_guard lock{mutex_};
        if (admissions_.load(std::memory_order_acquire) != 0 ||
            active.load(std::memory_order_acquire) != 0 ||
            pending.load(std::memory_order_acquire) != 0) {
            return false;
        }
        if (state_ == State::running) {
            // No submission can enter after this transition. A submission that
            // entered before it incremented admissions under this same lock.
            state_ = State::draining;
        }
        return true;
    }

    void close() noexcept {
        std::lock_guard lock{mutex_};
        closed_ = true;
        state_ = State::stopped;
        context_ = nullptr;
    }

    void fail_runtime() noexcept {
        std::lock_guard lock{mutex_};
        failed_ = true;
        if (state_ == State::running) state_ = State::draining;
    }

private:
    std::mutex mutex_{};
    RuntimeContext* context_ = nullptr;
    State state_ = State::stopped;
    bool closed_ = false;
    bool failed_ = false;
    std::atomic<std::size_t> admissions_{0};
};

} // namespace detail

/// Type-erased services shared by every task in one runtime. Scheduler policy
/// types never leak into task<T> or coroutine promise signatures.
class RuntimeContext {
public:
    using ScheduleFn = void (*)(void*, Runnable*) noexcept;
    using PrepareFn = void (*)(void*, Runnable*) noexcept;
    using NotifyFn = void (*)(void*) noexcept;

    RuntimeContext() : service_(std::make_shared<detail::RuntimeService>(this)) {}
    RuntimeContext(const RuntimeContext&) = delete;
    RuntimeContext& operator=(const RuntimeContext&) = delete;
    ~RuntimeContext() { service_->close(); }

    void bind(void* scheduler, ScheduleFn schedule, EventLoop* events,
              NotifyFn notify = nullptr, PrepareFn prepare = nullptr) noexcept {
        scheduler_ = scheduler;
        schedule_fn_ = schedule;
        notify_fn_ = notify;
        prepare_fn_ = prepare;
        events_ = events;
        events_->set_failure_handler([](void* context) noexcept {
            static_cast<RuntimeContext*>(context)->fail_runtime();
        }, this);
    }

    /// The owning Runtime installs its blocking pool. Tasks reach it through
    /// `spawn_blocking`; the pointer never outlives the runtime.
    void set_blocking_pool(BlockingPool* pool) noexcept { blocking_pool_ = pool; }
    [[nodiscard]] BlockingPool* blocking_pool() const noexcept { return blocking_pool_; }

    /// Timers and sleep awaiters read the runtime's time source. Installing a
    /// ManualClock before the first block_on enables deterministic virtual time.
    void set_clock(ClockSource* clock) noexcept {
        clock_ = clock != nullptr ? clock : &default_clock();
    }
    [[nodiscard]] ClockSource& clock() const noexcept { return *clock_; }
    [[nodiscard]] std::uint64_t now_ns() const noexcept { return clock_->now_ns(); }
    [[nodiscard]] bool virtual_time() const noexcept { return clock_->virtual_time(); }

    void set_worker_count(std::size_t count) noexcept { metrics_.set_worker_count(count); }
    [[nodiscard]] detail::RuntimeMetricsState& metrics() noexcept { return metrics_; }
    [[nodiscard]] const detail::RuntimeMetricsState& metrics() const noexcept {
        return metrics_;
    }

    void set_slow_poll(std::uint64_t threshold_ns, SlowPollHook hook,
                       void* context) noexcept {
        metrics_.set_slow_poll(threshold_ns, hook, context);
    }

    [[nodiscard]] const std::shared_ptr<detail::RuntimeService>& service() const noexcept {
        return service_;
    }

    [[nodiscard]] status<error_code> activate() noexcept { return service_->activate(this); }
    void deactivate() noexcept { service_->deactivate(this); }
    void close() noexcept {
        service_->close();
        notify_external();
    }

    [[nodiscard]] expected<RuntimeContext*, error_code> try_admit() noexcept {
        return service_->try_admit(true);
    }

    [[nodiscard]] status<error_code> shutdown() noexcept {
        auto context = service_->begin_drain();
        if (!context) {
            return fail(context.error());
        }
        notify_external();
        return {};
    }

    void notify_scheduler() noexcept { notify_external(); }

    void enqueue(Runnable* r) noexcept {
        pending_runnables_.fetch_add(1, std::memory_order_relaxed);
        if (t_runtime == this && t_scheduler == scheduler_) {
            schedule_fn_(scheduler_, r);
            return;
        }
        // Local's owner-only queue is never touched by foreign threads. The
        // same MPSC lane also serves reactor/external wakers for WorkStealing.
        if (prepare_fn_ != nullptr) {
            prepare_fn_(scheduler_, r);
        }
        external_runnables_.push(r);
        notify_external();
    }

    [[nodiscard]] Runnable* next_external() noexcept { return external_runnables_.pop(); }

    void execute(Runnable* r) noexcept {
        // Keep queue accounting through the poll, even if a detached root
        // reclaims its frame/control in run(). The context owns service_ until
        // Runtime destruction, and the scheduler joins the session before that
        // destruction; a per-poll shared_ptr retain adds no lifetime protection.
#if MUXIO_DIAGNOSTICS
        const auto task = r->diagnostics_ != nullptr ? r->diagnostics_->snapshot()
                                                    : diagnostics::TaskSnapshot{};
        const auto begin = std::chrono::steady_clock::now();
#endif
        r->run();
#if MUXIO_DIAGNOSTICS
        const auto elapsed_ns = static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - begin)
                .count());
        const std::size_t worker = t_worker_index;
        metrics_.record_poll(worker, elapsed_ns);
        if (metrics_.slow_poll_threshold_ns != 0 &&
            elapsed_ns > metrics_.slow_poll_threshold_ns) {
            metrics_.record_slow_poll(worker);
            if (metrics_.slow_poll_hook != nullptr) {
                const SlowPollInfo info{elapsed_ns, worker, task};
                metrics_.slow_poll_hook(metrics_.slow_poll_context, info);
            }
        }
#endif
        if (pending_runnables_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            // Retiring the last queued control can enable quiescence without a
            // scheduler publication. Wake once on that edge, not per completion.
            notify_external();
        }
    }

    void record_budget_yield() noexcept {
#if MUXIO_DIAGNOSTICS
        metrics_.record_budget_yield(t_worker_index);
#endif
    }

    void record_steal() noexcept {
#if MUXIO_DIAGNOSTICS
        metrics_.record_steal(t_worker_index);
#endif
    }

    void record_external_run() noexcept {
#if MUXIO_DIAGNOSTICS
        metrics_.record_external_run(t_worker_index);
#endif
    }

    void record_readiness_wait(std::int64_t delta) noexcept {
#if MUXIO_DIAGNOSTICS
        metrics_.record_readiness_wait(t_worker_index, delta);
#else
        (void)delta;
#endif
    }

    void add_task() noexcept {
#if MUXIO_DIAGNOSTICS
        tasks_spawned_.fetch_add(1, std::memory_order_relaxed);
#endif
        active_tasks_.fetch_add(1, std::memory_order_relaxed);
    }

    /// Called only after a root's ownership metadata is fully initialized.
    /// The fault lock pins every node while cancel() publishes scheduler work.
    void register_task(detail::RuntimeTaskNode& node) noexcept {
        std::lock_guard lock{tasks_mutex_};
        node.next = tasks_;
        if (tasks_ != nullptr) tasks_->previous = &node;
        tasks_ = &node;
        if (failed_) node.cancel(node.task);
    }

    void unregister_task(detail::RuntimeTaskNode& node) noexcept {
        std::lock_guard lock{tasks_mutex_};
        if (node.previous != nullptr) node.previous->next = node.next;
        else tasks_ = node.next;
        if (node.next != nullptr) node.next->previous = node.previous;
    }

    void fail_runtime() noexcept {
        service_->fail_runtime();
        {
            std::lock_guard lock{tasks_mutex_};
            if (failed_) return;
            failed_ = true;
            for (auto* task = tasks_; task != nullptr; task = task->next) {
                task->cancel(task->task);
            }
        }
        notify_external();
    }

    void finish_admission() noexcept {
        service_->finish_admission();
        // A worker may have observed quiescence just before this handoff. The
        // active count now prevents a later gate from closing; wake a consumer
        // so the task scheduled by the caller cannot be stranded behind a stop.
        notify_external();
    }

    void finish_task() noexcept {
#if MUXIO_DIAGNOSTICS
        tasks_completed_.fetch_add(1, std::memory_order_relaxed);
#endif
        active_tasks_.fetch_sub(1, std::memory_order_acq_rel);
        // execute() observes the corresponding last-runnable edge and performs
        // the final wake after both counters have been updated.
    }

    [[nodiscard]] bool quiescent() const noexcept {
        if (active_tasks_.load(std::memory_order_acquire) != 0 ||
            pending_runnables_.load(std::memory_order_acquire) != 0) {
            return false;
        }
        return service_->finish_if_quiescent(active_tasks_, pending_runnables_);
    }

    [[nodiscard]] std::size_t active_tasks() const noexcept {
        return active_tasks_.load(std::memory_order_relaxed);
    }

    [[nodiscard]] std::size_t ready_runnables() const noexcept {
        return pending_runnables_.load(std::memory_order_relaxed);
    }

    [[nodiscard]] RuntimeMetrics metrics_snapshot() const noexcept {
        RuntimeMetrics out = metrics_.snapshot();
#if MUXIO_DIAGNOSTICS
        out.tasks_spawned = tasks_spawned_.load(std::memory_order_relaxed);
        out.tasks_completed = tasks_completed_.load(std::memory_order_relaxed);
#endif
        out.active_tasks = active_tasks_.load(std::memory_order_relaxed);
        out.ready_runnables = pending_runnables_.load(std::memory_order_relaxed);
        return out;
    }

    [[nodiscard]] EventLoop& events() const noexcept { return *events_; }

    /// Arm a timer through the runtime so a virtual clock can also wake the
    /// executor, not just the reactor. Real-time clocks keep the legacy
    /// reactor-only notification and pay no extra cost.
    void add_timer(TimerEntry* entry) noexcept {
        events_->add_timer(entry);
        if (clock_->virtual_time()) {
            notify_external();
        }
    }

private:
    void notify_external() noexcept {
        // Scheduler and reactor are distinct wake domains. A policy with its
        // own workers wakes only those; Local has no scheduler thread and must
        // break its inline epoll_wait instead. Reactor-only events (timers and
        // descriptor registration) notify the reactor directly.
        if (notify_fn_ != nullptr) {
            notify_fn_(scheduler_);
        } else if (events_ != nullptr) {
            events_->notify_external();
        }
    }

    void* scheduler_ = nullptr;
    ScheduleFn schedule_fn_ = nullptr;
    NotifyFn notify_fn_ = nullptr;
    PrepareFn prepare_fn_ = nullptr;
    EventLoop* events_ = nullptr;
    BlockingPool* blocking_pool_ = nullptr;
    ClockSource* clock_ = &default_clock();
    [[no_unique_address]] detail::RuntimeMetricsState metrics_{};
    detail::MpscQueue<Runnable> external_runnables_{};
    std::shared_ptr<detail::RuntimeService> service_;
    std::atomic<std::size_t> active_tasks_{0};
    std::atomic<std::size_t> pending_runnables_{0};
#if MUXIO_DIAGNOSTICS
    std::atomic<std::uint64_t> tasks_spawned_{0};
    std::atomic<std::uint64_t> tasks_completed_{0};
#endif
    std::mutex tasks_mutex_{};
    detail::RuntimeTaskNode* tasks_ = nullptr;
    bool failed_ = false;
};

inline RuntimeScope::RuntimeScope(RuntimeContext* runtime) noexcept
    : service_(runtime != nullptr ? runtime->service() : nullptr), previous_(t_runtime) {
    t_runtime = runtime;
}

inline RuntimeScope::~RuntimeScope() {
    t_runtime = previous_;
}

} // namespace muxio
