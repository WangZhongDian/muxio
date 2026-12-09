#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

#include <muxio/pal/thread.hpp>
#include <muxio/runtime/context.hpp>
#include <muxio/sched/queue.hpp>

namespace muxio {

struct WorkStealingOptions {
    /// Zero selects hardware_concurrency(), with a one-worker fallback.
    std::size_t worker_threads = 0;
    std::size_t local_queue_capacity = 256;
};

/// M:N cooperative scheduler with a persistent worker pool. Threads are created
/// by start() and stay parked between block_on sessions, so repeated runs
/// do not pay OS thread creation. Owners normally pop LIFO for locality, but a
/// single LIFO slot accelerates request/response ping-pong. Separate turns in
/// each 16-selection cycle prioritize external, injection and oldest local work.
class WorkStealingScheduler {
public:
    static constexpr bool background_events = true;

    explicit WorkStealingScheduler(WorkStealingOptions options = {})
        : worker_count_(normalize_worker_count(options.worker_threads)) {
        workers_.reserve(worker_count_);
        for (std::size_t i = 0; i < worker_count_; ++i) {
            workers_.push_back(std::make_unique<Worker>(
                options.local_queue_capacity, this, i));
        }
        threads_.reserve(worker_count_ > 0 ? worker_count_ - 1 : 0);
    }

    WorkStealingScheduler(const WorkStealingScheduler&) = delete;
    WorkStealingScheduler& operator=(const WorkStealingScheduler&) = delete;

    ~WorkStealingScheduler() { shutdown(); }

    /// Start all persistent peers before admitting any run session. A failed
    /// attempt joins every peer it created and leaves the scheduler retryable.
    [[nodiscard]] status<error_code> start() noexcept {
        if (threads_.size() == worker_count_ - 1) {
            return {};
        }
        for (std::size_t i = 1; i < worker_count_; ++i) {
            threads_.emplace_back();
            auto started = threads_.back().start(
                [](void* context) noexcept {
                    auto* worker = static_cast<Worker*>(context);
                    worker->scheduler->peer_loop(worker->index);
                },
                workers_[i].get());
            if (!started) {
                shutdown();
                parked_.store(0, std::memory_order_relaxed);
                started_.store(0, std::memory_order_relaxed);
                entered_.store(0, std::memory_order_relaxed);
                session_generation_.store(0, std::memory_order_relaxed);
                shutdown_.store(false, std::memory_order_release);
                return fail(started.error());
            }
        }
        // A late-started peer must park before any run can finish; otherwise it
        // could miss a completed session and never acknowledge that generation.
        while (started_.load(std::memory_order_acquire) < threads_.size()) {
            std::this_thread::yield();
        }
        return {};
    }

    [[nodiscard]] std::size_t worker_count() const noexcept { return worker_count_; }

#if defined(MUXIO_TEST_FAULTS)
    /// Install only between run sessions. The hook gates the former lost-wake
    /// window: shared_ready_ was empty, but wake_epoch_ has not yet been sampled.
    void set_test_parking_hook(void (*hook)(void*, std::size_t) noexcept,
                               void* context = nullptr) noexcept {
        test_parking_hook_ = hook;
        test_parking_context_ = context;
    }
#endif

    /// Approximate depth of each worker's local deque for RuntimeMetrics.
    [[nodiscard]] std::vector<std::size_t> queue_depths() const {
        std::vector<std::size_t> depths;
        depths.reserve(worker_count_);
        for (const auto& worker : workers_) {
            depths.push_back(worker->queue.size());
        }
        return depths;
    }

    void schedule(Runnable* r) noexcept {
        // A cooperative-budget re-entry must not reuse the LIFO slot: push it
        // through the shared injection lane so peers and older local work run
        // first. exchange() clears the flag before the node is visible again.
        const bool fair = r->fair_.exchange(false, std::memory_order_relaxed);
        if (!fair && t_scheduler == this && t_worker_index < worker_count_) {
            Worker& worker = *workers_[t_worker_index];
            if (worker.lifo_slot == nullptr) {
                worker.lifo_slot = r;
                // Only this already-running owner can consume the private
                // slot. It is not shared-ready work, and waking a parked peer
                // cannot make it progress. RuntimeContext still counts it.
                return;
            }
            // Count before shared publication: a thief may consume immediately.
            shared_ready_.fetch_add(1, std::memory_order_release);
            if (!worker.queue.push(r)) {
                injection_.push(r);
            }
        } else {
            shared_ready_.fetch_add(1, std::memory_order_release);
            injection_.push(r);
        }
        wake_one();
    }

    /// Count before the intrusive node becomes visible to a consumer.
    void prepare_schedule(Runnable*) noexcept {
        shared_ready_.fetch_add(1, std::memory_order_release);
    }

    /// Foreign runnables live in RuntimeContext's MPSC lane. One worker is
    /// enough: it drains that lane and other workers can steal local work.
    void wake() noexcept { wake_one(); }

    void run(RuntimeContext& runtime) noexcept {
        if (threads_.size() != worker_count_ - 1) {
            detail::fatal("WorkStealingScheduler::run requires successful start");
        }
        runtime_ = &runtime;
        entered_.store(0, std::memory_order_release);
        session_active_.store(true, std::memory_order_release);
        session_generation_.fetch_add(1, std::memory_order_acq_rel);
        wake_all();
        // Wait until every peer has joined this generation. Peers may finish
        // the entire workload before the caller reaches worker_session, so the
        // barrier counts entries rather than currently-parked peers.
        while (entered_.load(std::memory_order_acquire) < worker_count_ - 1) {
            std::this_thread::yield();
        }
        worker_session(0);
        session_active_.store(false, std::memory_order_release);
        wake_all();
        // Do not let Runtime deactivate or destroy its context while a peer is
        // still between its last quiescence check and its parking point.
        while (parked_.load(std::memory_order_acquire) < worker_count_ - 1) {
            std::this_thread::yield();
        }
    }

private:
    struct Worker {
        Worker(std::size_t capacity, WorkStealingScheduler* owner, std::size_t worker_index)
            : queue(capacity), scheduler(owner), index(worker_index) {}

        detail::WorkDeque queue;
        WorkStealingScheduler* scheduler;
        std::size_t index;
        std::size_t turn = 0;
        Runnable* lifo_slot = nullptr;
    };

    /// Re-checked by the event loop under its virtual-time mutex, after any
    /// reactor timer callback has finished publishing its wakes.
    [[nodiscard]] static bool virtual_idle(void* context) noexcept {
        auto* self = static_cast<WorkStealingScheduler*>(context);
        return self->shared_ready_.load(std::memory_order_acquire) == 0 &&
               self->running_.load(std::memory_order_acquire) == 0 &&
               self->runtime_->ready_runnables() == 0;
    }

    [[nodiscard]] static std::size_t normalize_worker_count(std::size_t requested) noexcept {
        if (requested != 0) {
            return requested;
        }
        const unsigned int detected = std::thread::hardware_concurrency();
        return detected == 0 ? 1 : static_cast<std::size_t>(detected);
    }

    [[nodiscard]] Runnable* take(Runnable* r) noexcept {
        if (r != nullptr) {
            shared_ready_.fetch_sub(1, std::memory_order_acq_rel);
        }
        return r;
    }

    [[nodiscard]] Runnable* next(std::size_t index) noexcept {
        Worker& worker = *workers_[index];
        const std::size_t turn = worker.turn++ % 16;
        Runnable* r = nullptr;
        // Reserve an independent injection opportunity: an external backlog
        // together with a busy local deque must not starve budget reentries.
        if (turn == 4 && (r = injection_.pop()) != nullptr) {
            return take(r);
        }
        // A task that wakes itself or hands work to the same worker resumes from
        // the single LIFO slot without touching the shared queue. Skip the slot
        // on fairness turns so a yield loop cannot monopolize the worker.
        if (turn != 0 && turn != 8 && worker.lifo_slot != nullptr) {
            return std::exchange(worker.lifo_slot, nullptr);
        }
        // Separate slots ensure neither a busy injector nor an endlessly
        // yielding LIFO task can starve the oldest local peer (even with M=1).
        if (turn == 0) {
            r = runtime_->next_external();
            if (r != nullptr) {
#if MUXIO_DIAGNOSTICS
                runtime_->record_external_run();
#endif
                return take(r);
            }
            if ((r = injection_.pop()) != nullptr) {
                return take(r);
            }
        } else if (turn == 8) {
            if ((r = worker.queue.steal()) != nullptr) {
#if MUXIO_DIAGNOSTICS
                runtime_->record_steal();
#endif
                return take(r);
            }
        }
        if ((r = worker.queue.pop()) != nullptr) {
            return take(r);
        }
        if ((r = runtime_->next_external()) != nullptr) {
#if MUXIO_DIAGNOSTICS
            runtime_->record_external_run();
#endif
            return take(r);
        }
        if ((r = injection_.pop()) != nullptr) {
            return take(r);
        }
        for (std::size_t offset = 1; r == nullptr && offset < worker_count_; ++offset) {
            const std::size_t victim = (index + offset) % worker_count_;
            if ((r = workers_[victim]->queue.steal()) != nullptr) {
#if MUXIO_DIAGNOSTICS
                runtime_->record_steal();
#endif
                return take(r);
            }
        }
        // Fairness turns skip the slot up front, but a task left there must
        // still run when no shared queue has work.
        if (worker.lifo_slot != nullptr) {
            return std::exchange(worker.lifo_slot, nullptr);
        }
        return nullptr;
    }

    /// One block_on session for worker `index`. The caller runs this on its own
    /// thread; peers run it inside their persistent thread loop.
    void worker_session(std::size_t index) noexcept {
        RuntimeScope runtime_scope{runtime_};
        WorkerScope worker_scope{this, index};
        const bool virtual_time = runtime_->virtual_time();
        while (!shutdown_.load(std::memory_order_acquire) &&
               session_active_.load(std::memory_order_acquire)) {
            if (runtime_->quiescent()) {
                // Any worker may observe the final state. Closing the session
                // and broadcasting is required: one notify_one may have woken a
                // peer while the calling worker is still asleep.
                end_session();
                break;
            }
            if (Runnable* r = next(index); r != nullptr) {
                if (virtual_time) running_.fetch_add(1, std::memory_order_acq_rel);
                runtime_->execute(r);
                if (virtual_time) running_.fetch_sub(1, std::memory_order_acq_rel);
                continue;
            }
            // Virtual time advances only while the whole executor is idle: no
            // queued runnable, no external-lane publication, and no poll in
            // flight anywhere. shared_ready_ omits private slots and selected
            // nodes; RuntimeContext counts all of them through poll retirement.
            // The try-lock keeps exactly one worker as clock driver while the
            // others park; the re-check under the lock prevents a driver that
            // lost the race from skipping past tasks woken by an earlier
            // deadline.
            if (virtual_time &&
                shared_ready_.load(std::memory_order_acquire) == 0 &&
                running_.load(std::memory_order_acquire) == 0 &&
                runtime_->ready_runnables() == 0 &&
                !virtual_lock_.test_and_set(std::memory_order_acquire)) {
                const bool advanced = runtime_->events().advance_virtual_time(
                    &WorkStealingScheduler::virtual_idle, this);
                virtual_lock_.clear(std::memory_order_release);
                if (advanced) {
                    continue;
                }
            }
            if (shared_ready_.load(std::memory_order_acquire) != 0) {
                // A producer is publishing, or another consumer won a race.
                std::this_thread::yield();
                continue;
            }
#if defined(MUXIO_TEST_FAULTS)
            if (test_parking_hook_ != nullptr) {
                test_parking_hook_(test_parking_context_, index);
            }
#endif
            // A producer may publish after the empty check above and increment
            // the epoch before this snapshot. Re-check shared_ready_ after
            // acquiring the epoch so publication cannot be hidden by the snapshot.
            // A later publication changes the epoch, preventing the wait from
            // sleeping through its notification.
            const std::uint32_t observed = wake_epoch_.load(std::memory_order_acquire);
            if (shared_ready_.load(std::memory_order_acquire) != 0) {
                std::this_thread::yield();
                continue;
            }
            if (runtime_->quiescent()) {
                end_session();
                break;
            }
            if (!session_active_.load(std::memory_order_acquire)) {
                break;
            }
            wake_epoch_.wait(observed, std::memory_order_acquire);
        }
    }

    void end_session() noexcept {
        if (session_active_.exchange(false, std::memory_order_acq_rel)) {
            wake_all();
        }
    }

    void peer_loop(std::size_t index) noexcept {
        // A peer is considered parked from thread start until it joins a
        // session. This closes the race where a just-created thread observes a
        // session that already ended and never publishes an acknowledgement.
        bool parked = true;
        parked_.fetch_add(1, std::memory_order_release);
        started_.fetch_add(1, std::memory_order_release);
        std::uint64_t seen_generation = 0;
        for (;;) {
            while (!shutdown_.load(std::memory_order_acquire) &&
                   session_generation_.load(std::memory_order_acquire) == seen_generation) {
                const std::uint32_t epoch = wake_epoch_.load(std::memory_order_acquire);
                if (shutdown_.load(std::memory_order_acquire) ||
                    session_generation_.load(std::memory_order_acquire) != seen_generation) {
                    break;
                }
                wake_epoch_.wait(epoch, std::memory_order_acquire);
            }
            if (shutdown_.load(std::memory_order_acquire)) {
                return;
            }
            seen_generation = session_generation_.load(std::memory_order_acquire);
            if (parked) {
                parked_.fetch_sub(1, std::memory_order_release);
                parked = false;
            }
            entered_.fetch_add(1, std::memory_order_release);
            worker_session(index);
            parked_.fetch_add(1, std::memory_order_release);
            parked = true;
        }
    }

    void wake_one() noexcept {
        wake_epoch_.fetch_add(1, std::memory_order_release);
        wake_epoch_.notify_one();
    }

    void wake_all() noexcept {
        wake_epoch_.fetch_add(1, std::memory_order_release);
        wake_epoch_.notify_all();
    }

    void shutdown() noexcept {
        shutdown_.store(true, std::memory_order_release);
        session_active_.store(false, std::memory_order_release);
        wake_all();
        for (auto& thread : threads_) {
            if (thread.joinable()) {
                thread.join();
            }
        }
        threads_.clear();
    }

    std::size_t worker_count_;
    std::vector<std::unique_ptr<Worker>> workers_{};
    detail::InjectionQueue injection_{};
    std::vector<detail::NativeThread> threads_{};
    RuntimeContext* runtime_ = nullptr;
    // Shared queues only; private slots remain in RuntimeContext's pending count.
    std::atomic<std::size_t> shared_ready_{0};
    std::atomic<std::size_t> parked_{0};
    std::atomic<std::size_t> started_{0};
    std::atomic<std::size_t> entered_{0};
    std::atomic<std::uint64_t> session_generation_{0};
    std::atomic<bool> session_active_{false};
    std::atomic<bool> shutdown_{false};
    std::atomic<std::uint32_t> wake_epoch_{0};
    std::atomic<std::size_t> running_{0};
    std::atomic_flag virtual_lock_ = ATOMIC_FLAG_INIT;
#if defined(MUXIO_TEST_FAULTS)
    void (*test_parking_hook_)(void*, std::size_t) noexcept = nullptr;
    void* test_parking_context_ = nullptr;
#endif
};

} // namespace muxio
