#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <thread>
#include <vector>

#include <muxio/runtime/context.hpp>
#include <muxio/sched/queue.hpp>

namespace muxio {

struct WorkStealingOptions {
    /// Zero selects hardware_concurrency(), with a one-worker fallback.
    std::size_t worker_threads = 0;
    std::size_t local_queue_capacity = 256;
};

/// M:N cooperative scheduler. Owners normally pop LIFO for locality, but
/// periodically service injection and their oldest local work for fairness.
class WorkStealingScheduler {
public:
    static constexpr bool background_events = true;

    explicit WorkStealingScheduler(WorkStealingOptions options = {})
        : worker_count_(normalize_worker_count(options.worker_threads)) {
        workers_.reserve(worker_count_);
        for (std::size_t i = 0; i < worker_count_; ++i) {
            workers_.push_back(std::make_unique<Worker>(options.local_queue_capacity));
        }
    }

    WorkStealingScheduler(const WorkStealingScheduler&) = delete;
    WorkStealingScheduler& operator=(const WorkStealingScheduler&) = delete;

    ~WorkStealingScheduler() { join(); }

    [[nodiscard]] std::size_t worker_count() const noexcept { return worker_count_; }

    void schedule(Runnable* r) noexcept {
        // Account before publication: a thief may consume the node immediately.
        ready_.fetch_add(1, std::memory_order_release);
        if (t_scheduler != this || t_worker_index >= worker_count_ ||
            !workers_[t_worker_index]->queue.push(r)) {
            injection_.push(r);
        }
        wake_epoch_.fetch_add(1, std::memory_order_release);
        wake_epoch_.notify_one();
    }

    /// Count before the intrusive node becomes visible to a consumer.
    void prepare_schedule(Runnable*) noexcept {
        ready_.fetch_add(1, std::memory_order_release);
    }

    /// Foreign runnables live in RuntimeContext's MPSC lane. Wake every idle
    /// consumer because one publication may have raced several parking workers.
    void wake() noexcept {
        wake_epoch_.fetch_add(1, std::memory_order_release);
        wake_epoch_.notify_all();
    }

    void run(RuntimeContext& runtime) noexcept {
        runtime_ = &runtime;
        stopping_.store(false, std::memory_order_relaxed);
        // block_on enqueues its root before run(); preserve that ready count.
        threads_.reserve(worker_count_ - 1);
        for (std::size_t i = 1; i < worker_count_; ++i) {
            threads_.emplace_back([this, i]() noexcept { worker_loop(i); });
        }
        worker_loop(0);
        join();
    }

private:
    struct Worker {
        explicit Worker(std::size_t capacity) : queue(capacity) {}

        detail::WorkDeque queue;
        std::size_t turn = 0;
    };

    [[nodiscard]] static std::size_t normalize_worker_count(std::size_t requested) noexcept {
        if (requested != 0) {
            return requested;
        }
        const unsigned int detected = std::thread::hardware_concurrency();
        return detected == 0 ? 1 : static_cast<std::size_t>(detected);
    }

    [[nodiscard]] Runnable* take(Runnable* r) noexcept {
        if (r != nullptr) {
            ready_.fetch_sub(1, std::memory_order_acq_rel);
        }
        return r;
    }

    [[nodiscard]] Runnable* next(std::size_t index) noexcept {
        Worker& worker = *workers_[index];
        const std::size_t turn = worker.turn++ % 16;
        Runnable* r = nullptr;
        // Separate slots ensure neither a busy injector nor an endlessly
        // yielding LIFO task can starve the oldest local peer (even with M=1).
        if (turn == 0) {
            r = runtime_->next_external();
            if (r != nullptr) {
                return take(r);
            }
            if (r = injection_.pop(); r != nullptr) {
                return take(r);
            }
        } else if (turn == 8) {
            if (r = worker.queue.steal(); r != nullptr) {
                return take(r);
            }
        }
        if (r = worker.queue.pop(); r != nullptr) {
            return take(r);
        }
        if (r = runtime_->next_external(); r != nullptr) {
            return take(r);
        }
        if (r = injection_.pop(); r != nullptr) {
            return take(r);
        }
        for (std::size_t offset = 1; r == nullptr && offset < worker_count_; ++offset) {
            const std::size_t victim = (index + offset) % worker_count_;
            if (r = workers_[victim]->queue.steal(); r != nullptr) {
                return take(r);
            }
        }
        return nullptr;
    }

    void worker_loop(std::size_t index) noexcept {
        RuntimeScope runtime_scope{runtime_};
        WorkerScope worker_scope{this, index};
        while (!stopping_.load(std::memory_order_acquire)) {
            // Snapshot before checking queues. Publication or shutdown between
            // the check and wait changes the value, so notification cannot be lost.
            const std::uint32_t epoch = wake_epoch_.load(std::memory_order_acquire);
            if (runtime_->quiescent()) {
                // The admission gate proves there is no accepted task left to
                // publish. Once external admission closes, only an executing
                // task can create more work, and its active count closes the
                // gate. All workers may now retire; no separate idle counter
                // may override this linearization point.
                stop();
                break;
            }
            if (Runnable* r = next(index); r != nullptr) {
                runtime_->execute(r);
                continue;
            }
            if (ready_.load(std::memory_order_acquire) != 0) {
                // A producer is publishing, or another consumer won a race.
                std::this_thread::yield();
                continue;
            }
            wake_epoch_.wait(epoch, std::memory_order_acquire);
        }
    }

    void stop() noexcept {
        stopping_.store(true, std::memory_order_release);
        wake_epoch_.fetch_add(1, std::memory_order_release);
        wake_epoch_.notify_all();
    }

    void join() noexcept {
        stop();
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
    std::vector<std::thread> threads_{};
    RuntimeContext* runtime_ = nullptr;
    std::atomic<std::size_t> ready_{0};
    std::atomic<bool> stopping_{false};
    std::atomic<std::uint32_t> wake_epoch_{0};
};

} // namespace muxio
