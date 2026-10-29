#pragma once

#include <concepts>
#include <cstdint>

#include <muxio/core/clock.hpp>
#include <muxio/core/concepts.hpp>
#include <muxio/core/runnable.hpp>
#include <muxio/sched/timer.hpp>

#if defined(__linux__)
#  include <muxio/io/backend/epoll/driver.hpp>
#endif

namespace muxio {
#if defined(__linux__)
using IoDriver = EpollDriver;
#endif

/// Executor that currently drives the calling thread. Wakers and child tasks
/// inherit it implicitly, which is what keeps `task<T>` free of an explicit
/// executor parameter.
inline thread_local Executor* t_executor = nullptr;

/// RAII binding of the thread-local executor.
class ExecutorScope {
public:
    explicit ExecutorScope(Executor* e) noexcept : prev_(t_executor) { t_executor = e; }
    ~ExecutorScope() noexcept { t_executor = prev_; }

    ExecutorScope(const ExecutorScope&) = delete;
    ExecutorScope& operator=(const ExecutorScope&) = delete;
    ExecutorScope(ExecutorScope&&) = delete;
    ExecutorScope& operator=(ExecutorScope&&) = delete;

private:
    Executor* prev_;
};

/// Single-threaded, intrusive-FIFO executor with an integrated timer queue.
///
/// This is the M1 scheduler: one run queue, one timer heap, no locks, no
/// allocation on the hot path. The multi-core thread-per-core version replaces
/// the run queue with a work-stealing deque while keeping this interface.
class Executor {
public:
    void enqueue(Runnable* r) noexcept {
        r->next_ = nullptr;
        if (tail_ != nullptr) {
            tail_->next_ = r;
            tail_ = r;
        } else {
            head_ = tail_ = r;
        }
    }

    [[nodiscard]] Runnable* dequeue() noexcept {
        Runnable* r = head_;
        if (r != nullptr) {
            head_ = r->next_;
            if (head_ == nullptr) {
                tail_ = nullptr;
            }
            r->next_ = nullptr;
        }
        return r;
    }

    [[nodiscard]] bool empty() const noexcept { return head_ == nullptr; }

    [[nodiscard]] TimerQueue& timers() noexcept { return timers_; }

#if defined(__linux__)
    [[nodiscard]] auto io() noexcept -> expected<IoDriver*> {
        if (!driver_.valid()) {
            if (auto r = driver_.open(); !r) {
                return fail(r.error());
            }
        }
        return &driver_;
    }

#endif
    [[nodiscard]] error_code io_error() const noexcept { return io_error_; }

    void stop() noexcept { stopped_ = true; }

    /// Run until `stop()` is called, `stop` returns true, or there is no work
    /// left (no ready tasks and no pending timers).
    template <typename Stop>
        requires std::predicate<Stop>
    void run_until(Stop stop) noexcept {
        ExecutorScope scope{this};
        stopped_ = false;
        io_error_ = {};
        while (!stopped_ && !stop()) {
            if (Runnable* r = dequeue(); r != nullptr) {
                r->run();
                continue;
            }
            const std::uint64_t now = Clock::now_ns();
            if (timers_.fire_expired(now)) {
                continue;
            }
#if defined(__linux__)
            if (timers_.empty() && !driver_.has_waiters()) {
#else
            if (timers_.empty()) {
#endif
                break;
            }
            const std::uint64_t next = timers_.next_deadline_ns();
            int timeout_ms = -1;
            if (!timers_.empty()) {
                if (next <= now) {
                    timeout_ms = 0;
                } else {
                    const std::uint64_t ns = next - now;
                    const std::uint64_t ms = (ns + 999'999) / 1'000'000;
                    constexpr auto max_ms = static_cast<std::uint64_t>(0x7fffffff);
                    timeout_ms = static_cast<int>(ms > max_ms ? max_ms : ms);
                }
            }
            // A failed wait reports its error through block_on; it must not
            // silently spin with no runnable task and no way to make progress.
#if defined(__linux__)
            if (auto r = driver_.wait(timeout_ms); !r) {
                io_error_ = r.error();
                break;
            }
#else
            (void)timeout_ms;
            Clock::sleep_until_ns(next);
#endif
        }
    }

    void run() noexcept { run_until([]() noexcept { return false; }); }

private:
    Runnable* head_ = nullptr;
    Runnable* tail_ = nullptr;
    bool stopped_ = false;
    TimerQueue timers_;
#if defined(__linux__)
    IoDriver driver_{};
#endif

    error_code io_error_{};
};

} // namespace muxio
