#pragma once

#include <chrono>
#include <coroutine>
#include <cstdint>
#include <expected>
#include <optional>
#include <type_traits>
#include <utility>

#include <muxio/core/clock.hpp>
#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>
#include <muxio/core/waker.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/sched/executor.hpp>
#include <muxio/sched/timer.hpp>

namespace muxio {

/// Drive a root task to completion on a private executor and return its result.
template <typename T>
[[nodiscard]] auto block_on(task<T> t) -> std::expected<T, error_code> {
    Executor exec;
    ExecutorScope scope{&exec};

    auto h = t.release();
    h.promise().exec_ = &exec;
    h.promise().schedule();

    exec.run_until([&]() noexcept { return h.done(); });

    auto& p = h.promise();
    std::expected<T, error_code> out =
        p.result_ ? std::move(*p.result_)
                  : exec.io_error()
                        ? std::unexpected<error_code>{exec.io_error()}
                        : std::unexpected<error_code>{
                              std::make_error_code(std::errc::state_not_recoverable)};
    h.destroy();
    return out;
}

/// Owning handle to a spawned task. Dropping (or `cancel()`-ing) it destroys the
/// coroutine frame, cancelling the task if it is still suspended.
template <typename T>
class JoinHandle {
public:
    using Handle = std::coroutine_handle<TaskPromise<T>>;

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

    void cancel() noexcept { reset(); }
    [[nodiscard]] bool done() const noexcept { return h_ && h_.done(); }
    [[nodiscard]] bool valid() const noexcept { return static_cast<bool>(h_); }
    [[nodiscard]] Handle handle() const noexcept { return h_; }

private:
    void reset() noexcept {
        if (h_) {
            h_.destroy();
            h_ = {};
        }
    }

    Handle h_{};
};

/// Schedule a task on the current executor and keep ownership of its frame.
template <typename T>
[[nodiscard]] auto spawn(task<T> t) -> JoinHandle<T> {
    auto h = t.release();
    h.promise().exec_ = t_executor;
    h.promise().schedule();
    return JoinHandle<T>{h};
}

/// Schedule a task and forget about it. The frame destroys itself on
/// completion via the promise's reaper.
template <typename T>
void detach(task<T> t) {
    auto h = t.release();
    h.promise().exec_ = t_executor;
    h.promise().detached_ = true;
    h.promise().schedule();
}

/// `co_await sleep_for(d)` suspends the current task until the deadline.
class SleepAwaitable {
public:
    explicit SleepAwaitable(std::uint64_t deadline_ns) noexcept : deadline_(deadline_ns) {}

    SleepAwaitable(const SleepAwaitable&) = delete;
    SleepAwaitable& operator=(const SleepAwaitable&) = delete;

    [[nodiscard]] bool await_ready() const noexcept { return false; }

    template <typename Promise>
        requires PromiseWithWaker<Promise> && PromiseWithExecutor<Promise>
    void await_suspend(std::coroutine_handle<Promise> h) noexcept {
        entry_.deadline_ns = deadline_;
        entry_.waker = h.promise().waker();
        queue_ = &h.promise().executor()->timers();
        queue_->push(&entry_);
    }

    void await_resume() const noexcept {}

    ~SleepAwaitable() noexcept {
        if (queue_ != nullptr) {
            queue_->remove(&entry_);
        }
    }

private:
    std::uint64_t deadline_;
    TimerEntry entry_{};
    TimerQueue* queue_ = nullptr;
};

[[nodiscard]] inline auto sleep_for(std::chrono::nanoseconds d) noexcept -> SleepAwaitable {
    return SleepAwaitable{Clock::now_ns() + static_cast<std::uint64_t>(d.count())};
}

[[nodiscard]] inline auto sleep_until(Clock::time_point tp) noexcept -> SleepAwaitable {
    return SleepAwaitable{static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(tp.time_since_epoch()).count())};
}

namespace detail {

template <typename T>
struct TimeoutState {
    std::optional<std::expected<T, error_code>> result{};
    bool timed_out = false;
    bool finished = false;
    Waker parent{};
    TimerEntry timer{};
    TimerQueue* queue = nullptr;

    ~TimeoutState() {
        if (queue != nullptr) {
            queue->remove(&timer);
        }
    }
};

template <typename T>
void timeout_on_timer(void* p) noexcept {
    auto* st = static_cast<TimeoutState<T>*>(p);
    st->timed_out = true;
    st->parent.wake();
}

template <typename T>
auto timeout_runner(task<T> inner, TimeoutState<T>* st) -> task<void> {
    st->result.emplace(co_await std::move(inner));
    st->finished = true;
    st->parent.wake();
    co_return {};
}

template <typename T>
struct TimeoutAwaiter {
    TimeoutState<T>* st;

    [[nodiscard]] bool await_ready() const noexcept { return st->finished; }

    template <typename Promise>
        requires PromiseWithWaker<Promise>
    void await_suspend(std::coroutine_handle<Promise> h) noexcept {
        st->parent = h.promise().waker();
    }

    void await_resume() const noexcept {}
};

} // namespace detail

/// Race `inner` against a deadline. On expiry the inner task is cancelled and
/// the result is `std::errc::timed_out`; otherwise the inner result is
/// forwarded unchanged.
template <typename T>
auto timeout(std::chrono::nanoseconds d, task<T> inner) -> task<T> {
    detail::TimeoutState<T> st;

    Executor* exec = t_executor;
    st.timer.deadline_ns = Clock::now_ns() + static_cast<std::uint64_t>(d.count());
    st.timer.waker = Waker{&st, &detail::timeout_on_timer<T>};
    st.queue = &exec->timers();
    st.queue->push(&st.timer);

    auto handle = spawn(detail::timeout_runner<T>(std::move(inner), &st));
    co_await detail::TimeoutAwaiter<T>{&st};

    if (st.timed_out) {
        handle.cancel();
        co_return fail(std::errc::timed_out);
    }
    if (!st.result) [[unlikely]] {
        co_return fail(std::errc::state_not_recoverable);
    }
    if (!*st.result) {
        co_return std::unexpected<error_code>{st.result->error()};
    }
    if constexpr (std::is_void_v<T>) {
        co_return {};
    } else {
        co_return std::move(**st.result);
    }
}

} // namespace muxio
