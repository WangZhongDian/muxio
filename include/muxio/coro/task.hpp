#pragma once

#include <concepts>
#include <coroutine>
#include <cstddef>
#include <exception>
#include <expected>
#include <optional>
#include <type_traits>
#include <utility>

#include <muxio/core/concepts.hpp>
#include <muxio/core/config.hpp>
#include <muxio/core/error.hpp>
#include <muxio/core/runnable.hpp>
#include <muxio/core/waker.hpp>
#include <muxio/sched/executor.hpp>

namespace muxio {

template <typename T>
class task;

namespace detail {

/// Shared promise machinery for every `task<T>`.
///
/// * lazy: `initial_suspend` is `suspend_always`, nothing runs until awaited;
/// * symmetric transfer: `final_suspend` tail-resumes the continuation so the
///   "child finished -> parent continues" path never touches the scheduler;
/// * intrusive: the promise *is* a `Runnable`, so waking a task is a pointer
///   push onto the run queue;
/// * detached tasks enqueue a `Reaper` (also embedded in the frame) instead of
///   destroying themselves from inside `final_suspend`.
template <typename Derived, typename T>
struct TaskPromiseBase : Runnable {
    using Handle = std::coroutine_handle<Derived>;
    using result_type = std::expected<T, error_code>;

    struct Reaper : Runnable {
        std::coroutine_handle<> handle{};

        Reaper() noexcept { this->run_fn_ = &run; }

        static void run(Runnable* r) noexcept {
            static_cast<Reaper*>(r)->handle.destroy();
        }
    };

    Executor* exec_ = nullptr;
    std::coroutine_handle<> continuation_{};
    std::optional<result_type> result_{};
    Reaper reaper_{};
    bool detached_ = false;
    bool scheduled_ = false;

    TaskPromiseBase() noexcept { this->run_fn_ = &run_thunk; }

    [[nodiscard]] task<T> get_return_object() noexcept {
        return task<T>{Handle::from_promise(*static_cast<Derived*>(this))};
    }

    static void run_thunk(Runnable* r) noexcept {
        auto* self = static_cast<Derived*>(r);
        self->scheduled_ = false;
        Handle h = Handle::from_promise(*self);
        h.resume();
    }

    [[nodiscard]] Waker waker() noexcept {
        return Waker{static_cast<Derived*>(this), &wake_thunk};
    }

    static void wake_thunk(void* p) noexcept {
        static_cast<Derived*>(p)->schedule();
    }

    void schedule() noexcept {
        if (!scheduled_) {
            scheduled_ = true;
            Executor* e = exec_ != nullptr ? exec_ : t_executor;
            e->enqueue(static_cast<Runnable*>(static_cast<Derived*>(this)));
        }
    }

    [[nodiscard]] Executor* executor() const noexcept {
        return exec_ != nullptr ? exec_ : t_executor;
    }

    std::suspend_always initial_suspend() noexcept { return {}; }

    struct FinalAwaiter {
        [[nodiscard]] bool await_ready() const noexcept { return false; }

        std::coroutine_handle<> await_suspend(Handle h) noexcept {
            auto& p = h.promise();
            if (p.continuation_ != nullptr) {
                return p.continuation_;
            }
            if (p.detached_) {
                p.reaper_.handle = h;
                p.executor()->enqueue(&p.reaper_);
            }
            return std::noop_coroutine();
        }

        void await_resume() const noexcept {}
    };

    FinalAwaiter final_suspend() noexcept { return {}; }

    void unhandled_exception() noexcept { std::terminate(); }
};

} // namespace detail

template <typename T>
struct TaskPromise : detail::TaskPromiseBase<TaskPromise<T>, T> {
    using Base = detail::TaskPromiseBase<TaskPromise<T>, T>;
    using Base::Base;

    void return_value(T v) { this->result_.emplace(std::move(v)); }

    void return_value(std::unexpected<error_code> e) {
        this->result_.emplace(std::unexpected<error_code>{std::move(e)});
    }
};

/// `task<void>` reports success with `co_return {};` and failure with
/// `co_return muxio::fail(ec);` — mirroring `std::expected<void, E>` and Rust's
/// `Ok(())`. `co_return;` is intentionally unavailable because a promise may not
/// declare both `return_void` and `return_value`.
template <>
struct TaskPromise<void> : detail::TaskPromiseBase<TaskPromise<void>, void> {
    using Base = detail::TaskPromiseBase<TaskPromise<void>, void>;
    using Base::Base;

    void return_value(std::expected<void, error_code> v) {
        this->result_.emplace(std::move(v));
    }

    void return_value(std::unexpected<error_code> e) {
        this->result_.emplace(std::unexpected<error_code>{std::move(e)});
    }
};

/// Lazy, move-only coroutine handle whose result is `std::expected<T, error_code>`.
///
///     task<int> f() { co_return 42; }
///     auto r = co_await f();      // std::expected<int, error_code>
template <typename T>
class task {
public:
    using promise_type = TaskPromise<T>;
    using Handle = std::coroutine_handle<promise_type>;
    using value_type = T;
    using result_type = std::expected<T, error_code>;

    task() noexcept = default;
    explicit task(Handle h) noexcept : h_(h) {}
    task(task&& o) noexcept : h_(std::exchange(o.h_, {})) {}

    task& operator=(task&& o) noexcept {
        if (this != &o) {
            if (h_) {
                h_.destroy();
            }
            h_ = std::exchange(o.h_, {});
        }
        return *this;
    }

    task(const task&) = delete;
    task& operator=(const task&) = delete;
    ~task() {
        if (h_) {
            h_.destroy();
        }
    }

    [[nodiscard]] Handle release() noexcept { return std::exchange(h_, {}); }
    [[nodiscard]] Handle handle() const noexcept { return h_; }
    [[nodiscard]] bool valid() const noexcept { return static_cast<bool>(h_); }

    class Awaiter {
    public:
        explicit Awaiter(Handle h) noexcept : h_(h) {}

        [[nodiscard]] bool await_ready() const noexcept { return false; }

        std::coroutine_handle<> await_suspend(std::coroutine_handle<> cont) noexcept {
            auto& p = h_.promise();
            p.continuation_ = cont;
            if (p.exec_ == nullptr) {
                p.exec_ = t_executor;
            }
            return h_;
        }

        [[nodiscard]] result_type await_resume() {
            auto& p = h_.promise();
            if (!p.result_) [[unlikely]] {
                return std::unexpected<error_code>{
                    std::make_error_code(std::errc::state_not_recoverable)};
            }
            return std::move(*p.result_);
        }

    private:
        Handle h_;
    };

    [[nodiscard]] Awaiter operator co_await() && noexcept { return Awaiter{h_}; }

private:
    Handle h_{};
};

} // namespace muxio
