#pragma once

#include <cassert>
#include <expected>
#include <utility>

#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/sync/wait_queue.hpp>

namespace muxio::sync {

/// One-shot asynchronous initialization coordination. The caller that observes
/// `claim()` returns true executes the factory; all others await completion.
/// Failure and cancellation release the claim so a later call can retry.
class OnceFlag {
public:
    OnceFlag() noexcept = default;
    OnceFlag(const OnceFlag&) = delete;
    OnceFlag& operator=(const OnceFlag&) = delete;

    [[nodiscard]] bool initialized() const noexcept { return initialized_; }
    [[nodiscard]] bool running() const noexcept { return running_; }

    [[nodiscard]] bool claim() noexcept {
        if (initialized_ || running_) {
            return false;
        }
        running_ = true;
        return true;
    }

    class Awaitable {
    public:
        explicit Awaitable(OnceFlag& once) noexcept : once_(once) {}
        Awaitable(const Awaitable&) = delete;
        Awaitable& operator=(const Awaitable&) = delete;
        [[nodiscard]] bool await_ready() const noexcept { return once_.initialized_; }

        template <typename Promise>
            requires PromiseWithWaker<Promise>
        void await_suspend(std::coroutine_handle<Promise> h) noexcept {
            node_.waker = h.promise().waker();
            once_.waiters_.push_back(node_);
        }
        void await_resume() const noexcept {}
        ~Awaitable() {
            if (node_.linked) {
                once_.waiters_.erase(node_);
            }
        }

    private:
        OnceFlag& once_;
        detail::WaitNode node_{};
    };

    [[nodiscard]] auto wait() -> task<void>;

    void complete() noexcept {
        assert(running_ && !initialized_);
        running_ = false;
        initialized_ = true;
        waiters_.wake_all();
    }

    void abort() noexcept {
        assert(running_ && !initialized_);
        running_ = false;
        // Only the abandoned attempt's waiters are released. They re-evaluate
        // state and one of them may become the next initializer.
        waiters_.wake_all();
    }

private:
    bool initialized_ = false;
    bool running_ = false;
    detail::WaitQueue waiters_{};
};

inline auto OnceFlag::wait() -> task<void> {
    Awaitable await{*this};
    co_await await;
    co_return {};
}

} // namespace muxio::sync
