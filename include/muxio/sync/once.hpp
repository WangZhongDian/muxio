#pragma once

#include <cassert>
#include <expected>
#include <utility>

#include <muxio/core/error.hpp>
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

    [[nodiscard]] auto wait() noexcept {
        return detail::WaitAwaitable<OnceFlag>{*this};
    }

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
    friend class detail::WaitAwaitable<OnceFlag>;

    bool try_acquire(detail::WaitNode&) noexcept { return initialized_; }
    void enqueue(detail::WaitNode& node) noexcept { waiters_.push_back(node); }
    void cancel(detail::WaitNode& node) noexcept { waiters_.erase(node); }

    bool initialized_ = false;
    bool running_ = false;
    detail::WaitQueue waiters_{};
};

} // namespace muxio::sync
