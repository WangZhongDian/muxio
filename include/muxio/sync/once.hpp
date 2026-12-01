#pragma once

#include <cassert>
#include <cstdint>
#include <mutex>

#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/sync/wait_queue.hpp>

namespace muxio::sync {

/// One-shot asynchronous initialization coordination. The caller for which
/// claim() returns true must eventually complete() or abort() its attempt.
/// Cancellation of a waiter only unregisters that waiter, not the initializer.
class OnceFlag {
public:
    OnceFlag() noexcept = default;
    OnceFlag(const OnceFlag&) = delete;
    OnceFlag& operator=(const OnceFlag&) = delete;

    [[nodiscard]] bool initialized() const noexcept {
        std::lock_guard lock{mutex_};
        return initialized_;
    }
    [[nodiscard]] bool running() const noexcept {
        std::lock_guard lock{mutex_};
        return running_;
    }

    [[nodiscard]] bool claim() noexcept {
        std::lock_guard lock{mutex_};
        if (initialized_ || running_) {
            return false;
        }
        running_ = true;
        return true;
    }

    class Awaitable : public detail::WaitAwaitableBase<Awaitable, OnceFlag> {
    public:
        explicit Awaitable(OnceFlag& once) noexcept : Base(once, &OnceFlag::cancel_waiter) {}
        Awaitable(const Awaitable&) = delete;
        Awaitable& operator=(const Awaitable&) = delete;

        [[nodiscard]] bool try_acquire() noexcept {
            std::lock_guard lock{owner_.mutex_};
            observed_generation_ = owner_.generation_;
            if (!owner_.initialized_ && owner_.running_) {
                return false;
            }
            node_.state = detail::WaitState::acquired;
            return true;
        }

        [[nodiscard]] bool begin_registration() noexcept {
            std::lock_guard lock{owner_.mutex_};
            assert(node_.state == detail::WaitState::idle ||
                   node_.state == detail::WaitState::acquired);
            if (node_.state == detail::WaitState::idle) {
                node_.state = detail::WaitState::registering;
            }
            return true;
        }

        [[nodiscard]] bool enqueue_or_acquire() noexcept {
            std::lock_guard lock{owner_.mutex_};
            if (node_.state == detail::WaitState::cancelled) {
                return false;
            }
            // The fast-path authorization survived cancellation registration;
            // do not acquire or account for the same resource a second time.
            if (node_.state == detail::WaitState::acquired) {
                return true;
            }
            assert(node_.state == detail::WaitState::registering);
            if (owner_.initialized_ || !owner_.running_ ||
                observed_generation_ != owner_.generation_) {
                node_.state = detail::WaitState::acquired;
                return true;
            }
            owner_.waiters_.push_back(node_);
            node_.state = detail::WaitState::waiting;
            return false;
        }

        [[nodiscard]] bool complete() noexcept {
            std::lock_guard lock{owner_.mutex_};
            if (node_.state != detail::WaitState::acquired &&
                node_.state != detail::WaitState::granted) {
                return false;
            }
            node_.state = detail::WaitState::completed;
            return true;
        }

    private:
        using Base = detail::WaitAwaitableBase<Awaitable, OnceFlag>;
        using Base::node_;
        using Base::owner_;
        std::uint64_t observed_generation_ = 0;
    };

    /// Wait for the current attempt to finish, successfully or by aborting.
    /// Returns immediately when no attempt is running; callers must recheck.
    [[nodiscard]] auto wait() -> task<status<error_code>>;

    void complete() noexcept {
        detail::WaitQueue snapshot;
        {
            std::lock_guard lock{mutex_};
            assert(running_ && !initialized_);
            running_ = false;
            initialized_ = true;
            ++generation_;
            snapshot.take_all(waiters_);
        }
        wake_snapshot(snapshot);
    }

    void abort() noexcept {
        detail::WaitQueue snapshot;
        {
            std::lock_guard lock{mutex_};
            assert(running_ && !initialized_);
            running_ = false;
            ++generation_;
            snapshot.take_all(waiters_);
        }
        // Only this attempt's snapshot is selected. A waiter for a concurrent
        // retry cannot be swept into a later batch of this notification.
        wake_snapshot(snapshot);
    }

private:
    friend class Awaitable;

    void wake_snapshot(detail::WaitQueue& snapshot) noexcept {
        for (;;) {
            detail::WakeBatch wakes;
            bool done;
            {
                std::lock_guard lock{mutex_};
                while (!snapshot.empty() && !wakes.full()) {
                    auto& node = snapshot.front();
                    assert(node.state == detail::WaitState::waiting);
                    node.state = detail::WaitState::granted;
                    wakes.push(node);
                    snapshot.pop_front();
                }
                done = snapshot.empty();
            }
            wakes.wake_all();
            if (done) {
                return;
            }
        }
    }

    static void cancel_waiter(OnceFlag& once, detail::WaitNode& node) noexcept {
        std::lock_guard lock{once.mutex_};
        const auto state = node.state;
        if (state == detail::WaitState::completed ||
            state == detail::WaitState::idle ||
            state == detail::WaitState::cancelled) {
            return;
        }
        node.state = detail::WaitState::cancelled;
        detail::WaitQueue::erase(node);
    }

    mutable std::mutex mutex_{};
    bool initialized_ = false;
    bool running_ = false;
    std::uint64_t generation_ = 0;
    detail::WaitQueue waiters_{};
};

inline auto OnceFlag::wait() -> task<status<error_code>> {
    Awaitable await{*this};
    auto observed = co_await await;
    if (!observed) {
        co_return fail(std::move(observed).error());
    }
    co_return status<error_code>{};
}

} // namespace muxio::sync
