#pragma once

#include <algorithm>
#include <atomic>
#include <concepts>
#include <coroutine>
#include <expected>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

#include <muxio/core/budget.hpp>
#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/sync/wait_queue.hpp>

namespace muxio::sync {

class CancellationSource;
class CancellationToken;

namespace detail {

using CancellationNode = muxio::detail::CancellationNode;

/// Shared cancellation flag plus the waiter set observed by tokens. A child
/// state is cancelled when its parent cancels, but never the other way around.
class CancellationState {
public:
    CancellationState() noexcept = default;
    CancellationState(const CancellationState&) = delete;
    CancellationState& operator=(const CancellationState&) = delete;

    [[nodiscard]] bool is_cancelled() const noexcept {
        std::lock_guard lock{mutex_};
        return cancelled_;
    }

    void cancel() noexcept {
        WaitQueue snapshot;
        std::vector<std::shared_ptr<CancellationState>> children;
        {
            std::lock_guard lock{mutex_};
            if (cancelled_) {
                return;
            }
            cancelled_ = true;
            snapshot.take_all(waiters_);
            children.reserve(children_.size());
            for (auto& weak : children_) {
                if (auto child = weak.lock()) {
                    children.push_back(std::move(child));
                }
            }
            children_.clear();
        }
        wake_snapshot(snapshot);
        for (auto& child : children) {
            child->cancel();
        }
    }

    /// Cancels a freshly derived child when the parent is already cancelled.
    [[nodiscard]] bool attach_child(
        const std::shared_ptr<CancellationState>& child) noexcept {
        std::lock_guard lock{mutex_};
        if (cancelled_) {
            return false;
        }
        // Derived tokens are usually short-lived; prune dead links so a parent
        // that outlives many children does not accumulate weak references.
        children_.erase(
            std::remove_if(children_.begin(), children_.end(),
                           [](const std::weak_ptr<CancellationState>& weak) {
                               return weak.expired();
                           }),
            children_.end());
        children_.push_back(child);
        return true;
    }

    [[nodiscard]] bool register_waiter(WaitNode& node) noexcept {
        std::lock_guard lock{mutex_};
        if (cancelled_) {
            return false;
        }
        node.state = WaitState::waiting;
        waiters_.push_back(node);
        return true;
    }

    void remove_waiter(WaitNode& node) noexcept {
        std::lock_guard lock{mutex_};
        WaitQueue::erase(node);
        if (node.state == WaitState::waiting) {
            node.state = WaitState::cancelled;
        }
    }

private:
    void wake_snapshot(WaitQueue& snapshot) noexcept {
        for (;;) {
            WakeBatch batch;
            bool done = false;
            {
                std::lock_guard lock{mutex_};
                while (!snapshot.empty() && !batch.full()) {
                    auto& node = snapshot.front();
                    node.state = WaitState::granted;
                    batch.push(node);
                    snapshot.pop_front();
                }
                done = snapshot.empty();
            }
            batch.wake_all();
            if (done) {
                return;
            }
        }
    }

    mutable std::mutex mutex_{};
    bool cancelled_ = false;
    WaitQueue waiters_{};
    std::vector<std::weak_ptr<CancellationState>> children_{};
};

/// Awaitable form of `token.cancelled()`. Registration lives on both sides: the
/// token's waiter set delivers cancellation, while the coroutine's own
/// CancellationState rolls the waiter back when the task is cancelled first.
class CancelledAwaitable {
public:
    explicit CancelledAwaitable(
        std::shared_ptr<CancellationState> state) noexcept
        : state_(std::move(state)) {
        cancellation_.ctx = this;
        cancellation_.fn = [](CancellationNode* node) noexcept {
            auto* self = static_cast<CancelledAwaitable*>(node->ctx);
            const Waker wake = self->node_.waker;
            self->task_cancelled_ = true;
            if (self->state_) {
                self->state_->remove_waiter(self->node_);
            }
            self->node_.wait_for_registration();
            self->node_.wait_for_wake();
            wake.wake();
        };
    }

    CancelledAwaitable(const CancelledAwaitable&) = delete;
    CancelledAwaitable& operator=(const CancelledAwaitable&) = delete;

    ~CancelledAwaitable() {
        (void)cancellation_.disarm();
        if (state_) {
            state_->remove_waiter(node_);
        }
        node_.wait_for_registration();
        node_.wait_for_wake();
    }

    [[nodiscard]] bool await_ready() const noexcept {
        if (!state_ || !state_->is_cancelled()) {
            return !state_;
        }
        // A cancelled token is always ready; still bound a loop that polls it
        // without ever reaching a real suspension point.
        return muxio::detail::poll_budget_consume();
    }

    template <typename Promise>
        requires PromiseWithWaker<Promise> && PromiseWithCancellation<Promise>
    bool await_suspend(std::coroutine_handle<Promise> handle) noexcept {
        node_.waker = handle.promise().waker();
        node_.state = WaitState::registering;
        node_.registration_in_flight.store(true, std::memory_order_relaxed);
        if (!state_->register_waiter(node_)) {
            // Cancellation won before registration; await_resume reports the
            // already-satisfied wait without suspending.
            node_.registration_in_flight.store(false, std::memory_order_release);
            if (!muxio::detail::poll_budget_consume()) {
                handle.promise().waker().wake();
                return true;
            }
            return false;
        }
        if (!handle.promise().cancellation_root().arm(cancellation_)) {
            task_cancelled_ = true;
            state_->remove_waiter(node_);
            node_.registration_in_flight.store(false, std::memory_order_release);
            return false;
        }
        node_.registration_in_flight.store(false, std::memory_order_release);
        return true;
    }

    [[nodiscard]] status<error_code> await_resume() noexcept {
        (void)cancellation_.disarm();
        if (state_) {
            state_->remove_waiter(node_);
        }
        node_.wait_for_registration();
        node_.wait_for_wake();
        if (!state_) {
            return fail(std::errc::operation_not_permitted);
        }
        if (task_cancelled_ ||
            (cancellation_.owner != nullptr &&
             cancellation_.owner->pending())) {
            return fail(std::errc::operation_canceled);
        }
        if (state_->is_cancelled()) {
            return {};
        }
        return fail(std::errc::state_not_recoverable);
    }

private:
    std::shared_ptr<CancellationState> state_;
    WaitNode node_{};
    CancellationNode cancellation_{};
    bool task_cancelled_ = false;
};

} // namespace detail

/// Copyable observation handle. Cancellation is level-triggered: once the
/// source or any ancestor cancels, every later wait and query observes it.
class [[nodiscard]] CancellationToken {
public:
    CancellationToken() noexcept = default;
    explicit CancellationToken(
        std::shared_ptr<detail::CancellationState> state) noexcept
        : state_(std::move(state)) {}

    [[nodiscard]] bool valid() const noexcept {
        return static_cast<bool>(state_);
    }

    [[nodiscard]] bool is_cancelled() const noexcept {
        return state_ != nullptr && state_->is_cancelled();
    }

    /// Suspends until this token is cancelled. Completes successfully on
    /// cancellation; reports `operation_canceled` when the awaiting task is
    /// cancelled first, and `operation_not_permitted` for an empty token.
    [[nodiscard]] auto cancelled() const noexcept -> detail::CancelledAwaitable {
        return detail::CancelledAwaitable{state_};
    }

    /// Creates an independent child source that is cancelled by this token but
    /// does not cancel it. Returns an invalid source for an empty token.
    [[nodiscard]] CancellationSource child() const noexcept;

private:
    friend class CancellationSource;

    std::shared_ptr<detail::CancellationState> state_{};
};

/// Owning cancellation control. Copies share one state; `child()` derives a
/// downstream source for hierarchical shutdown.
class [[nodiscard]] CancellationSource {
public:
    CancellationSource()
        : state_(std::make_shared<detail::CancellationState>()) {}
    CancellationSource(const CancellationSource&) = default;
    CancellationSource& operator=(const CancellationSource&) = default;
    CancellationSource(CancellationSource&&) noexcept = default;
    CancellationSource& operator=(CancellationSource&&) noexcept = default;

    [[nodiscard]] bool valid() const noexcept {
        return static_cast<bool>(state_);
    }

    [[nodiscard]] bool is_cancelled() const noexcept {
        return state_ != nullptr && state_->is_cancelled();
    }

    void cancel() noexcept {
        if (state_) {
            state_->cancel();
        }
    }

    [[nodiscard]] CancellationToken token() const noexcept {
        return CancellationToken{state_};
    }

    [[nodiscard]] CancellationSource child() const {
        if (!state_) {
            return CancellationSource{nullptr_tag};
        }
        auto child = std::make_shared<detail::CancellationState>();
        if (!state_->attach_child(child)) {
            child->cancel();
        }
        return CancellationSource{std::move(child)};
    }

private:
    friend class CancellationToken;

    struct nullptr_tag_t {};
    static inline constexpr nullptr_tag_t nullptr_tag{};

    explicit CancellationSource(nullptr_tag_t) noexcept {}

    explicit CancellationSource(
        std::shared_ptr<detail::CancellationState> state) noexcept
        : state_(std::move(state)) {}

    std::shared_ptr<detail::CancellationState> state_{};
};

inline CancellationSource CancellationToken::child() const noexcept {
    if (!state_) {
        return CancellationSource{CancellationSource::nullptr_tag};
    }
    auto child = std::make_shared<detail::CancellationState>();
    if (!state_->attach_child(child)) {
        child->cancel();
    }
    return CancellationSource{std::move(child)};
}

} // namespace muxio::sync
