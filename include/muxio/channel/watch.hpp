#pragma once

#include <atomic>
#include <concepts>
#include <coroutine>
#include <cstdint>
#include <expected>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <type_traits>
#include <utility>

#include <muxio/channel/error.hpp>
#include <muxio/core/budget.hpp>
#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/sync/wait_queue.hpp>

namespace muxio::channel {

namespace watch {

template <CopyableChannelValue T>
class Sender;

template <CopyableChannelValue T>
class Receiver;

template <CopyableChannelValue T>
struct Pair {
    Sender<T> sender;
    Receiver<T> receiver;
};

} // namespace watch

template <CopyableChannelValue T>
[[nodiscard]] auto make_watch(T initial) noexcept
    -> std::expected<watch::Pair<T>, std::error_code>;

} // namespace muxio::channel

namespace muxio::channel::watch::detail {

/// Latest-value state. Every receiver tracks its own observed version, so a
/// slow receiver simply misses intermediate updates instead of blocking senders.
template <CopyableChannelValue T>
class State {
public:
    using WaitNode = sync::detail::WaitNode;
    using WaitQueue = sync::detail::WaitQueue;
    using WakeTicket = sync::detail::WakeTicket;
    using WaitState = sync::detail::WaitState;

    explicit State(T initial) { value_.emplace(std::move(initial)); }
    State(const State&) = delete;
    State& operator=(const State&) = delete;

    void retain() noexcept { refs_.fetch_add(1, std::memory_order_relaxed); }
    void release() noexcept {
        if (refs_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            delete this;
        }
    }

    template <typename U>
        requires std::constructible_from<T, U>
    [[nodiscard]] std::expected<void, std::error_code> send(U&& value) {
        WaitQueue snapshot;
        {
            std::lock_guard lock{mutex_};
            if (sender_count_ == 0) {
                return std::unexpected<error_code>{
                    make_error_code(channel_errc::closed)};
            }
            if (receiver_count_ == 0) {
                return std::unexpected<error_code>{
                    make_error_code(channel_errc::closed)};
            }
            value_.emplace(std::forward<U>(value));
            ++version_;
            snapshot.take_all(waiters_);
        }
        wake_snapshot(snapshot);
        return {};
    }

    [[nodiscard]] std::expected<void, std::error_code> clone_sender() noexcept {
        std::lock_guard lock{mutex_};
        if (sender_count_ == 0) {
            return std::unexpected<error_code>{
                make_error_code(channel_errc::closed)};
        }
        ++sender_count_;
        return {};
    }

    void close_sender() noexcept {
        WaitQueue snapshot;
        {
            std::lock_guard lock{mutex_};
            if (sender_count_ == 0) {
                return;
            }
            --sender_count_;
            if (sender_count_ != 0) {
                return;
            }
            closed_ = true;
            snapshot.take_all(waiters_);
        }
        wake_snapshot(snapshot);
    }

    void close_receiver() noexcept {
        std::lock_guard lock{mutex_};
        if (receiver_count_ != 0) {
            --receiver_count_;
        }
    }

    [[nodiscard]] std::uint64_t subscribe_version() noexcept {
        std::lock_guard lock{mutex_};
        ++receiver_count_;
        return version_;
    }

    [[nodiscard]] bool has_changed(std::uint64_t seen) const noexcept {
        std::lock_guard lock{mutex_};
        return version_ != seen;
    }

    [[nodiscard]] std::expected<T, std::error_code> borrow(
        std::atomic<std::uint64_t>* seen, bool update) const {
        std::lock_guard lock{mutex_};
        if (receiver_count_ == 0) {
            return std::unexpected<error_code>{
                make_error_code(channel_errc::closed)};
        }
        T copy{*value_};
        if (update && seen != nullptr) {
            seen->store(version_, std::memory_order_relaxed);
        }
        return copy;
    }

    /// Returns true when the caller must suspend. The wait node is only linked
    /// in the not-ready case.
    [[nodiscard]] bool begin_changed(WaitNode& node,
                                     std::uint64_t start_version) noexcept {
        std::lock_guard lock{mutex_};
        if (version_ != start_version || closed_) {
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

    /// True when the wait completed because the value changed after its own
    /// start version. Every waiter that saw the update succeeds independently.
    [[nodiscard]] bool take_change(
        std::uint64_t start_version,
        std::atomic<std::uint64_t>* seen) const noexcept {
        std::lock_guard lock{mutex_};
        if (version_ != start_version) {
            if (seen != nullptr) {
                seen->store(version_, std::memory_order_relaxed);
            }
            return true;
        }
        return false;
    }

    [[nodiscard]] bool closed() const noexcept {
        std::lock_guard lock{mutex_};
        return closed_;
    }

private:
    void wake_snapshot(WaitQueue& snapshot) noexcept {
        for (;;) {
            sync::detail::WakeBatch batch;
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
    std::atomic<std::size_t> refs_{2};
    std::optional<T> value_{};
    std::uint64_t version_ = 0;
    std::size_t sender_count_ = 1;
    std::size_t receiver_count_ = 1;
    bool closed_ = false;
    WaitQueue waiters_{};
};

template <CopyableChannelValue T>
class ChangedAwaitable {
public:
    ChangedAwaitable(
        State<T>* state,
        std::shared_ptr<std::atomic<std::uint64_t>> seen)
        : state_(state), seen_(std::move(seen)) {
        if (state_ != nullptr) {
            state_->retain();
        }
        start_version_ =
            seen_ != nullptr ? seen_->load(std::memory_order_relaxed) : 0;
        cancellation_.ctx = this;
        cancellation_.fn = [](muxio::detail::CancellationNode* node) noexcept {
            auto* self = static_cast<ChangedAwaitable*>(node->ctx);
            const Waker wake = self->node_.waker;
            self->task_cancelled_ = true;
            if (self->state_ != nullptr) {
                self->state_->remove_waiter(self->node_);
            }
            self->node_.wait_for_registration();
            self->node_.wait_for_wake();
            wake.wake();
        };
    }

    ChangedAwaitable(const ChangedAwaitable&) = delete;
    ChangedAwaitable& operator=(const ChangedAwaitable&) = delete;

    ~ChangedAwaitable() {
        (void)cancellation_.disarm();
        if (state_ != nullptr) {
            state_->remove_waiter(node_);
            state_->release();
        }
        node_.wait_for_registration();
        node_.wait_for_wake();
    }

    [[nodiscard]] bool await_ready() const noexcept { return false; }

    template <typename Promise>
        requires PromiseWithWaker<Promise> && PromiseWithCancellation<Promise>
    bool await_suspend(std::coroutine_handle<Promise> handle) noexcept {
        if (state_ == nullptr) {
            return false;
        }
        node_.waker = handle.promise().waker();
        node_.state = sync::detail::WaitState::registering;
        node_.registration_in_flight.store(true, std::memory_order_relaxed);
        if (!handle.promise().cancellation_root().arm(cancellation_)) {
            task_cancelled_ = true;
            node_.registration_in_flight.store(false, std::memory_order_release);
            return false;
        }
        const bool suspend = state_->begin_changed(node_, start_version_);
#if MUXIO_DIAGNOSTICS
        if (suspend) {
            handle.promise().control().diagnostics.update_wait(
                diagnostics::WaitKind::channel, reinterpret_cast<std::uintptr_t>(state_));
        }
#endif
        node_.registration_in_flight.store(false, std::memory_order_release);
        if (!suspend && !muxio::detail::poll_budget_consume()) {
            handle.promise().waker().wake();
            return true;
        }
        return suspend;
    }

    [[nodiscard]] status<error_code> await_resume() noexcept {
        (void)cancellation_.disarm();
        if (state_ != nullptr) {
            state_->remove_waiter(node_);
        }
        node_.wait_for_registration();
        node_.wait_for_wake();
        if (state_ == nullptr) {
            return fail(std::errc::operation_not_permitted);
        }
        if (task_cancelled_ ||
            (cancellation_.owner != nullptr &&
             cancellation_.owner->pending())) {
            return fail(std::errc::operation_canceled);
        }
        if (state_->take_change(start_version_, seen_.get())) {
            return {};
        }
        if (state_->closed()) {
            return fail(make_error_code(channel_errc::closed));
        }
        return fail(std::errc::state_not_recoverable);
    }

private:
    State<T>* state_ = nullptr;
    std::shared_ptr<std::atomic<std::uint64_t>> seen_;
    sync::detail::WaitNode node_{};
    muxio::detail::CancellationNode cancellation_{};
    std::uint64_t start_version_ = 0;
    bool task_cancelled_ = false;
};

} // namespace muxio::channel::watch::detail

namespace muxio::channel::watch {

template <CopyableChannelValue T>
class Receiver {
public:
    using State = detail::State<T>;

    Receiver() noexcept = default;
    Receiver(Receiver&& other) noexcept
        : state_(std::exchange(other.state_, nullptr)),
          seen_(std::move(other.seen_)) {}
    Receiver& operator=(Receiver&& other) noexcept {
        if (this != &other) {
            reset();
            state_ = std::exchange(other.state_, nullptr);
            seen_ = std::move(other.seen_);
        }
        return *this;
    }
    Receiver(const Receiver&) = delete;
    Receiver& operator=(const Receiver&) = delete;
    ~Receiver() { reset(); }

    /// Current value copy. `operation_not_permitted` for a moved-from handle.
    [[nodiscard]] std::expected<T, std::error_code> borrow() const {
        if (state_ == nullptr) {
            return std::unexpected<error_code>{
                std::make_error_code(std::errc::operation_not_permitted)};
        }
        return state_->borrow(seen_.get(), false);
    }

    /// Current value copy that also marks every update so far as observed.
    [[nodiscard]] std::expected<T, std::error_code> borrow_and_update() const {
        if (state_ == nullptr) {
            return std::unexpected<error_code>{
                std::make_error_code(std::errc::operation_not_permitted)};
        }
        return state_->borrow(seen_.get(), true);
    }

    [[nodiscard]] bool has_changed() const noexcept {
        return state_ != nullptr && seen_ != nullptr &&
               state_->has_changed(
                   seen_->load(std::memory_order_relaxed));
    }

    [[nodiscard]] auto changed() noexcept -> detail::ChangedAwaitable<T> {
        return detail::ChangedAwaitable<T>{state_, seen_};
    }

    /// Independent observer starting at the current version.
    [[nodiscard]] std::expected<Receiver, std::error_code> clone() const {
        if (state_ == nullptr) {
            return std::unexpected<error_code>{
                std::make_error_code(std::errc::operation_not_permitted)};
        }
        const std::uint64_t version = state_->subscribe_version();
        state_->retain();
        Receiver copy;
        copy.state_ = state_;
        copy.seen_ =
            std::make_shared<std::atomic<std::uint64_t>>(version);
        return copy;
    }

private:
    template <CopyableChannelValue U>
    friend auto ::muxio::channel::make_watch(U) noexcept
        -> std::expected<watch::Pair<U>, std::error_code>;

    template <CopyableChannelValue U>
    friend class Sender;

    void reset() noexcept {
        if (state_ != nullptr) {
            state_->close_receiver();
            std::exchange(state_, nullptr)->release();
        }
        seen_.reset();
    }

    State* state_ = nullptr;
    std::shared_ptr<std::atomic<std::uint64_t>> seen_;
};

template <CopyableChannelValue T>
class Sender {
public:
    using State = detail::State<T>;

    Sender() noexcept = default;
    Sender(Sender&& other) noexcept
        : state_(std::exchange(other.state_, nullptr)),
          open_(std::exchange(other.open_, false)) {}
    Sender& operator=(Sender&& other) noexcept {
        if (this != &other) {
            reset();
            state_ = std::exchange(other.state_, nullptr);
            open_ = std::exchange(other.open_, false);
        }
        return *this;
    }
    Sender(const Sender&) = delete;
    Sender& operator=(const Sender&) = delete;
    ~Sender() { reset(); }

    template <typename U>
        requires std::constructible_from<T, U>
    [[nodiscard]] std::expected<void, std::error_code> send(U&& value) noexcept {
        if (state_ == nullptr || !open_) {
            return std::unexpected<error_code>{
                std::make_error_code(std::errc::operation_not_permitted)};
        }
        return state_->send(std::forward<U>(value));
    }

    [[nodiscard]] std::expected<Sender, std::error_code> clone() noexcept {
        if (state_ == nullptr || !open_) {
            return std::unexpected<error_code>{
                std::make_error_code(std::errc::operation_not_permitted)};
        }
        auto cloned = state_->clone_sender();
        if (!cloned) {
            return std::unexpected<error_code>{cloned.error()};
        }
        state_->retain();
        return Sender{state_, true};
    }

    /// New receiver that only observes updates sent after this call.
    [[nodiscard]] std::expected<Receiver<T>, std::error_code> subscribe() noexcept {
        if (state_ == nullptr || !open_) {
            return std::unexpected<error_code>{
                std::make_error_code(std::errc::operation_not_permitted)};
        }
        const std::uint64_t version = state_->subscribe_version();
        state_->retain();
        Receiver<T> receiver;
        receiver.state_ = state_;
        receiver.seen_ =
            std::make_shared<std::atomic<std::uint64_t>>(version);
        return receiver;
    }

    [[nodiscard]] std::expected<void, std::error_code> close() noexcept {
        if (state_ == nullptr) {
            return std::unexpected<error_code>{
                std::make_error_code(std::errc::operation_not_permitted)};
        }
        if (!open_) {
            return {};
        }
        open_ = false;
        state_->close_sender();
        return {};
    }

private:
    template <CopyableChannelValue U>
    friend auto ::muxio::channel::make_watch(U) noexcept
        -> std::expected<watch::Pair<U>, std::error_code>;

    explicit Sender(State* state, bool open) noexcept
        : state_(state), open_(open) {}

    void reset() noexcept {
        if (state_ != nullptr) {
            if (open_) {
                state_->close_sender();
            }
            std::exchange(state_, nullptr)->release();
            open_ = false;
        }
    }

    State* state_ = nullptr;
    bool open_ = false;
};

} // namespace muxio::channel::watch

namespace muxio::channel {

template <CopyableChannelValue T>
[[nodiscard]] auto make_watch(T initial) noexcept
    -> std::expected<watch::Pair<T>, std::error_code> {
    using State = watch::detail::State<T>;
    auto* state = new (std::nothrow) State{std::move(initial)};
    if (state == nullptr) {
        return std::unexpected<error_code>{
            std::make_error_code(std::errc::not_enough_memory)};
    }
    auto seen = std::make_shared<std::atomic<std::uint64_t>>(0);
    watch::Receiver<T> receiver;
    // Receiver construction is private to the factory and the sender; build
    // through a sender-independent path by befriending make_watch.
    receiver.state_ = state;
    receiver.seen_ = seen;
    return watch::Pair<T>{
        watch::Sender<T>{state, true}, std::move(receiver)};
}

} // namespace muxio::channel
