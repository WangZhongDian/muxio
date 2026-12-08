#pragma once

#include <atomic>
#include <cassert>
#include <concepts>
#include <coroutine>
#include <cstddef>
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

namespace broadcast {

template <CopyableChannelValue T>
class Sender;

template <CopyableChannelValue T>
class Receiver;

template <CopyableChannelValue T>
struct Pair {
    Sender<T> sender;
    Receiver<T> receiver;
};

} // namespace broadcast

template <CopyableChannelValue T>
[[nodiscard]] auto make_broadcast(std::size_t capacity) noexcept
    -> std::expected<broadcast::Pair<T>, std::error_code>;

} // namespace muxio::channel

namespace muxio::channel::broadcast::detail {

/// Bounded ring of sequence-numbered values. A sender never blocks: writing
/// past capacity advances the oldest sequence, and every receiver still behind
/// it observes `channel_errc::lagged` on its next receive.
template <CopyableChannelValue T>
class State {
public:
    using WaitNode = sync::detail::WaitNode;
    using WaitQueue = sync::detail::WaitQueue;
    using WaitState = sync::detail::WaitState;

    struct Slot {
        alignas(T) unsigned char storage[sizeof(T)];
        bool engaged = false;

        [[nodiscard]] T* ptr() noexcept {
            return std::launder(reinterpret_cast<T*>(storage));
        }
    };

    explicit State(std::size_t capacity)
        : capacity_(capacity),
          slots_(new (std::nothrow) Slot[capacity]{}) {}
    State(const State&) = delete;
    State& operator=(const State&) = delete;

    [[nodiscard]] bool initialized() const noexcept {
        return static_cast<bool>(slots_);
    }

    ~State() {
        if (!slots_) {
            return;
        }
        for (std::uint64_t sequence = head_; sequence != tail_; ++sequence) {
            Slot& slot = slots_[sequence % capacity_];
            if (slot.engaged) {
                slot.ptr()->~T();
            }
        }
    }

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
            if (sender_count_ == 0 || receiver_count_ == 0) {
                return std::unexpected<error_code>{
                    make_error_code(channel_errc::closed)};
            }
            if (tail_ - head_ == capacity_) {
                Slot& oldest = slots_[head_ % capacity_];
                if (oldest.engaged) {
                    oldest.ptr()->~T();
                    oldest.engaged = false;
                }
                ++head_;
            }
            Slot& slot = slots_[tail_ % capacity_];
            new (static_cast<void*>(slot.ptr())) T{std::forward<U>(value)};
            slot.engaged = true;
            ++tail_;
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

    [[nodiscard]] std::uint64_t subscribe_receiver() noexcept {
        std::lock_guard lock{mutex_};
        ++receiver_count_;
        return tail_;
    }

    void retain_receiver() noexcept {
        std::lock_guard lock{mutex_};
        ++receiver_count_;
    }

    void close_receiver() noexcept {
        std::lock_guard lock{mutex_};
        if (receiver_count_ == 0) {
            return;
        }
        --receiver_count_;
        if (receiver_count_ != 0) {
            return;
        }
        // No consumer can observe these values anymore. Keep sequence numbers
        // monotonic for any future subscriber and release the payloads early.
        for (std::uint64_t sequence = head_; sequence != tail_; ++sequence) {
            Slot& slot = slots_[sequence % capacity_];
            if (slot.engaged) {
                slot.ptr()->~T();
                slot.engaged = false;
            }
        }
        head_ = tail_;
    }

    /// Returns true when the caller must suspend.
    [[nodiscard]] bool begin_receive(WaitNode& node,
                                     std::uint64_t next) noexcept {
        std::lock_guard lock{mutex_};
        if (next < head_ || next < tail_ || closed_) {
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

    [[nodiscard]] std::expected<T, std::error_code> take(
        std::atomic<std::uint64_t>& next) noexcept {
        std::optional<T> value;
        {
            std::lock_guard lock{mutex_};
            std::uint64_t sequence = next.load(std::memory_order_relaxed);
            if (sequence < head_) {
                // Skip every overwritten message and report the loss once; the
                // following receive continues from the oldest retained value.
                next.store(head_, std::memory_order_relaxed);
                return std::unexpected<error_code>{
                    make_error_code(channel_errc::lagged)};
            }
            if (sequence < tail_) {
                Slot& slot = slots_[sequence % capacity_];
                assert(slot.engaged);
                value.emplace(*slot.ptr());
                next.store(sequence + 1, std::memory_order_relaxed);
            } else if (closed_) {
                return std::unexpected<error_code>{
                    make_error_code(channel_errc::closed)};
            } else {
                return std::unexpected<error_code>{
                    std::make_error_code(
                        std::errc::resource_unavailable_try_again)};
            }
        }
        return std::move(*value);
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

    std::mutex mutex_{};
    std::atomic<std::size_t> refs_{2};
    const std::size_t capacity_;
    std::unique_ptr<Slot[]> slots_;
    std::uint64_t head_ = 0;
    std::uint64_t tail_ = 0;
    std::size_t sender_count_ = 1;
    std::size_t receiver_count_ = 1;
    bool closed_ = false;
    WaitQueue waiters_{};
};

template <CopyableChannelValue T>
class RecvAwaitable {
public:
    RecvAwaitable(State<T>* state,
                  std::shared_ptr<std::atomic<std::uint64_t>> next)
        : state_(state), next_(std::move(next)) {
        if (state_ != nullptr) {
            state_->retain();
        }
        cancellation_.ctx = this;
        cancellation_.fn = [](muxio::detail::CancellationNode* node) noexcept {
            auto* self = static_cast<RecvAwaitable*>(node->ctx);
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

    RecvAwaitable(const RecvAwaitable&) = delete;
    RecvAwaitable& operator=(const RecvAwaitable&) = delete;

    ~RecvAwaitable() {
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
        const bool suspend = state_->begin_receive(
            node_, next_->load(std::memory_order_relaxed));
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

    [[nodiscard]] std::expected<T, std::error_code> await_resume() noexcept {
        (void)cancellation_.disarm();
        if (state_ != nullptr) {
            state_->remove_waiter(node_);
        }
        node_.wait_for_registration();
        node_.wait_for_wake();
        if (state_ == nullptr) {
            return std::unexpected<error_code>{
                std::make_error_code(std::errc::operation_not_permitted)};
        }
        if (task_cancelled_ ||
            (cancellation_.owner != nullptr &&
             cancellation_.owner->pending())) {
            return std::unexpected<error_code>{
                std::make_error_code(std::errc::operation_canceled)};
        }
        return state_->take(*next_);
    }

private:
    State<T>* state_ = nullptr;
    std::shared_ptr<std::atomic<std::uint64_t>> next_;
    sync::detail::WaitNode node_{};
    muxio::detail::CancellationNode cancellation_{};
    bool task_cancelled_ = false;
};

} // namespace muxio::channel::broadcast::detail

namespace muxio::channel::broadcast {

template <CopyableChannelValue T>
class Receiver {
public:
    using State = detail::State<T>;

    Receiver() noexcept = default;
    Receiver(Receiver&& other) noexcept
        : state_(std::exchange(other.state_, nullptr)),
          next_(std::move(other.next_)) {}
    Receiver& operator=(Receiver&& other) noexcept {
        if (this != &other) {
            reset();
            state_ = std::exchange(other.state_, nullptr);
            next_ = std::move(other.next_);
        }
        return *this;
    }
    Receiver(const Receiver&) = delete;
    Receiver& operator=(const Receiver&) = delete;
    ~Receiver() { reset(); }

    [[nodiscard]] auto recv() noexcept -> detail::RecvAwaitable<T> {
        return detail::RecvAwaitable<T>{state_, next_};
    }

    [[nodiscard]] std::expected<T, std::error_code> try_recv() noexcept {
        if (state_ == nullptr) {
            return std::unexpected<error_code>{
                std::make_error_code(std::errc::operation_not_permitted)};
        }
        return state_->take(*next_);
    }

    /// Independent receiver that observes the same future sequence.
    [[nodiscard]] std::expected<Receiver, std::error_code> clone() const {
        if (state_ == nullptr) {
            return std::unexpected<error_code>{
                std::make_error_code(std::errc::operation_not_permitted)};
        }
        state_->retain_receiver();
        state_->retain();
        Receiver copy;
        copy.state_ = state_;
        copy.next_ = std::make_shared<std::atomic<std::uint64_t>>(
            next_->load(std::memory_order_relaxed));
        return copy;
    }

private:
    template <CopyableChannelValue U>
    friend auto ::muxio::channel::make_broadcast(std::size_t) noexcept
        -> std::expected<broadcast::Pair<U>, std::error_code>;

    template <CopyableChannelValue U>
    friend class Sender;

    void reset() noexcept {
        if (state_ != nullptr) {
            state_->close_receiver();
            std::exchange(state_, nullptr)->release();
        }
        next_.reset();
    }

    State* state_ = nullptr;
    std::shared_ptr<std::atomic<std::uint64_t>> next_;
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

    /// New receiver that only observes messages sent after this call.
    [[nodiscard]] std::expected<Receiver<T>, std::error_code> subscribe() noexcept {
        if (state_ == nullptr || !open_) {
            return std::unexpected<error_code>{
                std::make_error_code(std::errc::operation_not_permitted)};
        }
        const std::uint64_t next = state_->subscribe_receiver();
        state_->retain();
        Receiver<T> receiver;
        receiver.state_ = state_;
        receiver.next_ =
            std::make_shared<std::atomic<std::uint64_t>>(next);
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
    friend auto ::muxio::channel::make_broadcast(std::size_t) noexcept
        -> std::expected<broadcast::Pair<U>, std::error_code>;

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

} // namespace muxio::channel::broadcast

namespace muxio::channel {

template <CopyableChannelValue T>
[[nodiscard]] auto make_broadcast(std::size_t capacity) noexcept
    -> std::expected<broadcast::Pair<T>, std::error_code> {
    if (capacity == 0) {
        return std::unexpected<error_code>{
            std::make_error_code(std::errc::invalid_argument)};
    }
    using State = broadcast::detail::State<T>;
    auto* state = new (std::nothrow) State{capacity};
    if (state == nullptr) {
        return std::unexpected<error_code>{
            std::make_error_code(std::errc::not_enough_memory)};
    }
    if (!state->initialized()) {
        delete state;
        return std::unexpected<error_code>{
            std::make_error_code(std::errc::not_enough_memory)};
    }
    broadcast::Receiver<T> receiver;
    receiver.state_ = state;
    receiver.next_ = std::make_shared<std::atomic<std::uint64_t>>(0);
    return broadcast::Pair<T>{
        broadcast::Sender<T>{state, true}, std::move(receiver)};
}

} // namespace muxio::channel
