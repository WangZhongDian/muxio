#pragma once

#include <atomic>
#include <cassert>
#include <concepts>
#include <coroutine>
#include <cstddef>
#include <expected>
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

namespace unbounded_mpsc {

template <ChannelValue T>
class Sender;

template <ChannelValue T>
class Receiver;

template <ChannelValue T>
struct Pair {
    Sender<T> sender;
    Receiver<T> receiver;
};

} // namespace unbounded_mpsc

template <ChannelValue T>
[[nodiscard]] auto make_unbounded() noexcept
    -> std::expected<unbounded_mpsc::Pair<T>, std::error_code>;

} // namespace muxio::channel

namespace muxio::channel::unbounded_mpsc::detail {

template <typename T, typename U>
concept ChannelValueFrom = ChannelValue<T> && std::is_nothrow_constructible_v<T, U&&>;

/// Unbounded FIFO carried by a linked list of fixed-size chunks. Chunks are
/// allocated only when the tail fills and are returned as soon as the consumer
/// leaves them, so a drained channel keeps at most one chunk.
template <ChannelValue T>
class State {
public:
    using WaitNode = sync::detail::WaitNode;
    using WaitQueue = sync::detail::WaitQueue;
    using WakeTicket = sync::detail::WakeTicket;
    using WaitState = sync::detail::WaitState;

    enum class Completion : unsigned char {
        none,
        success,
        cancelled,
        closed,
        in_progress,
        not_permitted,
    };

    static constexpr std::size_t chunk_capacity = 64;

    struct Chunk {
        alignas(T) unsigned char storage[sizeof(T) * chunk_capacity];
        bool engaged[chunk_capacity]{};
        Chunk* next = nullptr;

        [[nodiscard]] T* slot(std::size_t index) noexcept {
            return std::launder(
                reinterpret_cast<T*>(storage + index * sizeof(T)));
        }
    };

    struct ReceiveOperation : WaitNode {
        std::optional<T> value{};
        Completion completion = Completion::none;
        bool active = false;
    };

    State() noexcept = default;
    State(const State&) = delete;
    State& operator=(const State&) = delete;

    ~State() {
        for (Chunk* chunk = head_; chunk != nullptr;) {
            Chunk* next = chunk->next;
            for (std::size_t index = 0; index < chunk_capacity; ++index) {
                if (chunk->engaged[index]) {
                    chunk->slot(index)->~T();
                }
            }
            delete chunk;
            chunk = next;
        }
    }

    void retain() noexcept { refs_.fetch_add(1, std::memory_order_relaxed); }

    void release() noexcept {
        if (refs_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            delete this;
        }
    }

    template <typename U>
        requires ChannelValueFrom<T, U>
    [[nodiscard]] std::expected<void, std::error_code> try_send_value(
        U&& value) noexcept {
        WakeTicket receiver_wake;
        {
            std::lock_guard lock{mutex_};
            if (!receiver_present_ || sender_count_ == 0) {
                return std::unexpected<error_code>{
                    make_error_code(channel_errc::closed)};
            }
            if (receiver_op_ != nullptr &&
                receiver_op_->completion == Completion::none) {
                // A waiting receiver consumes directly; never stage the value.
                ReceiveOperation& receiver = *receiver_op_;
                receiver.value.emplace(std::forward<U>(value));
                receiver.completion = Completion::success;
                receiver.active = false;
                receiver_op_ = nullptr;
                if (receiver.state == WaitState::waiting) {
                    receiver.state = WaitState::granted;
                    receiver_wake.capture(receiver);
                } else {
                    receiver.state = WaitState::acquired;
                }
            } else {
                if (!ensure_tail_locked()) {
                    return std::unexpected<error_code>{
                        std::make_error_code(std::errc::not_enough_memory)};
                }
                Chunk* chunk = tail_;
                new (static_cast<void*>(chunk->slot(tail_index_)))
                    T{std::forward<U>(value)};
                chunk->engaged[tail_index_] = true;
                ++tail_index_;
                ++count_;
            }
        }
        receiver_wake.wake();
        return {};
    }

    void try_acquire_receive(ReceiveOperation& operation) noexcept {
        std::lock_guard lock{mutex_};
        if (operation.completion != Completion::none) {
            return;
        }
        if (receiver_op_ != nullptr || direct_receive_active_) {
            operation.completion = Completion::in_progress;
            return;
        }
        if (!receiver_present_) {
            operation.completion = Completion::closed;
            return;
        }
        if (count_ != 0) {
            take_head_locked(operation);
            operation.state = WaitState::acquired;
            return;
        }
        if (sender_count_ == 0) {
            operation.completion = Completion::closed;
        }
    }

    [[nodiscard]] bool begin_receive(ReceiveOperation& operation) noexcept {
        std::lock_guard lock{mutex_};
        if (operation.completion != Completion::none) {
            return false;
        }
        if (receiver_op_ != nullptr || direct_receive_active_) {
            operation.completion = Completion::in_progress;
            return false;
        }
        if (!receiver_present_) {
            operation.completion = Completion::closed;
            return false;
        }
        receiver_op_ = &operation;
        operation.active = true;
        operation.state = WaitState::registering;
        return true;
    }

    [[nodiscard]] bool enqueue_receive(ReceiveOperation& operation) noexcept {
        WakeTicket wake;
        bool suspend = false;
        {
            std::lock_guard lock{mutex_};
            if (operation.completion != Completion::none || !operation.active) {
                return false;
            }
            if (receiver_op_ != &operation) {
                operation.completion = Completion::in_progress;
                operation.active = false;
            } else if (!receiver_present_) {
                operation.completion = Completion::closed;
                operation.active = false;
                receiver_op_ = nullptr;
            } else if (count_ != 0) {
                take_head_locked(operation);
                operation.state = WaitState::acquired;
            } else if (sender_count_ == 0) {
                operation.completion = Completion::closed;
                operation.active = false;
                receiver_op_ = nullptr;
            } else {
                operation.state = WaitState::waiting;
                suspend = true;
            }
        }
        wake.wake();
        return suspend;
    }

    void cancel_receive(ReceiveOperation& operation) noexcept {
        std::lock_guard lock{mutex_};
        if (operation.completion != Completion::none || !operation.active) {
            return;
        }
        operation.completion = Completion::cancelled;
        operation.state = WaitState::cancelled;
        if (receiver_op_ == &operation) {
            receiver_op_ = nullptr;
        }
        operation.active = false;
    }

    void complete_receive(ReceiveOperation& operation) noexcept {
        std::lock_guard lock{mutex_};
        if (receiver_op_ == &operation) {
            receiver_op_ = nullptr;
        }
        operation.active = false;
        operation.state = WaitState::completed;
    }

    [[nodiscard]] std::expected<T, std::error_code> try_receive() noexcept {
        std::optional<std::expected<T, std::error_code>> result;
        {
            std::lock_guard lock{mutex_};
            if (receiver_op_ != nullptr || direct_receive_active_) {
                return std::unexpected<error_code>{
                    std::make_error_code(std::errc::operation_in_progress)};
            }
            if (!receiver_present_) {
                return std::unexpected<error_code>{
                    make_error_code(channel_errc::closed)};
            }
            if (count_ == 0) {
                if (sender_count_ == 0) {
                    return std::unexpected<error_code>{
                        make_error_code(channel_errc::closed)};
                }
                return std::unexpected<error_code>{
                    std::make_error_code(
                        std::errc::resource_unavailable_try_again)};
            }
            direct_receive_active_ = true;
            result.emplace(take_head_value_locked());
            direct_receive_active_ = false;
        }
        return std::move(*result);
    }

    void close_sender() noexcept {
        WakeTicket wake;
        {
            std::lock_guard lock{mutex_};
            if (sender_count_ == 0) {
                return;
            }
            --sender_count_;
            if (sender_count_ != 0) {
                return;
            }
            // Buffered values remain readable; only an idle receiver observes
            // closure immediately.
            if (count_ == 0 && receiver_op_ != nullptr &&
                receiver_op_->completion == Completion::none) {
                ReceiveOperation& receiver = *receiver_op_;
                receiver.completion = Completion::closed;
                receiver.active = false;
                receiver_op_ = nullptr;
                receiver.state = WaitState::granted;
                wake.capture(receiver);
            }
        }
        wake.wake();
    }

    void close_receiver() noexcept {
        WakeTicket wake;
        {
            std::lock_guard lock{mutex_};
            if (!receiver_present_) {
                return;
            }
            receiver_present_ = false;
            discard_all_locked();
            if (receiver_op_ != nullptr &&
                receiver_op_->completion == Completion::none) {
                ReceiveOperation& receiver = *receiver_op_;
                receiver.completion = Completion::closed;
                receiver.active = false;
                receiver_op_ = nullptr;
                receiver.state = WaitState::granted;
                wake.capture(receiver);
            }
        }
        wake.wake();
    }

    [[nodiscard]] std::expected<void, std::error_code> clone_sender() noexcept {
        std::lock_guard lock{mutex_};
        if (!receiver_present_ || sender_count_ == 0) {
            return std::unexpected<error_code>{
                make_error_code(channel_errc::closed)};
        }
        ++sender_count_;
        return {};
    }

private:
    [[nodiscard]] bool ensure_tail_locked() noexcept {
        if (tail_ == nullptr) {
            auto* chunk = new (std::nothrow) Chunk{};
            if (chunk == nullptr) {
                return false;
            }
            head_ = chunk;
            tail_ = chunk;
            head_index_ = 0;
            tail_index_ = 0;
            return true;
        }
        if (tail_index_ == chunk_capacity) {
            if (tail_->next == nullptr) {
                auto* chunk = new (std::nothrow) Chunk{};
                if (chunk == nullptr) {
                    return false;
                }
                tail_->next = chunk;
            }
            tail_ = tail_->next;
            tail_index_ = 0;
        }
        return true;
    }

    void take_head_locked(ReceiveOperation& operation) noexcept {
        assert(count_ != 0);
        operation.value.emplace(std::move(*head_->slot(head_index_)));
        operation.completion = Completion::success;
        operation.active = false;
        pop_head_locked();
    }

    [[nodiscard]] T take_head_value_locked() noexcept {
        assert(count_ != 0);
        T value{std::move(*head_->slot(head_index_))};
        pop_head_locked();
        return value;
    }

    void pop_head_locked() noexcept {
        Chunk* chunk = head_;
        chunk->slot(head_index_)->~T();
        chunk->engaged[head_index_] = false;
        ++head_index_;
        --count_;
        if (head_index_ == chunk_capacity) {
            Chunk* next = chunk->next;
            head_ = next;
            head_index_ = 0;
            delete chunk;
            if (head_ == nullptr) {
                tail_ = nullptr;
                tail_index_ = 0;
            }
            return;
        }
        if (head_ == tail_ && head_index_ == tail_index_) {
            // The chunk is drained. Keep it for reuse.
            head_index_ = 0;
            tail_index_ = 0;
        }
    }

    void discard_all_locked() noexcept {
        for (Chunk* chunk = head_; chunk != nullptr;) {
            Chunk* next = chunk->next;
            for (std::size_t index = 0; index < chunk_capacity; ++index) {
                if (chunk->engaged[index]) {
                    chunk->slot(index)->~T();
                }
            }
            delete chunk;
            chunk = next;
        }
        head_ = nullptr;
        tail_ = nullptr;
        head_index_ = 0;
        tail_index_ = 0;
        count_ = 0;
    }

    std::mutex mutex_{};
    std::atomic<std::size_t> refs_{2};
    Chunk* head_ = nullptr;
    Chunk* tail_ = nullptr;
    std::size_t head_index_ = 0;
    std::size_t tail_index_ = 0;
    std::size_t count_ = 0;
    std::size_t sender_count_ = 1;
    bool receiver_present_ = true;
    bool direct_receive_active_ = false;
    ReceiveOperation* receiver_op_ = nullptr;
};

template <ChannelValue T, typename Derived>
    requires std::is_class_v<Derived>
class Awaitable {
public:
    explicit Awaitable(State<T>* state) noexcept : state_(state) {
        if (state_ != nullptr) {
            state_->retain();
        }
    }

    Awaitable(const Awaitable&) = delete;
    Awaitable& operator=(const Awaitable&) = delete;

    ~Awaitable() {
        (void)cancellation_.disarm();
        if (state_ != nullptr) {
            state_->release();
        }
    }

    [[nodiscard]] bool await_ready() noexcept {
        derived().try_acquire();
        return false;
    }

    template <typename Promise>
        requires PromiseWithWaker<Promise>
    bool await_suspend(std::coroutine_handle<Promise> handle) noexcept {
        auto& node = derived().node();
        node.waker = handle.promise().waker();
        node.registration_in_flight.store(true, std::memory_order_relaxed);
        if (!derived().begin_registration()) {
            node.registration_in_flight.store(false, std::memory_order_release);
            return false;
        }
        if constexpr (sync::detail::WaiterCancellationPromise<Promise>) {
            cancellation_.ctx = this;
            cancellation_.fn =
                [](muxio::detail::CancellationNode* cancellation) noexcept {
                    auto* self = static_cast<Awaitable*>(cancellation->ctx);
                    const Waker wake = self->derived().node().waker;
                    self->derived().cancel();
                    self->derived().node().wait_for_registration();
                    self->derived().node().wait_for_wake();
                    wake.wake();
                };
            if (!handle.promise().cancellation_root().arm(cancellation_)) {
                derived().cancel();
                node.registration_in_flight.store(false,
                                                  std::memory_order_release);
                return false;
            }
        }
        const bool suspend = derived().enqueue_or_acquire();
#if MUXIO_DIAGNOSTICS
        if constexpr (requires { handle.promise().control().diagnostics; }) {
            if (suspend) {
                handle.promise().control().diagnostics.update_wait(
                    diagnostics::WaitKind::channel, reinterpret_cast<std::uintptr_t>(state_));
            }
        }
#endif
        node.registration_in_flight.store(false, std::memory_order_release);
        if (!suspend && !muxio::detail::poll_budget_consume()) {
            // Keep the granted operation and re-enter through the scheduler so
            // a queue that is always ready cannot starve its peers.
            handle.promise().waker().wake();
            return true;
        }
        return suspend;
    }

protected:
    void finish_wait() noexcept {
        (void)cancellation_.disarm();
        derived().node().wait_for_registration();
        derived().node().wait_for_wake();
        if (cancellation_.owner != nullptr && cancellation_.owner->pending()) {
            derived().cancel();
        }
    }

    [[nodiscard]] State<T>* state() const noexcept { return state_; }

private:
    [[nodiscard]] Derived& derived() noexcept {
        return *static_cast<Derived*>(this);
    }

    State<T>* state_ = nullptr;
    muxio::detail::CancellationNode cancellation_{};
};

} // namespace muxio::channel::unbounded_mpsc::detail

namespace muxio::channel::unbounded_mpsc {

template <ChannelValue T>
class Sender {
public:
    using State = detail::State<T>;

    class SendAwaitable {
    public:
        template <typename U>
            requires detail::ChannelValueFrom<T, U>
        SendAwaitable(State* state, bool permitted, U&& value) noexcept
            : state_(state), permitted_(permitted) {
            if (permitted_ && state_ != nullptr) {
                value_.emplace(std::forward<U>(value));
            }
        }

        SendAwaitable(const SendAwaitable&) = delete;
        SendAwaitable& operator=(const SendAwaitable&) = delete;

        [[nodiscard]] bool await_ready() const noexcept { return false; }

        template <typename Promise>
            requires PromiseWithWaker<Promise>
        bool await_suspend(std::coroutine_handle<Promise> handle) noexcept {
            if (!permitted_ || state_ == nullptr || !value_) {
                result_ = fail(std::errc::operation_not_permitted);
            } else {
                result_ = state_->try_send_value(std::move(*value_));
                value_.reset();
            }
            if (!muxio::detail::poll_budget_consume()) {
                handle.promise().waker().wake();
                return true;
            }
            return false;
        }

        [[nodiscard]] std::expected<void, std::error_code> await_resume() noexcept {
            return result_;
        }

    private:
        State* state_ = nullptr;
        bool permitted_ = false;
        std::optional<T> value_{};
        std::expected<void, std::error_code> result_{};
    };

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
        requires detail::ChannelValueFrom<T, U>
    [[nodiscard]] auto send(U&& value) noexcept -> SendAwaitable {
        return SendAwaitable{state_, open_, std::forward<U>(value)};
    }

    template <typename U>
        requires detail::ChannelValueFrom<T, U>
    [[nodiscard]] std::expected<void, std::error_code> try_send(U&& value) noexcept {
        if (state_ == nullptr || !open_) {
            return std::unexpected<error_code>{
                std::make_error_code(std::errc::operation_not_permitted)};
        }
        return state_->try_send_value(std::forward<U>(value));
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
    template <ChannelValue U>
    friend auto ::muxio::channel::make_unbounded() noexcept
        -> std::expected<unbounded_mpsc::Pair<U>, std::error_code>;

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

template <ChannelValue T>
class Receiver {
public:
    using State = detail::State<T>;
    using Completion = typename State::Completion;

    class ReceiveAwaitable
        : public detail::Awaitable<T, ReceiveAwaitable> {
    public:
        using Base = detail::Awaitable<T, ReceiveAwaitable>;
        using Operation = typename State::ReceiveOperation;

        explicit ReceiveAwaitable(State* state) noexcept : Base(state) {
            if (state == nullptr) {
                operation_.completion = Completion::not_permitted;
            }
        }

        ReceiveAwaitable(const ReceiveAwaitable&) = delete;
        ReceiveAwaitable& operator=(const ReceiveAwaitable&) = delete;

        ~ReceiveAwaitable() {
            this->finish_wait();
            if (this->state() != nullptr) {
                this->state()->complete_receive(operation_);
            }
        }

        void try_acquire() noexcept {
            if (this->state() == nullptr) {
                operation_.completion = Completion::not_permitted;
                return;
            }
            this->state()->try_acquire_receive(operation_);
        }

        [[nodiscard]] auto& node() noexcept { return operation_; }

        [[nodiscard]] bool begin_registration() noexcept {
            if (this->state() == nullptr) {
                operation_.completion = Completion::not_permitted;
                return false;
            }
            if (operation_.completion != Completion::none) {
                return false;
            }
            return this->state()->begin_receive(operation_);
        }

        [[nodiscard]] bool enqueue_or_acquire() noexcept {
            if (this->state() == nullptr) {
                operation_.completion = Completion::not_permitted;
                return false;
            }
            return this->state()->enqueue_receive(operation_);
        }

        void cancel() noexcept {
            if (this->state() != nullptr) {
                this->state()->cancel_receive(operation_);
            }
        }

        [[nodiscard]] std::expected<T, std::error_code> await_resume() noexcept {
            this->finish_wait();
            std::expected<T, std::error_code> result = [&]() {
                if (operation_.completion == Completion::success) {
                    return std::expected<T, std::error_code>{
                        std::move(*operation_.value)};
                }
                return error_result();
            }();
            operation_.value.reset();
            if (this->state() != nullptr) {
                this->state()->complete_receive(operation_);
            }
            return result;
        }

    private:
        [[nodiscard]] std::expected<T, std::error_code> error_result() const noexcept {
            switch (operation_.completion) {
            case Completion::cancelled:
                return std::unexpected<error_code>{
                    std::make_error_code(std::errc::operation_canceled)};
            case Completion::closed:
                return std::unexpected<error_code>{
                    make_error_code(channel_errc::closed)};
            case Completion::in_progress:
                return std::unexpected<error_code>{
                    std::make_error_code(std::errc::operation_in_progress)};
            case Completion::not_permitted:
                return std::unexpected<error_code>{
                    std::make_error_code(std::errc::operation_not_permitted)};
            default:
                return std::unexpected<error_code>{
                    std::make_error_code(std::errc::state_not_recoverable)};
            }
        }

        Operation operation_{};
    };

    Receiver() noexcept = default;
    Receiver(Receiver&& other) noexcept
        : state_(std::exchange(other.state_, nullptr)) {}
    Receiver& operator=(Receiver&& other) noexcept {
        if (this != &other) {
            reset();
            state_ = std::exchange(other.state_, nullptr);
        }
        return *this;
    }
    Receiver(const Receiver&) = delete;
    Receiver& operator=(const Receiver&) = delete;
    ~Receiver() { reset(); }

    [[nodiscard]] auto recv() noexcept -> ReceiveAwaitable {
        return ReceiveAwaitable{state_};
    }

    [[nodiscard]] std::expected<T, std::error_code> try_recv() noexcept {
        if (state_ == nullptr) {
            return std::unexpected<error_code>{
                std::make_error_code(std::errc::operation_not_permitted)};
        }
        return state_->try_receive();
    }

    [[nodiscard]] std::expected<void, std::error_code> close() noexcept {
        if (state_ == nullptr) {
            return std::unexpected<error_code>{
                std::make_error_code(std::errc::operation_not_permitted)};
        }
        state_->close_receiver();
        return {};
    }

private:
    template <ChannelValue U>
    friend auto ::muxio::channel::make_unbounded() noexcept
        -> std::expected<unbounded_mpsc::Pair<U>, std::error_code>;

    explicit Receiver(State* state) noexcept : state_(state) {}

    void reset() noexcept {
        if (state_ != nullptr) {
            state_->close_receiver();
            std::exchange(state_, nullptr)->release();
        }
    }

    State* state_ = nullptr;
};

} // namespace muxio::channel::unbounded_mpsc

namespace muxio::channel {

template <ChannelValue T>
[[nodiscard]] auto make_unbounded() noexcept
    -> std::expected<unbounded_mpsc::Pair<T>, std::error_code> {
    using State = unbounded_mpsc::detail::State<T>;
    auto* state = new (std::nothrow) State{};
    if (state == nullptr) {
        return std::unexpected<error_code>{
            std::make_error_code(std::errc::not_enough_memory)};
    }
    return unbounded_mpsc::Pair<T>{
        unbounded_mpsc::Sender<T>{state, true},
        unbounded_mpsc::Receiver<T>{state}};
}

} // namespace muxio::channel
