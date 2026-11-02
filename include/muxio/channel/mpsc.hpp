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
#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/sync/wait_queue.hpp>

namespace muxio::channel {

namespace mpsc {

template <ChannelValue T>
class Sender;

template <ChannelValue T>
class Receiver;

template <ChannelValue T>
struct Pair {
    Sender<T> sender;
    Receiver<T> receiver;
};

} // namespace mpsc

template <ChannelValue T>
[[nodiscard]] auto make_bounded(std::size_t capacity) noexcept -> std::expected<mpsc::Pair<T>, std::error_code>;

} // namespace muxio::channel

namespace muxio::channel::mpsc::detail {

template <typename T, typename U>
concept ChannelValueFrom = ChannelValue<T> && std::is_nothrow_constructible_v<T, U&&>;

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

    struct Slot {
        alignas(T) unsigned char storage[sizeof(T)];
        bool engaged = false;
    };

    struct SendOperation : WaitNode {
        union Payload {
            unsigned char empty;
            T value;
            constexpr Payload() noexcept : empty{} {}
            ~Payload() {}
        } payload{};
        Completion completion = Completion::none;
        bool active = false;
        bool payload_engaged = false;
        bool constructing = false;

        void reset_payload() noexcept {
            if (payload_engaged) {
                payload.value.~T();
                payload_engaged = false;
            }
        }
    };

    struct ReceiveOperation : WaitNode {
        union Payload {
            unsigned char empty;
            T value;
            constexpr Payload() noexcept : empty{} {}
            ~Payload() {}
        } payload{};
        Completion completion = Completion::none;
        bool active = false;
        bool payload_engaged = false;

        void reset_payload() noexcept {
            if (payload_engaged) {
                payload.value.~T();
                payload_engaged = false;
            }
        }
    };

    explicit State(std::size_t capacity) noexcept
        : capacity_(capacity), slots_(new (std::nothrow) Slot[capacity]{}) {}

    State(const State&) = delete;
    State& operator=(const State&) = delete;

    ~State() {
        if (slots_ != nullptr) {
            for (std::size_t index = 0; index < capacity_; ++index) {
                if (slots_[index].engaged) {
                    slot_ptr(index)->~T();
                }
            }
        }
        delete[] slots_;
    }

    [[nodiscard]] bool initialized() const noexcept { return slots_ != nullptr; }

    void retain() noexcept { refs_.fetch_add(1, std::memory_order_relaxed); }

    void release() noexcept {
        if (refs_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            delete this;
        }
    }

    [[nodiscard]] bool begin_send(SendOperation& operation) noexcept {
        std::lock_guard lock{mutex_};
        if (operation.completion != Completion::none) {
            return false;
        }
        if (!receiver_present_ || sender_count_ == 0) {
            operation.completion = Completion::closed;
            return false;
        }
        operation.active = true;
        operation.state = WaitState::registering;
        return true;
    }

    [[nodiscard]] bool enqueue_send(SendOperation& operation) noexcept {
        WakeTicket receiver_wake;
        bool suspend = false;
        {
            std::lock_guard lock{mutex_};
            if (operation.completion != Completion::none || !operation.active) {
                return false;
            }
            if (!receiver_present_ || sender_count_ == 0) {
                operation.completion = Completion::closed;
                operation.active = false;
                operation.state = WaitState::completed;
            } else if (!send_waiters_.empty() || count_ == capacity_) {
                send_waiters_.push_back(operation);
                operation.state = WaitState::waiting;
                suspend = true;
            } else if (receiver_op_ != nullptr && receiver_op_->completion == Completion::none) {
                ReceiveOperation& receiver = *receiver_op_;
                construct_receive_from_send_locked(receiver, operation);
                operation.payload_engaged = false;
                operation.completion = Completion::success;
                operation.active = false;
                operation.state = WaitState::acquired;
                receiver.completion = Completion::success;
                receiver.state = WaitState::granted;
                receiver.active = false;
                receiver_op_ = nullptr;
                receiver_wake.capture(receiver);
            } else {
                construct_slot_from_send_locked(operation);
                operation.payload_engaged = false;
                operation.completion = Completion::success;
                operation.active = false;
                operation.state = WaitState::acquired;
            }
        }
        receiver_wake.wake();
        return suspend;
    }

    void cancel_send(SendOperation& operation) noexcept {
        bool destroy_payload = false;
        {
            std::lock_guard lock{mutex_};
            if (operation.completion != Completion::none) {
                return;
            }
            operation.completion = Completion::cancelled;
            operation.state = WaitState::cancelled;
            if (operation.linked) {
                WaitQueue::erase(operation);
            }
            operation.active = false;
            // Claim a queued operation's payload while still under the lock;
            // construction paths clear ownership after moving it to the
            // channel or receiver.
            destroy_payload = operation.payload_engaged;
            operation.payload_engaged = false;
        }
        if (destroy_payload) {
            operation.payload.value.~T();
        }
    }

    void complete_send(SendOperation& operation) noexcept {
        bool destroy_payload = false;
        {
            std::lock_guard lock{mutex_};
            if (operation.linked) {
                WaitQueue::erase(operation);
            }
            operation.active = false;
            destroy_payload = operation.payload_engaged;
            operation.payload_engaged = false;
        }
        // Completion/destruction runs after the awaiter has joined both
        // registration and exported wake activity. Keep user destruction out
        // of the channel mutex and make the terminal path idempotent.
        if (destroy_payload) {
            operation.payload.value.~T();
        }
    }

    void try_acquire_receive(ReceiveOperation& operation) noexcept {
        WakeTicket send_wake;
        {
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
            receiver_op_ = &operation;
            operation.active = true;
            if (count_ != 0) {
                grant_receive_from_slot_locked(operation, nullptr);
                service_one_sender_locked(send_wake);
            } else if (sender_count_ == 0) {
                operation.completion = Completion::closed;
                operation.active = false;
                receiver_op_ = nullptr;
            } else {
                // await_ready() is speculative. The operation is registered in
                // await_suspend() if no value is available yet.
                receiver_op_ = nullptr;
                operation.active = false;
            }
        }
        send_wake.wake();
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
        WakeTicket send_wake;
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
                operation.state = WaitState::completed;
            } else if (count_ != 0) {
                grant_receive_from_slot_locked(operation, nullptr);
                service_one_sender_locked(send_wake);
                operation.state = WaitState::acquired;
            } else if (sender_count_ == 0) {
                operation.completion = Completion::closed;
                operation.active = false;
                receiver_op_ = nullptr;
                operation.state = WaitState::completed;
            } else {
                operation.state = WaitState::waiting;
                suspend = true;
            }
        }
        send_wake.wake();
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

    [[nodiscard]] std::expected<void, std::error_code> try_send(SendOperation& operation) noexcept {
        WakeTicket receiver_wake;
        bool destroy_payload = false;
        {
            std::lock_guard lock{mutex_};
            if (!receiver_present_ || sender_count_ == 0) {
                return std::unexpected<error_code>{make_error_code(channel_errc::closed)};
            }
            if (!send_waiters_.empty() || count_ == capacity_) {
                return std::unexpected<error_code>{std::make_error_code(std::errc::resource_unavailable_try_again)};
            }
            if (receiver_op_ != nullptr && receiver_op_->completion == Completion::none) {
                ReceiveOperation& receiver = *receiver_op_;
                construct_receive_from_send_locked(receiver, operation);
                receiver.completion = Completion::success;
                receiver.state = WaitState::granted;
                receiver_wake.capture(receiver);
            } else {
                construct_slot_from_send_locked(operation);
            }
            destroy_payload = operation.payload_engaged;
            operation.payload_engaged = false;
        }
        if (destroy_payload) {
            operation.payload.value.~T();
        }
        receiver_wake.wake();
        return {};
    }

    template <typename U>
        requires ChannelValueFrom<T, U>
    [[nodiscard]] std::expected<void, std::error_code> try_send_value(U&& value) noexcept {
        WakeTicket receiver_wake;
        {
            std::lock_guard lock{mutex_};
            if (!receiver_present_ || sender_count_ == 0) {
                return std::unexpected<error_code>{make_error_code(channel_errc::closed)};
            }
            if (!send_waiters_.empty() || count_ == capacity_) {
                return std::unexpected<error_code>{std::make_error_code(std::errc::resource_unavailable_try_again)};
            }
            if (receiver_op_ != nullptr && receiver_op_->completion == Completion::none) {
                ReceiveOperation& receiver = *receiver_op_;
                new (static_cast<void*>(&receiver.payload.value)) T{std::forward<U>(value)};
                receiver.payload_engaged = true;
                receiver.completion = Completion::success;
                receiver.state = WaitState::granted;
                receiver_wake.capture(receiver);
            } else {
                Slot& slot = slots_[tail_];
                new (static_cast<void*>(slot_ptr(tail_))) T{std::forward<U>(value)};
                slot.engaged = true;
                tail_ = next_index(tail_);
                ++count_;
            }
        }
        receiver_wake.wake();
        return {};
    }

    [[nodiscard]] std::expected<T, std::error_code> try_receive() noexcept {
        WakeTicket send_wake;
        std::optional<std::expected<T, std::error_code>> result;
        {
            std::lock_guard lock{mutex_};
            if (receiver_op_ != nullptr || direct_receive_active_) {
                return std::unexpected<error_code>{std::make_error_code(std::errc::operation_in_progress)};
            }
            if (!receiver_present_) {
                return std::unexpected<error_code>{make_error_code(channel_errc::closed)};
            }
            if (count_ == 0) {
                if (sender_count_ == 0) {
                    return std::unexpected<error_code>{make_error_code(channel_errc::closed)};
                }
                return std::unexpected<error_code>{std::make_error_code(std::errc::resource_unavailable_try_again)};
            }
            direct_receive_active_ = true;
            Slot& slot = slots_[head_];
            result.emplace(std::move(*slot_ptr(head_)));
            slot_ptr(head_)->~T();
            slot.engaged = false;
            head_ = next_index(head_);
            --count_;
            direct_receive_active_ = false;
            service_one_sender_locked(send_wake);
        }
        send_wake.wake();
        return std::move(*result);
    }

    [[nodiscard]] std::expected<void, std::error_code> close_sender() noexcept {
        for (;;) {
            WakeTicket send_wake;
            WakeTicket receive_wake;
            bool again = false;
            {
                std::lock_guard lock{mutex_};
                if (sender_count_ == 0) {
                    return {};
                }
                --sender_count_;
                if (sender_count_ != 0) {
                    return {};
                }
                if (!send_waiters_.empty()) {
                    close_one_sender_locked(send_wake);
                    again = true;
                } else if (count_ == 0 && receiver_op_ != nullptr &&
                           receiver_op_->completion == Completion::none) {
                    ReceiveOperation& receiver = *receiver_op_;
                    receiver.completion = Completion::closed;
                    receiver.active = false;
                    receiver.state = WaitState::granted;
                    receiver_op_ = nullptr;
                    receive_wake.capture(receiver);
                }
            }
            send_wake.wake();
            receive_wake.wake();
            if (!again) {
                return {};
            }
        }
    }

    [[nodiscard]] std::expected<void, std::error_code> close_receiver() noexcept {
        for (;;) {
            WakeTicket send_wake;
            WakeTicket receive_wake;
            bool again = false;
            {
                std::lock_guard lock{mutex_};
                if (!receiver_present_) {
                    return {};
                }
                receiver_present_ = false;
                for (std::size_t index = 0; index < capacity_; ++index) {
                    if (slots_[index].engaged) {
                        slot_ptr(index)->~T();
                        slots_[index].engaged = false;
                    }
                }
                head_ = 0;
                tail_ = 0;
                count_ = 0;

                if (receiver_op_ != nullptr && receiver_op_->completion == Completion::none) {
                    ReceiveOperation& receiver = *receiver_op_;
                    receiver.completion = Completion::closed;
                    receiver.active = false;
                    receiver.state = WaitState::granted;
                    receiver_op_ = nullptr;
                    receive_wake.capture(receiver);
                }
                if (!send_waiters_.empty()) {
                    close_one_sender_locked(send_wake);
                    again = true;
                }
            }
            send_wake.wake();
            receive_wake.wake();
            if (!again) {
                return {};
            }
        }
    }

    [[nodiscard]] std::expected<void, std::error_code> clone_sender() noexcept {
        std::lock_guard lock{mutex_};
        if (!receiver_present_ || sender_count_ == 0) {
            return std::unexpected<error_code>{make_error_code(channel_errc::closed)};
        }
        ++sender_count_;
        return {};
    }

private:
    [[nodiscard]] T* slot_ptr(std::size_t index) noexcept {
        return std::launder(reinterpret_cast<T*>(slots_[index].storage));
    }

    [[nodiscard]] std::size_t next_index(std::size_t index) const noexcept {
        ++index;
        return index == capacity_ ? 0 : index;
    }

    void construct_slot_from_send_locked(SendOperation& operation) noexcept {
        Slot& slot = slots_[tail_];
        new (static_cast<void*>(slot_ptr(tail_))) T{std::move(operation.payload.value)};
        slot.engaged = true;
        tail_ = next_index(tail_);
        ++count_;
    }

    void construct_receive_from_send_locked(ReceiveOperation& receiver,
                                             SendOperation& sender) noexcept {
        new (static_cast<void*>(&receiver.payload.value)) T{std::move(sender.payload.value)};
        receiver.payload_engaged = true;
    }

    void grant_receive_from_slot_locked(ReceiveOperation& operation,
                                        WakeTicket* wake) noexcept {
        assert(receiver_op_ == &operation);
        assert(count_ != 0);
        new (static_cast<void*>(&operation.payload.value)) T{std::move(*slot_ptr(head_))};
        operation.payload_engaged = true;
        slot_ptr(head_)->~T();
        slots_[head_].engaged = false;
        head_ = next_index(head_);
        --count_;
        operation.completion = Completion::success;
        operation.active = true;
        operation.state = wake == nullptr ? WaitState::acquired : WaitState::granted;
        if (wake != nullptr) {
            wake->capture(operation);
        }
    }

    void service_one_sender_locked(WakeTicket& send_wake) noexcept {
        while (!send_waiters_.empty()) {
            auto& node = send_waiters_.front();
            auto& sender = static_cast<SendOperation&>(node);
            send_waiters_.pop_front();
            if (sender.completion != Completion::none || !sender.active) {
                continue;
            }

            if (receiver_op_ != nullptr && receiver_op_->completion == Completion::none) {
                ReceiveOperation& receiver = *receiver_op_;
                construct_receive_from_send_locked(receiver, sender);
                sender.completion = Completion::success;
                sender.active = false;
                sender.state = WaitState::granted;
                receiver.completion = Completion::success;
                receiver.state = WaitState::granted;
                receiver.active = false;
                receiver_op_ = nullptr;
                sender.payload_engaged = false;
                send_wake.capture(sender);
                return;
            }

            if (count_ == capacity_) {
                send_waiters_.push_back(sender);
                return;
            }
            construct_slot_from_send_locked(sender);
            sender.completion = Completion::success;
            sender.active = false;
            sender.state = WaitState::granted;
            send_wake.capture(sender);
            return;
        }
    }

    void close_one_sender_locked(WakeTicket& wake) noexcept {
        auto& node = send_waiters_.front();
        auto& sender = static_cast<SendOperation&>(node);
        send_waiters_.pop_front();
        sender.completion = Completion::closed;
        sender.active = false;
        sender.state = WaitState::granted;
        wake.capture(sender);
    }

    std::mutex mutex_{};
    std::atomic<std::size_t> refs_{2};
    const std::size_t capacity_;
    Slot* slots_ = nullptr;
    std::size_t head_ = 0;
    std::size_t tail_ = 0;
    std::size_t count_ = 0;
    std::size_t sender_count_ = 1;
    bool receiver_present_ = true;
    bool direct_receive_active_ = false;
    sync::detail::WaitQueue send_waiters_{};
    ReceiveOperation* receiver_op_ = nullptr;
};

} // namespace muxio::channel::mpsc::detail

namespace muxio::channel::mpsc::detail {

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

    template <PromiseWithWaker Promise>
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
            cancellation_.fn = [](muxio::detail::CancellationNode* cancellation) noexcept {
                auto* self = static_cast<Awaitable*>(cancellation->ctx);
                const Waker wake = self->derived().node().waker;
                self->derived().cancel();
                self->derived().node().wait_for_registration();
                self->derived().node().wait_for_wake();
                wake.wake();
            };
            if (!handle.promise().cancellation_root().arm(cancellation_)) {
                derived().cancel();
                node.registration_in_flight.store(false, std::memory_order_release);
                return false;
            }
        }

        const bool suspend = derived().enqueue_or_acquire();
        node.registration_in_flight.store(false, std::memory_order_release);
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
    [[nodiscard]] Derived& derived() noexcept { return *static_cast<Derived*>(this); }

    State<T>* state_ = nullptr;
    muxio::detail::CancellationNode cancellation_{};
};

} // namespace muxio::channel::mpsc::detail

namespace muxio::channel::mpsc {

template <ChannelValue T>
class Sender {
public:
    using State = detail::State<T>;
    using Completion = typename State::Completion;

    class SendAwaitable : public detail::Awaitable<T, SendAwaitable> {
    public:
        using Base = detail::Awaitable<T, SendAwaitable>;
        using Operation = typename State::SendOperation;

        template <typename U>
            requires detail::ChannelValueFrom<T, U>
        SendAwaitable(State* state, U&& value, bool permitted) noexcept : Base(state) {
            new (static_cast<void*>(&operation_.payload.value)) T{std::forward<U>(value)};
            operation_.payload_engaged = true;
            if (!permitted) {
                operation_.completion = state == nullptr ? Completion::not_permitted
                                                         : Completion::not_permitted;
            }
        }

        SendAwaitable(const SendAwaitable&) = delete;
        SendAwaitable& operator=(const SendAwaitable&) = delete;

        ~SendAwaitable() {
            this->finish_wait();
            if (this->state() != nullptr) {
                this->state()->complete_send(operation_);
            } else {
                operation_.reset_payload();
            }
        }

        void try_acquire() noexcept {
            // Send registration is deliberately promise-aware: a send must not
            // reserve a ring slot before cancellation has been observed.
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
            return this->state()->begin_send(operation_);
        }

        [[nodiscard]] bool enqueue_or_acquire() noexcept {
            if (this->state() == nullptr) {
                operation_.completion = Completion::not_permitted;
                return false;
            }
            return this->state()->enqueue_send(operation_);
        }

        void cancel() noexcept {
            if (this->state() != nullptr) {
                this->state()->cancel_send(operation_);
            }
        }

        [[nodiscard]] std::expected<void, std::error_code> await_resume() noexcept {
            this->finish_wait();
            return result();
        }

    private:
        [[nodiscard]] std::expected<void, std::error_code> result() const noexcept {
            switch (operation_.completion) {
            case Completion::success:
                return {};
            case Completion::cancelled:
                return std::unexpected<error_code>{std::make_error_code(std::errc::operation_canceled)};
            case Completion::closed:
                return std::unexpected<error_code>{make_error_code(channel_errc::closed)};
            case Completion::in_progress:
                return std::unexpected<error_code>{std::make_error_code(std::errc::operation_in_progress)};
            case Completion::not_permitted:
                return std::unexpected<error_code>{std::make_error_code(std::errc::operation_not_permitted)};
            case Completion::none:
                break;
            }
            return std::unexpected<error_code>{std::make_error_code(std::errc::state_not_recoverable)};
        }

        Operation operation_{};
    };

    Sender() noexcept = default;
    Sender(Sender&& other) noexcept
        : state_(std::exchange(other.state_, nullptr)), open_(std::exchange(other.open_, false)) {}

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
        return SendAwaitable{state_, std::forward<U>(value), state_ != nullptr && open_};
    }

    template <typename U>
        requires detail::ChannelValueFrom<T, U>
    [[nodiscard]] std::expected<void, std::error_code> try_send(U&& value) noexcept {
        if (state_ == nullptr) {
            return std::unexpected<error_code>{std::make_error_code(std::errc::operation_not_permitted)};
        }
        if (!open_) {
            return std::unexpected<error_code>{std::make_error_code(std::errc::operation_not_permitted)};
        }
        return state_->try_send_value(std::forward<U>(value));
    }

    [[nodiscard]] std::expected<Sender, std::error_code> clone() noexcept {
        if (state_ == nullptr || !open_) {
            return std::unexpected<error_code>{std::make_error_code(std::errc::operation_not_permitted)};
        }
        const auto result = state_->clone_sender();
        if (!result) {
            return std::unexpected<error_code>{result.error()};
        }
        state_->retain();
        return Sender{state_, true};
    }

    [[nodiscard]] std::expected<void, std::error_code> close() noexcept {
        if (state_ == nullptr) {
            return std::unexpected<error_code>{std::make_error_code(std::errc::operation_not_permitted)};
        }
        if (!open_) {
            return {};
        }
        open_ = false;
        return state_->close_sender();
    }

private:
    template <ChannelValue U>
    friend auto ::muxio::channel::make_bounded(std::size_t) noexcept
        -> std::expected<mpsc::Pair<U>, std::error_code>;

    explicit Sender(State* state, bool open) noexcept : state_(state), open_(open) {}

    void reset() noexcept {
        if (state_ != nullptr) {
            if (open_) {
                (void)state_->close_sender();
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

    class ReceiveAwaitable : public detail::Awaitable<T, ReceiveAwaitable> {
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
            operation_.reset_payload();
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
            if (operation_.completion == Completion::success) {
                std::expected<T, std::error_code> result{std::move(operation_.payload.value)};
                operation_.payload_engaged = false;
                if (this->state() != nullptr) {
                    this->state()->complete_receive(operation_);
                }
                return result;
            }
            auto result = error_result();
            if (this->state() != nullptr) {
                this->state()->complete_receive(operation_);
            }
            return result;
        }

    private:
        [[nodiscard]] std::expected<T, std::error_code> error_result() const noexcept {
            switch (operation_.completion) {
            case Completion::cancelled:
                return std::unexpected<error_code>{std::make_error_code(std::errc::operation_canceled)};
            case Completion::closed:
                return std::unexpected<error_code>{make_error_code(channel_errc::closed)};
            case Completion::in_progress:
                return std::unexpected<error_code>{std::make_error_code(std::errc::operation_in_progress)};
            case Completion::not_permitted:
                return std::unexpected<error_code>{std::make_error_code(std::errc::operation_not_permitted)};
            default:
                return std::unexpected<error_code>{std::make_error_code(std::errc::state_not_recoverable)};
            }
        }

        Operation operation_{};
    };

    Receiver() noexcept = default;
    Receiver(Receiver&& other) noexcept : state_(std::exchange(other.state_, nullptr)) {}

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

    [[nodiscard]] auto recv() noexcept -> ReceiveAwaitable { return ReceiveAwaitable{state_}; }

    [[nodiscard]] std::expected<T, std::error_code> try_recv() noexcept {
        if (state_ == nullptr) {
            return std::unexpected<error_code>{std::make_error_code(std::errc::operation_not_permitted)};
        }
        return state_->try_receive();
    }

    [[nodiscard]] std::expected<void, std::error_code> close() noexcept {
        if (state_ == nullptr) {
            return std::unexpected<error_code>{std::make_error_code(std::errc::operation_not_permitted)};
        }
        return state_->close_receiver();
    }

private:
    template <ChannelValue U>
    friend auto ::muxio::channel::make_bounded(std::size_t) noexcept
        -> std::expected<mpsc::Pair<U>, std::error_code>;

    explicit Receiver(State* state) noexcept : state_(state) {}

    void reset() noexcept {
        if (state_ != nullptr) {
            (void)state_->close_receiver();
            std::exchange(state_, nullptr)->release();
        }
    }

    State* state_ = nullptr;
};

} // namespace muxio::channel::mpsc

namespace muxio::channel {

template <ChannelValue T>
[[nodiscard]] auto make_bounded(std::size_t capacity) noexcept -> std::expected<mpsc::Pair<T>, std::error_code> {
    if (capacity == 0) {
        return std::unexpected<error_code>{std::make_error_code(std::errc::invalid_argument)};
    }
    using State = mpsc::detail::State<T>;
    auto* state = new (std::nothrow) State{capacity};
    if (state == nullptr) {
        return std::unexpected<error_code>{std::make_error_code(std::errc::not_enough_memory)};
    }
    if (!state->initialized()) {
        delete state;
        return std::unexpected<error_code>{std::make_error_code(std::errc::not_enough_memory)};
    }
    return mpsc::Pair<T>{mpsc::Sender<T>{state, true}, mpsc::Receiver<T>{state}};
}

} // namespace muxio::channel
