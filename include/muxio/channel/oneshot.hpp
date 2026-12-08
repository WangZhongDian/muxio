#pragma once

#include <atomic>
#include <cassert>
#include <concepts>
#include <coroutine>
#include <cstddef>
#include <expected>
#include <mutex>
#include <new>
#include <type_traits>
#include <utility>

#include <muxio/channel/error.hpp>
#include <muxio/core/budget.hpp>
#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/sync/wait_queue.hpp>

namespace muxio::channel {

namespace oneshot {

template <ChannelValue T>
class Sender;

template <ChannelValue T>
class Receiver;

template <ChannelValue T>
struct Pair {
    Sender<T> sender;
    Receiver<T> receiver;
};

} // namespace oneshot

template <ChannelValue T>
[[nodiscard]] auto make_oneshot() noexcept -> std::expected<oneshot::Pair<T>, std::error_code>;

namespace detail {

template <typename T, typename U>
concept ChannelValueFrom = ChannelValue<T> && std::is_nothrow_constructible_v<T, U&&>;

template <ChannelValue T>
class OneshotState {
public:
    using WaitNode = sync::detail::WaitNode;
    using WaitQueue = sync::detail::WaitQueue;
    using WakeTicket = sync::detail::WakeTicket;
    using WaitState = sync::detail::WaitState;

    enum class Slot : unsigned char { empty, reserved, published, granted };
    enum class Completion : unsigned char {
        none,
        success,
        cancelled,
        closed,
        in_progress,
        not_permitted,
    };

    struct Operation {
        WaitNode node{};
        Completion completion = Completion::none;
        bool active = false;
    };

    struct SendOperation : Operation {
        union Payload {
            unsigned char empty;
            T value;
            constexpr Payload() noexcept : empty{} {}
            ~Payload() {}
        } payload{};
        bool payload_engaged = false;
        bool constructing = false;
        bool cancel_requested = false;

        void reset_payload() noexcept {
            if (payload_engaged) {
                payload.value.~T();
                payload_engaged = false;
            }
        }
    };

    struct ReceiveOperation : Operation {
        union Payload {
            unsigned char empty;
            T value;
            constexpr Payload() noexcept : empty{} {}
            ~Payload() {}
        } payload{};
        bool payload_engaged = false;

        void take_slot(OneshotState& state) noexcept {
            assert(!payload_engaged);
            new (static_cast<void*>(&payload.value)) T{std::move(*state.slot_ptr())};
            payload_engaged = true;
            state.destroy_slot();
            std::lock_guard lock{state.mutex_};
            assert(state.slot_kind_ == Slot::granted);
            state.slot_kind_ = Slot::empty;
        }

        void reset_payload() noexcept {
            if (payload_engaged) {
                payload.value.~T();
                payload_engaged = false;
            }
        }
    };

    OneshotState() noexcept : refs_(2) {}
    OneshotState(const OneshotState&) = delete;
    OneshotState& operator=(const OneshotState&) = delete;

    ~OneshotState() {
        assert(slot_kind_ == Slot::empty);
        assert(send_op_ == nullptr);
        assert(receiver_op_ == nullptr);
        assert(!direct_receive_active_);
        assert(waiters_.empty());
    }

    void retain() noexcept {
        refs_.fetch_add(1, std::memory_order_relaxed);
    }

    void release() noexcept {
        if (refs_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            delete this;
        }
    }

    [[nodiscard]] T* slot_ptr() noexcept {
        return std::launder(reinterpret_cast<T*>(slot_storage_));
    }

    template <typename U>
        requires ChannelValueFrom<T, U>
    void construct_slot(U&& value) noexcept {
        assert(slot_kind_ == Slot::reserved);
        new (static_cast<void*>(slot_storage_)) T{std::forward<U>(value)};
    }

    void destroy_slot() noexcept {
        slot_ptr()->~T();
    }

    [[nodiscard]] bool reserve_send(SendOperation& op, bool asynchronous) noexcept {
        std::lock_guard lock{mutex_};
        if (send_op_ != nullptr) {
            op.completion = Completion::in_progress;
            return false;
        }
        if (!receiver_present_ || producer_closed_) {
            op.completion = Completion::closed;
            return false;
        }
        assert(slot_kind_ == Slot::empty);
        slot_kind_ = Slot::reserved;
        send_op_ = &op;
        op.active = true;
        if (asynchronous) {
            op.node.state = WaitState::registering;
        }
        return true;
    }

    [[nodiscard]] bool begin_send_construction(SendOperation& op) noexcept {
        std::lock_guard lock{mutex_};
        if (!op.active || op.completion != Completion::none || op.cancel_requested ||
            !receiver_present_) {
            return false;
        }
        op.constructing = true;
        return true;
    }

    /// Send publication and receive grant are the two channel linearization
    /// points. T construction, move-out, and destruction stay outside mutex_.
    void finish_send(SendOperation& op, bool constructed, bool asynchronous) noexcept {
        WakeTicket wake;
        WakeTicket send_wake;
        ReceiveOperation* receiver = nullptr;
        bool discard = false;
        {
            std::lock_guard lock{mutex_};
            op.constructing = false;
            if (op.cancel_requested || op.completion == Completion::cancelled ||
                !receiver_present_) {
                op.completion = op.completion == Completion::cancelled
                                     ? Completion::cancelled
                                     : Completion::closed;
                op.node.state = WaitState::completed;
                if (asynchronous && op.node.waker) {
                    op.node.state = WaitState::granted;
                    send_wake.capture(op.node);
                }
                discard = constructed;
                if (!constructed) {
                    slot_kind_ = Slot::empty;
                    release_send_locked(op);
                    close_after_send_locked(wake);
                }
            } else {
                assert(constructed && slot_kind_ == Slot::reserved);
                slot_kind_ = Slot::published;
                producer_closed_ = true;
                op.completion = Completion::success;
                op.node.state = WaitState::completed;
                release_send_locked(op);

                if (receiver_op_ != nullptr) {
                    receiver = receiver_op_;
                    assert(receiver->completion == Completion::none);
                    assert(receiver->node.state == WaitState::waiting ||
                           receiver->node.state == WaitState::registering);
                    slot_kind_ = Slot::granted;
                    receiver->completion = Completion::success;
                    receiver->node.state = WaitState::granted;
                    WaitQueue::erase(receiver->node);
                    wake.capture(receiver->node);
                }
            }
        }

        if (discard) {
            destroy_slot();
            std::lock_guard lock{mutex_};
            slot_kind_ = Slot::empty;
            release_send_locked(op);
            close_after_send_locked(wake);
        }
        if (receiver != nullptr) {
            receiver->take_slot(*this);
        }
        send_wake.wake();
        wake.wake();
    }

    void cancel_send(SendOperation& op) noexcept {
        WakeTicket wake;
        {
            std::lock_guard lock{mutex_};
            if (op.completion != Completion::none) {
                return;
            }
            op.cancel_requested = true;
            op.completion = Completion::cancelled;
            op.node.state = WaitState::cancelled;
            if (op.active) {
                if (!op.constructing) {
                    assert(slot_kind_ == Slot::reserved);
                    slot_kind_ = Slot::empty;
                    release_send_locked(op);
                    close_after_send_locked(wake);
                }
            } else {
                // A send awaiter destroyed before its first poll still
                // consumes the one-shot producer right, as required for a
                // terminal operation whose payload was abandoned.
                close_after_send_locked(wake);
            }
        }
        wake.wake();
    }

    void complete_send(SendOperation& op) noexcept {
        cancel_send(op);
    }

    [[nodiscard]] bool begin_receive(ReceiveOperation& op) noexcept {
        std::lock_guard lock{mutex_};
        if (op.completion != Completion::none) {
            return false;
        }
        if (receiver_op_ != nullptr) {
            op.completion = Completion::in_progress;
            return false;
        }
        if (!receiver_present_) {
            op.completion = Completion::closed;
            return false;
        }
        receiver_op_ = &op;
        op.active = true;
        op.node.state = WaitState::registering;
        return true;
    }

    /// A granted receive owns the slot even when cancellation is subsequently
    /// requested. This is the sticky grant rule for receive cancellation.
    void try_acquire_receive(ReceiveOperation& op) noexcept {
        bool take = false;
        {
            std::lock_guard lock{mutex_};
            if (receiver_op_ != nullptr) {
                op.completion = Completion::in_progress;
            } else if (!receiver_present_) {
                op.completion = Completion::closed;
            } else if (slot_kind_ == Slot::published) {
                receiver_op_ = &op;
                op.active = true;
                op.completion = Completion::success;
                op.node.state = WaitState::acquired;
                slot_kind_ = Slot::granted;
                take = true;
            } else if (producer_closed_) {
                op.completion = Completion::closed;
            }
        }
        if (take) {
            op.take_slot(*this);
        }
    }

    [[nodiscard]] bool enqueue_or_receive(ReceiveOperation& op) noexcept {
        bool take = false;
        {
            std::lock_guard lock{mutex_};
            if (op.completion != Completion::none) {
                return false;
            }
            if (!op.active) {
                return false;
            }
            if (!receiver_present_) {
                op.completion = Completion::closed;
                op.node.state = WaitState::completed;
                release_receive_locked(op);
                return false;
            }
            if (slot_kind_ == Slot::published) {
                slot_kind_ = Slot::granted;
                op.completion = Completion::success;
                op.node.state = WaitState::granted;
                take = true;
            } else if (producer_closed_) {
                op.completion = Completion::closed;
                op.node.state = WaitState::completed;
                release_receive_locked(op);
                return false;
            } else {
                waiters_.push_back(op.node);
                op.node.state = WaitState::waiting;
                return true;
            }
        }
        if (take) {
            op.take_slot(*this);
        }
        return false;
    }

    void cancel_receive(ReceiveOperation& op) noexcept {
        std::lock_guard lock{mutex_};
        if (!op.active || op.completion != Completion::none) {
            return;
        }
        op.completion = Completion::cancelled;
        op.node.state = WaitState::cancelled;
        WaitQueue::erase(op.node);
        release_receive_locked(op);
    }

    void complete_receive(ReceiveOperation& op) noexcept {
        std::lock_guard lock{mutex_};
        if (!op.active) {
            return;
        }
        release_receive_locked(op);
        op.node.state = WaitState::completed;
    }

    void close_sender() noexcept {
        WakeTicket wake;
        {
            std::lock_guard lock{mutex_};
            if (!sender_present_) {
                return;
            }
            sender_present_ = false;
            close_after_send_locked(wake);
        }
        wake.wake();
    }

    void close_receiver() noexcept {
        WakeTicket wake;
        bool discard = false;
        {
            std::lock_guard lock{mutex_};
            if (!receiver_present_) {
                return;
            }
            receiver_present_ = false;

            if (!direct_receive_active_ && receiver_op_ != nullptr &&
                receiver_op_->completion == Completion::none) {
                ReceiveOperation& receiver = *receiver_op_;
                receiver.completion = Completion::closed;
                receiver.node.state = WaitState::granted;
                WaitQueue::erase(receiver.node);
                release_receive_locked(receiver);
                wake.capture(receiver.node);
            }

            if (send_op_ != nullptr && send_op_->completion == Completion::none) {
                SendOperation& sender = *send_op_;
                sender.cancel_requested = true;
                sender.completion = Completion::closed;
                sender.node.state = WaitState::completed;
                if (!sender.constructing) {
                    assert(slot_kind_ == Slot::reserved);
                    slot_kind_ = Slot::empty;
                    release_send_locked(sender);
                }
            } else if (slot_kind_ == Slot::published) {
                // A published value not yet granted is owned by the receiver.
                slot_kind_ = Slot::granted;
                discard = true;
            }
        }
        if (discard) {
            destroy_slot();
            std::lock_guard lock{mutex_};
            slot_kind_ = Slot::empty;
        }
        wake.wake();
    }

    [[nodiscard]] std::expected<T, std::error_code> try_receive() noexcept {
        {
            std::lock_guard lock{mutex_};
            if (receiver_op_ != nullptr || direct_receive_active_) {
                return std::unexpected<error_code>{std::make_error_code(std::errc::operation_in_progress)};
            }
            if (!receiver_present_) {
                return std::unexpected<error_code>{make_error_code(channel_errc::closed)};
            }
            if (slot_kind_ != Slot::published) {
                if (producer_closed_) {
                    return std::unexpected<error_code>{make_error_code(channel_errc::closed)};
                }
                return std::unexpected<error_code>{std::make_error_code(std::errc::resource_unavailable_try_again)};
            }
            direct_receive_active_ = true;
            slot_kind_ = Slot::granted;
        }

        alignas(T) unsigned char temporary[sizeof(T)];
        new (static_cast<void*>(temporary)) T{std::move(*slot_ptr())};
        destroy_slot();
        {
            std::lock_guard lock{mutex_};
            slot_kind_ = Slot::empty;
            direct_receive_active_ = false;
        }
        auto* value = std::launder(reinterpret_cast<T*>(temporary));
        std::expected<T, std::error_code> result{std::move(*value)};
        value->~T();
        return result;
    }

private:
    void release_send_locked(SendOperation& op) noexcept {
        if (!op.active) {
            return;
        }
        assert(send_op_ == &op);
        op.active = false;
        send_op_ = nullptr;
    }

    void release_receive_locked(ReceiveOperation& op) noexcept {
        if (!op.active) {
            return;
        }
        assert(receiver_op_ == &op);
        op.active = false;
        receiver_op_ = nullptr;
    }

    void close_after_send_locked(WakeTicket& wake) noexcept {
        if (send_op_ != nullptr) {
            return;
        }
        producer_closed_ = true;
        if (direct_receive_active_ || receiver_op_ == nullptr ||
            receiver_op_->completion != Completion::none || slot_kind_ != Slot::empty) {
            return;
        }
        ReceiveOperation& receiver = *receiver_op_;
        receiver.completion = Completion::closed;
        receiver.node.state = WaitState::granted;
        WaitQueue::erase(receiver.node);
        release_receive_locked(receiver);
        wake.capture(receiver.node);
    }

    std::mutex mutex_{};
    std::atomic<std::size_t> refs_;
    WaitQueue waiters_{};
    SendOperation* send_op_ = nullptr;
    ReceiveOperation* receiver_op_ = nullptr;
    Slot slot_kind_ = Slot::empty;
    bool sender_present_ = true;
    bool receiver_present_ = true;
    bool producer_closed_ = false;
    bool direct_receive_active_ = false;
    alignas(T) unsigned char slot_storage_[sizeof(T)];
};

/// Channel awaiters deliberately do not use WaitAwaitableBase: send owns a
/// payload and receive owns a granted value, so each has distinct completion
/// and destruction rules. Registration and exported-Waker fences are the same
/// protocol used by the sync primitives.
template <ChannelValue T, typename Derived>
    requires std::is_class_v<Derived>
class OneshotAwaitable {
public:
    explicit OneshotAwaitable(OneshotState<T>* state) noexcept : state_(state) {
        if (state_ != nullptr) {
            state_->retain();
        }
    }

    OneshotAwaitable(const OneshotAwaitable&) = delete;
    OneshotAwaitable& operator=(const OneshotAwaitable&) = delete;

    ~OneshotAwaitable() {
        // The derived destructor runs first and finish_wait() disarms the
        // cancellation callback while the operation is still alive.  Do not
        // touch derived() here: its lifetime has ended.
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
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        auto& node = derived().node();
        node.waker = h.promise().waker();
        node.registration_in_flight.store(true, std::memory_order_relaxed);

        if (!derived().begin_registration()) {
            node.registration_in_flight.store(false, std::memory_order_release);
            return false;
        }

        if constexpr (sync::detail::WaiterCancellationPromise<Promise>) {
            cancellation_.ctx = this;
            cancellation_.fn = [](muxio::detail::CancellationNode* cancellation) noexcept {
                auto* self = static_cast<OneshotAwaitable*>(cancellation->ctx);
                const Waker wake = self->derived().node().waker;
                self->derived().cancel();
                self->derived().node().wait_for_registration();
                self->derived().node().wait_for_wake();
                wake.wake();
            };
            if (!h.promise().cancellation_root().arm(cancellation_)) {
                derived().cancel();
                node.registration_in_flight.store(false, std::memory_order_release);
                return false;
            }
        }

        const bool suspend = derived().enqueue_or_acquire();
#if MUXIO_DIAGNOSTICS
        if constexpr (requires { h.promise().control().diagnostics; }) {
            if (suspend) {
                h.promise().control().diagnostics.update_wait(
                    diagnostics::WaitKind::channel, reinterpret_cast<std::uintptr_t>(state_));
            }
        }
#endif
        node.registration_in_flight.store(false, std::memory_order_release);
        if (!suspend && !muxio::detail::poll_budget_consume()) {
            // Keep the granted operation and re-enter through the scheduler so
            // a queue that is always ready cannot starve its peers.
            h.promise().waker().wake();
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

    [[nodiscard]] OneshotState<T>* state() const noexcept { return state_; }

private:
    [[nodiscard]] Derived& derived() noexcept {
        return *static_cast<Derived*>(this);
    }

    OneshotState<T>* state_ = nullptr;
    muxio::detail::CancellationNode cancellation_{};
};

} // namespace detail

namespace oneshot {

template <ChannelValue T>
class Sender {
public:
    using State = channel::detail::OneshotState<T>;

    class SendAwaitable : public channel::detail::OneshotAwaitable<T, SendAwaitable> {
    public:
        using Base = channel::detail::OneshotAwaitable<T, SendAwaitable>;
        using Operation = typename State::SendOperation;
        using Completion = typename State::Completion;

        template <typename U>
            requires channel::detail::ChannelValueFrom<T, U>
        SendAwaitable(State* state, U&& value) noexcept : Base(state) {
            new (static_cast<void*>(&op_.payload.value)) T{std::forward<U>(value)};
            op_.payload_engaged = true;
        }

        SendAwaitable(const SendAwaitable&) = delete;
        SendAwaitable& operator=(const SendAwaitable&) = delete;

        ~SendAwaitable() {
            this->finish_wait();
            if (this->state() != nullptr) {
                this->state()->complete_send(op_);
            }
            op_.reset_payload();
        }

        void try_acquire() noexcept {}
        [[nodiscard]] Operation& operation() noexcept { return op_; }
        [[nodiscard]] auto& node() noexcept { return op_.node; }

        [[nodiscard]] bool begin_registration() noexcept {
            if (this->state() == nullptr) {
                op_.completion = Completion::not_permitted;
                return false;
            }
            return this->state()->reserve_send(op_, true);
        }

        [[nodiscard]] bool enqueue_or_acquire() noexcept {
            if (this->state()->begin_send_construction(op_)) {
                this->state()->construct_slot(std::move(op_.payload.value));
                this->state()->finish_send(op_, true, true);
            } else {
                this->state()->finish_send(op_, false, true);
            }
            return false;
        }

        void cancel() noexcept {
            if (this->state() != nullptr) {
                this->state()->cancel_send(op_);
            }
        }

        [[nodiscard]] std::expected<void, std::error_code> await_resume() noexcept {
            this->finish_wait();
            return result();
        }

    private:
        [[nodiscard]] std::expected<void, std::error_code> result() const noexcept {
            switch (op_.completion) {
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

        Operation op_{};
    };

    Sender() noexcept = default;
    Sender(Sender&& other) noexcept : state_(std::exchange(other.state_, nullptr)) {}
    Sender& operator=(Sender&& other) noexcept {
        if (this != &other) {
            reset();
            state_ = std::exchange(other.state_, nullptr);
        }
        return *this;
    }
    Sender(const Sender&) = delete;
    Sender& operator=(const Sender&) = delete;
    ~Sender() { reset(); }

    template <typename U>
        requires channel::detail::ChannelValueFrom<T, U>
    [[nodiscard]] auto send(U&& value) noexcept -> SendAwaitable {
        return SendAwaitable{state_, std::forward<U>(value)};
    }

    template <typename U>
        requires channel::detail::ChannelValueFrom<T, U>
    [[nodiscard]] std::expected<void, std::error_code> try_send(U&& value) noexcept {
        if (state_ == nullptr) {
            return std::unexpected<error_code>{std::make_error_code(std::errc::operation_not_permitted)};
        }
        typename State::SendOperation op;
        if (!state_->reserve_send(op, false)) {
            return send_result(op.completion);
        }
        if (state_->begin_send_construction(op)) {
            state_->construct_slot(std::forward<U>(value));
            state_->finish_send(op, true, false);
        } else {
            state_->finish_send(op, false, false);
        }
        return send_result(op.completion);
    }

    [[nodiscard]] std::expected<void, std::error_code> close() noexcept {
        if (state_ == nullptr) {
            return std::unexpected<error_code>{std::make_error_code(std::errc::operation_not_permitted)};
        }
        state_->close_sender();
        return {};
    }

private:
    template <ChannelValue U>
    friend auto ::muxio::channel::make_oneshot() noexcept -> std::expected<oneshot::Pair<U>, std::error_code>;

    explicit Sender(State* state) noexcept : state_(state) {}

    void reset() noexcept {
        if (state_ != nullptr) {
            state_->close_sender();
            std::exchange(state_, nullptr)->release();
        }
    }

    [[nodiscard]] static std::expected<void, std::error_code> send_result(typename State::Completion completion) noexcept {
        switch (completion) {
        case State::Completion::success:
            return {};
        case State::Completion::closed:
            return std::unexpected<error_code>{make_error_code(channel_errc::closed)};
        case State::Completion::in_progress:
            return std::unexpected<error_code>{std::make_error_code(std::errc::operation_in_progress)};
        case State::Completion::cancelled:
            return std::unexpected<error_code>{std::make_error_code(std::errc::operation_canceled)};
        default:
            return std::unexpected<error_code>{std::make_error_code(std::errc::state_not_recoverable)};
        }
    }

    State* state_ = nullptr;
};

template <ChannelValue T>
class Receiver {
public:
    using State = channel::detail::OneshotState<T>;

    class ReceiveAwaitable : public channel::detail::OneshotAwaitable<T, ReceiveAwaitable> {
    public:
        using Base = channel::detail::OneshotAwaitable<T, ReceiveAwaitable>;
        using Operation = typename State::ReceiveOperation;
        using Completion = typename State::Completion;

        explicit ReceiveAwaitable(State* state) noexcept : Base(state) {}
        ReceiveAwaitable(const ReceiveAwaitable&) = delete;
        ReceiveAwaitable& operator=(const ReceiveAwaitable&) = delete;

        ~ReceiveAwaitable() {
            this->finish_wait();
            if (this->state() != nullptr) {
                this->state()->complete_receive(op_);
            }
            op_.reset_payload();
        }

        void try_acquire() noexcept {
            if (this->state() == nullptr) {
                op_.completion = Completion::not_permitted;
                return;
            }
            this->state()->try_acquire_receive(op_);
        }

        [[nodiscard]] Operation& operation() noexcept { return op_; }
        [[nodiscard]] auto& node() noexcept { return op_.node; }

        [[nodiscard]] bool begin_registration() noexcept {
            if (this->state() == nullptr || op_.completion != Completion::none) {
                if (this->state() == nullptr) {
                    op_.completion = Completion::not_permitted;
                }
                return false;
            }
            return this->state()->begin_receive(op_);
        }

        [[nodiscard]] bool enqueue_or_acquire() noexcept {
            if (this->state() == nullptr) {
                op_.completion = Completion::not_permitted;
                return false;
            }
            return this->state()->enqueue_or_receive(op_);
        }

        void cancel() noexcept {
            if (this->state() != nullptr) {
                this->state()->cancel_receive(op_);
            }
        }

        [[nodiscard]] std::expected<T, std::error_code> await_resume() noexcept {
            this->finish_wait();
            if (op_.completion == Completion::success) {
                std::expected<T, std::error_code> result{std::move(op_.payload.value)};
                if (this->state() != nullptr) {
                    this->state()->complete_receive(op_);
                }
                return result;
            }
            auto result = error_result();
            if (this->state() != nullptr) {
                this->state()->complete_receive(op_);
            }
            return result;
        }

    private:
        [[nodiscard]] std::expected<T, std::error_code> error_result() const noexcept {
            switch (op_.completion) {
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

        Operation op_{};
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

    [[nodiscard]] auto recv() noexcept -> ReceiveAwaitable {
        return ReceiveAwaitable{state_};
    }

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
        state_->close_receiver();
        return {};
    }

private:
    template <ChannelValue U>
    friend auto ::muxio::channel::make_oneshot() noexcept -> std::expected<oneshot::Pair<U>, std::error_code>;

    explicit Receiver(State* state) noexcept : state_(state) {}

    void reset() noexcept {
        if (state_ != nullptr) {
            state_->close_receiver();
            std::exchange(state_, nullptr)->release();
        }
    }

    State* state_ = nullptr;
};

} // namespace oneshot

/// The only allocation in a oneshot channel is this shared intrusive state.
template <ChannelValue T>
[[nodiscard]] auto make_oneshot() noexcept -> std::expected<oneshot::Pair<T>, std::error_code> {
    using State = detail::OneshotState<T>;
    auto* state = new (std::nothrow) State{};
    if (state == nullptr) {
        return std::unexpected<error_code>{std::make_error_code(std::errc::not_enough_memory)};
    }
    return oneshot::Pair<T>{oneshot::Sender<T>{state}, oneshot::Receiver<T>{state}};
}

} // namespace muxio::channel
