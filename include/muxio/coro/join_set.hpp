#pragma once

#include <atomic>
#include <cassert>
#include <coroutine>
#include <cstddef>
#include <deque>
#include <expected>
#include <memory>
#include <mutex>
#include <optional>
#include <source_location>
#include <utility>
#include <variant>
#include <vector>

#include <muxio/api/runtime.hpp>
#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/sync/wait_queue.hpp>

namespace muxio {

namespace detail {

template <typename T>
struct JoinSetValue {
    using type = T;
};

template <>
struct JoinSetValue<void> {
    using type = std::monostate;
};

template <typename T>
struct JoinSetResult {
    using value_type = typename JoinSetValue<T>::type;
    using error_type = error_code;
};

template <typename V, typename E>
struct JoinSetResult<std::expected<V, E>> {
    using value_type = typename JoinSetValue<V>::type;
    using error_type = E;
};

template <typename T>
struct JoinSetErrorOk : std::true_type {};

template <typename V, typename E>
struct JoinSetErrorOk<std::expected<V, E>>
    : std::bool_constant<RuntimeError<E>> {};

} // namespace detail

/// Dynamically sized structured-concurrency scope. Children may be spawned
/// while the set is alive; `join_next()` yields them in completion order.
///
/// The set has a single consumer. `shutdown()` is the awaited cancellation
/// barrier: it cancels every remaining child and does not complete until all of
/// them have exited. Destruction is necessarily synchronous and therefore
/// cannot wait without risking a deadlock on a single-threaded scheduler; it
/// cancels every child, detaches the completion callbacks, and lets each child
/// reclaim its own frame after exit.
template <TaskValue T>
    requires detail::JoinSetErrorOk<std::remove_cvref_t<T>>::value
class JoinSet {
public:
    using result_type = T;
    using next_value_type = typename detail::JoinSetResult<T>::value_type;
    using next_error_type = typename detail::JoinSetResult<T>::error_type;
    using next_result_type =
        expected<std::optional<next_value_type>, next_error_type>;

    /// Explicit lifecycle state. `join_next()` reports an empty set as
    /// `nullopt`; internal control flow reads this state directly.
    enum class State : std::uint8_t {
        open,
        closing,
        drained,
    };

    JoinSet() : state_(std::make_unique<StateData>()) {}
    JoinSet(const JoinSet&) = delete;
    JoinSet& operator=(const JoinSet&) = delete;
    JoinSet(JoinSet&&) = delete;
    JoinSet& operator=(JoinSet&&) = delete;

    ~JoinSet() { detach_all(); }

    /// Admit one child. Returns the runtime admission error when the runtime is
    /// unavailable, shutting down, or this set was already closed.
    [[nodiscard]] status<error_code> spawn(
        task<T> child,
        std::source_location created = std::source_location::current()) {
        {
            std::lock_guard lock{state_->mutex};
            if (state_->closed) {
                return fail(std::errc::operation_canceled);
            }
        }
        auto spawned = detail::spawn_admitted(std::move(child), created);
        if (!spawned) {
            return fail(spawned.error());
        }
        auto entry = std::make_unique<Entry>();
        entry->state = state_.get();
        entry->handle = std::move(*spawned);
        Entry* raw = entry.get();
        bool rejected = false;
        {
            std::lock_guard lock{state_->mutex};
            if (state_->closed) {
                // cancel_children() already walked the set. The handle
                // destructor cancels/orphans this late child; it never touches
                // our state.
                rejected = true;
            } else {
                ++state_->outstanding;
                state_->entries.push_back(std::move(entry));
            }
        }
        if (rejected) {
            return fail(std::errc::operation_canceled);
        }
        auto& control = raw->handle.handle().promise().control();
        if (!control.arm_completion(raw, &StateData::on_child_complete)) {
            // The child completed before the callback was armed.
            state_->complete_entry(raw);
        }
        return {};
    }

    /// Wait for the next child in completion order. `nullopt` means no unjoined
    /// child remains; an error means the child failed (in its own error domain)
    /// or this wait was cancelled. No separate runtime layer is added around a
    /// child that already carries an `expected`.
    [[nodiscard]] auto join_next() noexcept { return JoinNextAwaitable{*state_}; }

    void cancel_all() noexcept { state_->cancel_children(false); }

    /// Cancel every remaining child and wait until each one has exited.
    /// This is a cancellation barrier: cancellation is propagated to every
    /// child on entry, delivery to this coroutine is masked for the drain, and
    /// the sticky request is re-published when the shield goes away.
    [[nodiscard]] auto shutdown() -> task<void> {
        auto shield = co_await cancellation_shield();
        (void)shield;
        state_->cancel_children(true);
        for (;;) {
            bool done = false;
            {
                std::lock_guard lock{state_->mutex};
                done = state_->lifecycle_locked() == State::drained;
            }
            if (done) {
                co_return {};
            }
            auto next = co_await join_next();
            // A child failure is consumed by the loop; the shield above makes
            // a cancelled drain impossible, and the lifecycle check decides
            // when the set is empty.
            (void)next;
        }
    }

    [[nodiscard]] std::size_t len() const noexcept {
        std::lock_guard lock{state_->mutex};
        return state_->entries.size();
    }

    [[nodiscard]] bool is_empty() const noexcept {
        std::lock_guard lock{state_->mutex};
        return state_->entries.empty();
    }

    /// Explicit lifecycle snapshot. `open` still admits children, `closing` is
    /// draining (some child has not exited or a completed entry is unjoined),
    /// and `drained` means closed with no outstanding or unjoined child.
    [[nodiscard]] State state() const noexcept {
        std::lock_guard lock{state_->mutex};
        return state_->lifecycle_locked();
    }

    [[nodiscard]] bool drained() const noexcept {
        return state() == State::drained;
    }

private:
    struct StateData;

    struct Entry {
        JoinHandle<T> handle;
        StateData* state = nullptr;
    };

    struct StateData {
        static void on_child_complete(void* ctx) noexcept {
            auto* entry = static_cast<Entry*>(ctx);
            entry->state->complete_entry(entry);
        }

        void complete_entry(Entry* entry) noexcept {
            sync::detail::WakeTicket ticket;
            bool drain_waiters = false;
            {
                std::lock_guard lock{mutex};
                assert(outstanding != 0);
                --outstanding;
                ready.push_back(entry);
                if (!waiters.empty()) {
                    auto& node = waiters.front();
                    assert(node.state == sync::detail::WaitState::waiting);
                    node.state = sync::detail::WaitState::granted;
                    ticket.capture(node);
                    waiters.pop_front();
                }
                drain_waiters = closed && outstanding == 0;
            }
            ticket.wake();
            if (drain_waiters) {
                wake_all_waiters();
            }
        }

        void wake_all_waiters() noexcept {
            sync::detail::WaitQueue snapshot;
            {
                std::lock_guard lock{mutex};
                snapshot.take_all(waiters);
            }
            for (;;) {
                sync::detail::WakeBatch batch;
                bool done = false;
                {
                    std::lock_guard lock{mutex};
                    while (!snapshot.empty() && !batch.full()) {
                        auto& node = snapshot.front();
                        node.state = sync::detail::WaitState::granted;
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

        void cancel_children(bool close) noexcept {
            std::vector<detail::TaskControl*> controls;
            bool wake = false;
            {
                std::lock_guard lock{mutex};
                if (close) {
                    if (closed) {
                        return;
                    }
                    closed = true;
                }
                for (auto& entry : entries) {
                    if (!entry->handle.done()) {
                        controls.push_back(
                            &entry->handle.handle().promise().control());
                    }
                }
                wake = close && outstanding == 0;
            }
            for (auto* control : controls) {
                control->cancel();
            }
            if (wake) {
                wake_all_waiters();
            }
        }

        Entry* take_ready(std::unique_ptr<Entry>& owned) noexcept {
            std::lock_guard lock{mutex};
            if (ready.empty()) {
                return nullptr;
            }
            Entry* entry = ready.front();
            ready.pop_front();
            for (auto it = entries.begin(); it != entries.end(); ++it) {
                if (it->get() == entry) {
                    owned = std::move(*it);
                    entries.erase(it);
                    return entry;
                }
            }
            return nullptr;
        }

        static void cancel_waiter(StateData& state,
                                  sync::detail::WaitNode& node) noexcept {
            std::lock_guard lock{state.mutex};
            const auto current = node.state;
            if (current == sync::detail::WaitState::completed ||
                current == sync::detail::WaitState::idle ||
                current == sync::detail::WaitState::cancelled) {
                return;
            }
            node.state = sync::detail::WaitState::cancelled;
            state.waiters.erase(node);
        }

        std::mutex mutex{};
        std::vector<std::unique_ptr<Entry>> entries{};
        std::deque<Entry*> ready{};
        sync::detail::WaitQueue waiters{};
        std::size_t outstanding = 0;
        bool closed = false;

        /// Called with `mutex` held.
        [[nodiscard]] State lifecycle_locked() const noexcept {
            if (!closed) {
                return State::open;
            }
            return outstanding == 0 && entries.empty() ? State::drained
                                                       : State::closing;
        }
    };

    class JoinNextAwaitable
        : public sync::detail::WaitAwaitableBase<JoinNextAwaitable, StateData> {
    public:
        explicit JoinNextAwaitable(StateData& state) noexcept
            : Base(state, &StateData::cancel_waiter) {}
        JoinNextAwaitable(const JoinNextAwaitable&) = delete;
        JoinNextAwaitable& operator=(const JoinNextAwaitable&) = delete;

        [[nodiscard]] bool try_acquire() noexcept {
            std::lock_guard lock{owner_.mutex};
            if (!owner_.ready.empty()) {
                node_.state = sync::detail::WaitState::acquired;
                return true;
            }
            if (owner_.entries.empty()) {
                abandoned_ = true;
            }
            return false;
        }

        [[nodiscard]] bool begin_registration() noexcept {
            std::lock_guard lock{owner_.mutex};
            assert(node_.state == sync::detail::WaitState::idle ||
                   node_.state == sync::detail::WaitState::acquired);
            if (node_.state == sync::detail::WaitState::idle) {
                node_.state = sync::detail::WaitState::registering;
            }
            return true;
        }

        [[nodiscard]] bool enqueue_or_acquire() noexcept {
            std::lock_guard lock{owner_.mutex};
            if (node_.state == sync::detail::WaitState::cancelled) {
                return false;
            }
            if (node_.state == sync::detail::WaitState::acquired) {
                return true;
            }
            // A child may have completed between the speculative
            // try_acquire() and this registration. Re-check the ready queue:
            // completion only grants waiters that were already enqueued.
            if (!owner_.ready.empty()) {
                node_.state = sync::detail::WaitState::acquired;
                return true;
            }
            if (owner_.entries.empty()) {
                abandoned_ = true;
                node_.state = sync::detail::WaitState::acquired;
                return true;
            }
            owner_.waiters.push_back(node_);
            node_.state = sync::detail::WaitState::waiting;
            return false;
        }

        [[nodiscard]] bool complete() noexcept {
            std::lock_guard lock{owner_.mutex};
            if (node_.state != sync::detail::WaitState::acquired &&
                node_.state != sync::detail::WaitState::granted) {
                return false;
            }
            node_.state = sync::detail::WaitState::completed;
            return true;
        }

        [[nodiscard]] auto await_resume() -> next_result_type {
            const auto wait_status = Base::await_resume();
            if (!wait_status) {
                return detail::fail_result<next_result_type>(wait_status.error());
            }
            if (abandoned_) {
                return next_result_type{std::optional<next_value_type>{}};
            }
            std::unique_ptr<Entry> owned;
            Entry* entry = owner_.take_ready(owned);
            if (entry == nullptr || !owned) [[unlikely]] {
                detail::fatal("JoinSet::join_next lost a ready entry");
            }
            if constexpr (std::is_void_v<T>) {
                take_completed(owned->handle);
                owned.reset();
                return next_result_type{
                    std::optional<next_value_type>{std::in_place}};
            } else if constexpr (ExpectedResult<T>) {
                T child = take_completed(owned->handle);
                owned.reset();
                if (!child) {
                    return next_result_type{std::unexpected<next_error_type>{
                        std::move(child).error()}};
                }
                if constexpr (std::is_void_v<
                                  typename detail::ExpectedTraits<T>::value_type>) {
                    return next_result_type{
                        std::optional<next_value_type>{std::in_place}};
                } else {
                    return next_result_type{std::optional<next_value_type>{
                        std::in_place, std::move(*child)}};
                }
            } else {
                T child = take_completed(owned->handle);
                owned.reset();
                return next_result_type{std::optional<next_value_type>{
                    std::in_place, std::move(child)}};
            }
        }

    private:
        using Base = sync::detail::WaitAwaitableBase<JoinNextAwaitable, StateData>;
        using Base::node_;
        using Base::owner_;

        bool abandoned_ = false;
    };

    template <TaskValue U>
    static U take_completed(JoinHandle<U>& handle) {
        if (!handle.valid()) [[unlikely]] {
            detail::fatal("JoinSet observed an invalid child handle");
        }
        auto& promise = handle.handle().promise();
        if (!promise.control().completed() || !promise.has_result()) [[unlikely]] {
            detail::fatal("JoinSet observed an incomplete child");
        }
        if constexpr (std::is_void_v<U>) {
            return;
        } else {
            return std::move(*promise.result_);
        }
    }

    void detach_all() noexcept {
        if (!state_) {
            return;
        }
        std::vector<std::unique_ptr<Entry>> owned;
        {
            std::lock_guard lock{state_->mutex};
            assert(state_->waiters.empty());
            state_->closed = true;
            owned = std::move(state_->entries);
            state_->entries.clear();
        }
        for (auto& entry : owned) {
            if (!entry->handle.valid()) {
                continue;
            }
            auto& control = entry->handle.handle().promise().control();
            control.cancel();
            // Join any callback currently using the Entry before destruction.
            control.disarm_completion(entry.get());
        }
        // Entry destruction releases each JoinHandle. Incomplete children are
        // already cancelling and reclaim their own frames when they exit.
    }

    std::unique_ptr<StateData> state_;
};

} // namespace muxio
