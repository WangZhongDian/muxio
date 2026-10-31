#pragma once

#include <cassert>
#include <cstdint>
#include <mutex>

#include <muxio/sync/wait_queue.hpp>

namespace muxio::sync {

/// Manual-reset coroutine event. set() selects all current waiters and leaves
/// the event set; reset() only affects subsequent waits.
class Event {
public:
    Event() noexcept = default;
    Event(const Event&) = delete;
    Event& operator=(const Event&) = delete;

    [[nodiscard]] bool is_set() const noexcept {
        std::lock_guard lock{mutex_};
        return set_;
    }

    void set() noexcept {
        detail::WaitQueue snapshot;
        {
            std::lock_guard lock{mutex_};
            if (set_) {
                return;
            }
            set_ = true;
            ++generation_;
            snapshot.take_all(waiters_);
        }
        wake_snapshot(snapshot);
    }

    void reset() noexcept {
        std::lock_guard lock{mutex_};
        set_ = false;
    }

    class WaitAwaitable : public detail::WaitAwaitableBase<WaitAwaitable, Event> {
    public:
        explicit WaitAwaitable(Event& event) noexcept : Base(event, &Event::cancel_waiter) {}
        WaitAwaitable(const WaitAwaitable&) = delete;
        WaitAwaitable& operator=(const WaitAwaitable&) = delete;

        [[nodiscard]] bool try_acquire() noexcept {
            std::lock_guard lock{owner_.mutex_};
            observed_generation_ = owner_.generation_;
            if (!owner_.set_) {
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
            // A set/reset pulse between await_ready and registration still
            // selects this wait. reset alone does not advance the generation.
            if (owner_.set_ || observed_generation_ != owner_.generation_) {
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
        using Base = detail::WaitAwaitableBase<WaitAwaitable, Event>;
        using Base::owner_;
        using Base::node_;
        std::uint64_t observed_generation_ = 0;
    };

    [[nodiscard]] auto wait() noexcept { return WaitAwaitable{*this}; }

private:
    friend class WaitAwaitable;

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

    static void cancel_waiter(Event& event, detail::WaitNode& node) noexcept {
        std::lock_guard lock{event.mutex_};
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
    bool set_ = false;
    std::uint64_t generation_ = 0;
    detail::WaitQueue waiters_{};
};

} // namespace muxio::sync
