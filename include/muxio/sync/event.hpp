#pragma once

#include <coroutine>
#include <cstdint>

#include <muxio/core/concepts.hpp>
#include <muxio/sync/wait_queue.hpp>

namespace muxio::sync {

/// Manual-reset coroutine event. set() wakes all current waiters and leaves
/// the event set; reset() only affects subsequent waits.
class Event {
public:
    Event() noexcept = default;
    Event(const Event&) = delete;
    Event& operator=(const Event&) = delete;

    [[nodiscard]] bool is_set() const noexcept { return set_; }

    void set() noexcept {
        if (set_) {
            return;
        }
        set_ = true;
        ++generation_;
        waiters_.wake_all();
    }

    void reset() noexcept {
        if (set_) {
            set_ = false;
            ++generation_;
        }
    }

    class WaitAwaitable {
    public:
        explicit WaitAwaitable(Event& event) noexcept : event_(event) {}
        WaitAwaitable(const WaitAwaitable&) = delete;
        WaitAwaitable& operator=(const WaitAwaitable&) = delete;

        [[nodiscard]] bool await_ready() const noexcept { return event_.set_; }

        template <typename Promise>
            requires PromiseWithWaker<Promise>
        void await_suspend(std::coroutine_handle<Promise> h) noexcept {
            node_.waker = h.promise().waker();
            event_.waiters_.push_back(node_);
        }

        void await_resume() const noexcept {}

        ~WaitAwaitable() {
            if (node_.linked) {
                event_.waiters_.erase(node_);
            }
        }

    private:
        Event& event_;
        detail::WaitNode node_{};
    };

    [[nodiscard]] auto wait() noexcept { return WaitAwaitable{*this}; }

private:
    bool set_ = false;
    std::uint64_t generation_ = 0;
    detail::WaitQueue waiters_{};
};

} // namespace muxio::sync
