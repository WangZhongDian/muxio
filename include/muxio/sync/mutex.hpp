#pragma once

#include <cassert>
#include <expected>
#include <mutex>
#include <utility>

#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/sync/wait_queue.hpp>

namespace muxio::sync {

class Mutex;

class [[nodiscard]] MutexGuard {
public:
    MutexGuard() noexcept = default;
    explicit MutexGuard(Mutex& mutex) noexcept : mutex_(&mutex) {}
    MutexGuard(MutexGuard&& other) noexcept : mutex_(std::exchange(other.mutex_, nullptr)) {}
    MutexGuard& operator=(MutexGuard&& other) noexcept {
        if (this != &other) {
            reset();
            mutex_ = std::exchange(other.mutex_, nullptr);
        }
        return *this;
    }
    MutexGuard(const MutexGuard&) = delete;
    MutexGuard& operator=(const MutexGuard&) = delete;
    ~MutexGuard() { reset(); }
    void unlock() noexcept { reset(); }
    [[nodiscard]] bool owns_lock() const noexcept { return mutex_ != nullptr; }

private:
    void reset() noexcept;
    Mutex* mutex_ = nullptr;
};

/// Fair, non-recursive coroutine mutex. Lock ownership is handed to the FIFO
/// head before that task is scheduled, with no wait-node allocation.
class Mutex {
public:
    Mutex() noexcept = default;
    Mutex(const Mutex&) = delete;
    Mutex& operator=(const Mutex&) = delete;

    class Awaitable : public detail::WaitAwaitableBase<Awaitable, Mutex> {
    public:
        explicit Awaitable(Mutex& mutex) noexcept : Base(mutex, &Mutex::cancel_waiter) {}
        Awaitable(const Awaitable&) = delete;
        Awaitable& operator=(const Awaitable&) = delete;

        [[nodiscard]] bool try_acquire() noexcept {
            std::lock_guard lock{owner_.mutex_};
            if (!owner_.try_acquire_locked()) {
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
            if (owner_.try_acquire_locked()) {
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
        using Base = detail::WaitAwaitableBase<Awaitable, Mutex>;
        using Base::owner_;
        using Base::node_;
    };

    [[nodiscard]] auto lock() -> task<expected<MutexGuard, error_code>>;

    [[nodiscard]] auto try_lock() noexcept -> expected<MutexGuard, error_code> {
        std::lock_guard lock{mutex_};
        if (!try_acquire_locked()) {
            return fail(std::errc::resource_unavailable_try_again);
        }
        return MutexGuard{*this};
    }

    void unlock() noexcept {
        detail::WakeTicket waker;
        {
            std::lock_guard lock{mutex_};
            assert(locked_);
            unlock_locked(waker);
        }
        waker.wake();
    }

private:
    friend class Awaitable;

    [[nodiscard]] bool try_acquire_locked() noexcept {
        if (locked_) {
            return false;
        }
        locked_ = true;
        return true;
    }

    void unlock_locked(detail::WakeTicket& waker) noexcept {
        if (waiters_.empty()) {
            locked_ = false;
            return;
        }
        auto& node = waiters_.front();
        assert(node.state == detail::WaitState::waiting);
        node.state = detail::WaitState::granted;
        waker.capture(node);
        waiters_.pop_front();
    }

    static void cancel_waiter(Mutex& mutex, detail::WaitNode& node) noexcept {
        detail::WakeTicket waker;
        {
            std::lock_guard lock{mutex.mutex_};
            const auto state = node.state;
            if (state == detail::WaitState::completed ||
                state == detail::WaitState::idle ||
                state == detail::WaitState::cancelled) {
                return;
            }
            node.state = detail::WaitState::cancelled;
            mutex.waiters_.erase(node);
            if (state == detail::WaitState::granted ||
                state == detail::WaitState::acquired) {
                assert(mutex.locked_);
                mutex.unlock_locked(waker);
            }
        }
        waker.wake();
    }

    std::mutex mutex_{};
    bool locked_ = false;
    detail::WaitQueue waiters_{};
};

inline auto Mutex::lock() -> task<expected<MutexGuard, error_code>> {
    Awaitable wait{*this};
    auto acquired = co_await wait;
    if (!acquired) {
        co_return fail(std::move(acquired).error());
    }
    co_return expected<MutexGuard, error_code>{MutexGuard{*this}};
}

inline void MutexGuard::reset() noexcept {
    if (mutex_ != nullptr) {
        std::exchange(mutex_, nullptr)->unlock();
    }
}

} // namespace muxio::sync
