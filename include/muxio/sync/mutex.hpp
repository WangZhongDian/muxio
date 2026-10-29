#pragma once

#include <cassert>
#include <coroutine>
#include <expected>
#include <utility>

#include <muxio/core/concepts.hpp>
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

    class Awaitable {
    public:
        explicit Awaitable(Mutex& mutex) noexcept : mutex_(mutex) {}
        Awaitable(const Awaitable&) = delete;
        Awaitable& operator=(const Awaitable&) = delete;

        [[nodiscard]] bool await_ready() noexcept {
            if (mutex_.locked_) {
                return false;
            }
            mutex_.locked_ = true;
            return true;
        }

        template <typename Promise>
            requires PromiseWithWaker<Promise>
        void await_suspend(std::coroutine_handle<Promise> h) noexcept {
            node_.waker = h.promise().waker();
            mutex_.waiters_.push_back(node_);
        }

        void await_resume() const noexcept {}

        ~Awaitable() {
            if (node_.linked) {
                mutex_.waiters_.erase(node_);
                if (node_.granted) {
                    mutex_.unlock();
                }
            }
        }

    private:
        Mutex& mutex_;
        detail::WaitNode node_{};
    };

    [[nodiscard]] auto lock() -> task<MutexGuard>;

    [[nodiscard]] auto try_lock() noexcept -> expected<MutexGuard> {
        if (locked_) {
            return fail(std::errc::resource_unavailable_try_again);
        }
        locked_ = true;
        return MutexGuard{*this};
    }

    void unlock() noexcept {
        assert(locked_);
        if (!waiters_.empty()) {
            auto& node = waiters_.front();
            node.granted = true;
            waiters_.pop_front();
            node.waker.wake();
        } else {
            locked_ = false;
        }
    }

private:
    bool locked_ = false;
    detail::WaitQueue waiters_{};
};

inline auto Mutex::lock() -> task<MutexGuard> {
    Awaitable wait{*this};
    co_await wait;
    co_return MutexGuard{*this};
}

inline void MutexGuard::reset() noexcept {
    if (mutex_ != nullptr) {
        std::exchange(mutex_, nullptr)->unlock();
    }
}

} // namespace muxio::sync
