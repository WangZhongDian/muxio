#pragma once

#include <cassert>
#include <coroutine>
#include <cstddef>
#include <expected>
#include <limits>
#include <utility>

#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/sync/wait_queue.hpp>

namespace muxio::sync {

class Semaphore;

class [[nodiscard]] Permit {
public:
    Permit() noexcept = default;
    Permit(Semaphore& semaphore, std::size_t count) noexcept
        : semaphore_(&semaphore), count_(count) {}
    Permit(Permit&& other) noexcept
        : semaphore_(std::exchange(other.semaphore_, nullptr)),
          count_(std::exchange(other.count_, 0)) {}

    Permit& operator=(Permit&& other) noexcept {
        if (this != &other) {
            reset();
            semaphore_ = std::exchange(other.semaphore_, nullptr);
            count_ = std::exchange(other.count_, 0);
        }
        return *this;
    }

    Permit(const Permit&) = delete;
    Permit& operator=(const Permit&) = delete;
    ~Permit() { reset(); }

    [[nodiscard]] std::size_t count() const noexcept { return count_; }
    void release() noexcept { reset(); }

private:
    void reset() noexcept;

    Semaphore* semaphore_ = nullptr;
    std::size_t count_ = 0;
};

class Semaphore {
public:
    explicit Semaphore(std::size_t initial = 0) noexcept : available_(initial) {}
    Semaphore(const Semaphore&) = delete;
    Semaphore& operator=(const Semaphore&) = delete;

    class Awaitable {
    public:
        explicit Awaitable(Semaphore& semaphore) noexcept : semaphore_(semaphore) {}
        Awaitable(const Awaitable&) = delete;
        Awaitable& operator=(const Awaitable&) = delete;

        [[nodiscard]] bool await_ready() noexcept {
            if (semaphore_.available_ == 0) {
                return false;
            }
            --semaphore_.available_;
            return true;
        }

        template <typename Promise>
            requires PromiseWithWaker<Promise>
        void await_suspend(std::coroutine_handle<Promise> h) noexcept {
            node_.waker = h.promise().waker();
            semaphore_.waiters_.push_back(node_);
        }
        void await_resume() const noexcept {}
        ~Awaitable() {
            if (node_.linked) {
                semaphore_.waiters_.erase(node_);
                if (node_.granted) {
                    semaphore_.release();
                }
            }
        }

    private:
        Semaphore& semaphore_;
        detail::WaitNode node_{};
    };

    [[nodiscard]] auto acquire() -> task<Permit>;
    [[nodiscard]] std::size_t available() const noexcept { return available_; }

    [[nodiscard]] auto try_acquire() noexcept -> expected<Permit> {
        if (available_ == 0) {
            return fail(std::errc::resource_unavailable_try_again);
        }
        --available_;
        return Permit{*this, 1};
    }

    void release(std::size_t count = 1) noexcept {
        for (std::size_t i = 0; i < count; ++i) {
            if (!waiters_.empty()) {
                auto& node = waiters_.front();
                node.granted = true;
                waiters_.pop_front();
                node.waker.wake();
            } else {
                assert(available_ < std::numeric_limits<std::size_t>::max());
                ++available_;
            }
        }
    }

private:
    friend class Permit;
    friend class detail::WaitAwaitable<Semaphore>;

    bool try_acquire(detail::WaitNode&) noexcept {
        if (available_ == 0) {
            return false;
        }
        --available_;
        return true;
    }

    void enqueue(detail::WaitNode& node) noexcept { waiters_.push_back(node); }
    void cancel(detail::WaitNode& node) noexcept {
        waiters_.erase(node);
        if (node.granted) {
            release();
        }
    }

    std::size_t available_;
    detail::WaitQueue waiters_{};
};

inline auto Semaphore::acquire() -> task<Permit> {
    co_await detail::WaitAwaitable<Semaphore>{*this};
    co_return Permit{*this, 1};
}

inline void Permit::reset() noexcept {
    if (semaphore_ != nullptr) {
        std::exchange(semaphore_, nullptr)->release(count_);
        count_ = 0;
    }
}

} // namespace muxio::sync
