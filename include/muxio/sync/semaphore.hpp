#pragma once

#include <cassert>
#include <cstddef>
#include <expected>
#include <limits>
#include <mutex>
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

    class Awaitable : public detail::WaitAwaitableBase<Awaitable, Semaphore> {
    public:
        explicit Awaitable(Semaphore& semaphore) noexcept
            : Base(semaphore, &Semaphore::cancel_waiter) {}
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
        using Base = detail::WaitAwaitableBase<Awaitable, Semaphore>;
        using Base::node_;
        using Base::owner_;
    };

    [[nodiscard]] auto acquire() -> task<expected<Permit, error_code>>;

    [[nodiscard]] std::size_t available() const noexcept {
        std::lock_guard lock{mutex_};
        return available_;
    }

    [[nodiscard]] auto try_acquire() noexcept -> expected<Permit, error_code> {
        std::lock_guard lock{mutex_};
        if (!try_acquire_locked()) {
            return fail(std::errc::resource_unavailable_try_again);
        }
        return Permit{*this, 1};
    }

    void release(std::size_t count = 1) noexcept {
        for (std::size_t i = 0; i < count; ++i) {
            detail::WakeTicket waker;
            {
                std::lock_guard lock{mutex_};
                release_one_locked(waker);
            }
            waker.wake();
        }
    }

private:
    friend class Awaitable;

    [[nodiscard]] bool try_acquire_locked() noexcept {
        if (available_ == 0) {
            return false;
        }
        --available_;
        return true;
    }

    void release_one_locked(detail::WakeTicket& waker) noexcept {
        if (!waiters_.empty()) {
            auto& node = waiters_.front();
            assert(node.state == detail::WaitState::waiting);
            node.state = detail::WaitState::granted;
            waker.capture(node);
            waiters_.pop_front();
            return;
        }
        assert(available_ < std::numeric_limits<std::size_t>::max());
        ++available_;
    }

    static void cancel_waiter(Semaphore& semaphore, detail::WaitNode& node) noexcept {
        detail::WakeTicket waker;
        {
            std::lock_guard lock{semaphore.mutex_};
            const auto state = node.state;
            if (state == detail::WaitState::completed ||
                state == detail::WaitState::idle ||
                state == detail::WaitState::cancelled) {
                return;
            }
            node.state = detail::WaitState::cancelled;
            semaphore.waiters_.erase(node);
            if (state == detail::WaitState::granted ||
                state == detail::WaitState::acquired) {
                semaphore.release_one_locked(waker);
            }
        }
        waker.wake();
    }

    mutable std::mutex mutex_{};
    std::size_t available_;
    detail::WaitQueue waiters_{};
};

inline auto Semaphore::acquire() -> task<expected<Permit, error_code>> {
    Awaitable wait{*this};
    auto acquired = co_await wait;
    if (!acquired) {
        co_return fail(std::move(acquired).error());
    }
    co_return expected<Permit, error_code>{Permit{*this, 1}};
}

inline void Permit::reset() noexcept {
    if (semaphore_ != nullptr) {
        std::exchange(semaphore_, nullptr)->release(count_);
        count_ = 0;
    }
}

} // namespace muxio::sync
