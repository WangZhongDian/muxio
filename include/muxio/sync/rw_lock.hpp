#pragma once

#include <cassert>
#include <coroutine>
#include <cstddef>
#include <expected>
#include <utility>

#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/sync/wait_queue.hpp>

namespace muxio::sync {

class RwLock;

class [[nodiscard]] ReadGuard {
public:
    ReadGuard() noexcept = default;
    explicit ReadGuard(RwLock& lock) noexcept : lock_(&lock) {}
    ReadGuard(ReadGuard&& other) noexcept : lock_(std::exchange(other.lock_, nullptr)) {}
    ReadGuard& operator=(ReadGuard&& other) noexcept {
        if (this != &other) {
            reset();
            lock_ = std::exchange(other.lock_, nullptr);
        }
        return *this;
    }
    ReadGuard(const ReadGuard&) = delete;
    ReadGuard& operator=(const ReadGuard&) = delete;
    ~ReadGuard() { reset(); }
    void unlock() noexcept { reset(); }
    [[nodiscard]] bool owns_lock() const noexcept { return lock_ != nullptr; }

private:
    void reset() noexcept;
    RwLock* lock_ = nullptr;
};

class [[nodiscard]] WriteGuard {
public:
    WriteGuard() noexcept = default;
    explicit WriteGuard(RwLock& lock) noexcept : lock_(&lock) {}
    WriteGuard(WriteGuard&& other) noexcept : lock_(std::exchange(other.lock_, nullptr)) {}
    WriteGuard& operator=(WriteGuard&& other) noexcept {
        if (this != &other) {
            reset();
            lock_ = std::exchange(other.lock_, nullptr);
        }
        return *this;
    }
    WriteGuard(const WriteGuard&) = delete;
    WriteGuard& operator=(const WriteGuard&) = delete;
    ~WriteGuard() { reset(); }
    void unlock() noexcept { reset(); }
    [[nodiscard]] bool owns_lock() const noexcept { return lock_ != nullptr; }

private:
    void reset() noexcept;
    RwLock* lock_ = nullptr;
};

/// Writer-preferring asynchronous read/write lock. New readers queue behind a
/// waiting writer, so a continuous reader stream cannot starve writers.
class RwLock {
public:
    RwLock() noexcept = default;
    RwLock(const RwLock&) = delete;
    RwLock& operator=(const RwLock&) = delete;

    [[nodiscard]] auto read_lock() -> task<ReadGuard>;
    [[nodiscard]] auto write_lock() -> task<WriteGuard>;

    [[nodiscard]] auto try_read_lock() noexcept -> expected<ReadGuard> {
        if (writer_ || !writers_.empty()) {
            return fail(std::errc::resource_unavailable_try_again);
        }
        ++readers_;
        return ReadGuard{*this};
    }

    [[nodiscard]] auto try_write_lock() noexcept -> expected<WriteGuard> {
        if (writer_ || readers_ != 0) {
            return fail(std::errc::resource_unavailable_try_again);
        }
        writer_ = true;
        return WriteGuard{*this};
    }

private:
    friend class ReadGuard;
    friend class WriteGuard;

    void unlock_read() noexcept {
        assert(readers_ != 0);
        if (--readers_ == 0) {
            grant_writer();
        }
    }

    void unlock_write() noexcept {
        assert(writer_);
        writer_ = false;
        if (writers_.empty()) {
            grant_readers();
        } else {
            grant_writer();
        }
    }

    template <bool Write>
    class Awaitable {
    public:
        explicit Awaitable(RwLock& lock) noexcept : lock_(lock) {}
        Awaitable(const Awaitable&) = delete;
        Awaitable& operator=(const Awaitable&) = delete;

        [[nodiscard]] bool await_ready() noexcept {
            if constexpr (Write) {
                if (lock_.writer_ || lock_.readers_ != 0) {
                    return false;
                }
                lock_.writer_ = true;
            } else {
                if (lock_.writer_ || !lock_.writers_.empty()) {
                    return false;
                }
                ++lock_.readers_;
            }
            return true;
        }

        template <typename Promise>
            requires PromiseWithWaker<Promise>
        void await_suspend(std::coroutine_handle<Promise> h) noexcept {
            node_.waker = h.promise().waker();
            if constexpr (Write) {
                lock_.writers_.push_back(node_);
            } else {
                lock_.readers_waiting_.push_back(node_);
            }
        }
        void await_resume() const noexcept {}
        ~Awaitable() {
            if (!node_.linked) {
                return;
            }
            if constexpr (Write) {
                lock_.writers_.erase(node_);
                if (node_.granted) {
                    lock_.unlock_write();
                }
            } else {
                lock_.readers_waiting_.erase(node_);
                if (node_.granted) {
                    lock_.unlock_read();
                }
            }
        }

    private:
        RwLock& lock_;
        detail::WaitNode node_{};
    };

    struct ReadState {
        RwLock* lock;

        bool try_acquire(detail::WaitNode&) noexcept {
            if (lock->writer_ || !lock->writers_.empty()) {
                return false;
            }
            ++lock->readers_;
            return true;
        }
        void enqueue(detail::WaitNode& node) noexcept {
            lock->readers_waiting_.push_back(node);
        }
        void cancel(detail::WaitNode& node) noexcept {
            lock->readers_waiting_.erase(node);
            if (node.granted) {
                lock->unlock_read();
            }
        }
    };

    struct WriteState {
        RwLock* lock;

        bool try_acquire(detail::WaitNode&) noexcept {
            if (lock->writer_ || lock->readers_ != 0) {
                return false;
            }
            lock->writer_ = true;
            return true;
        }
        void enqueue(detail::WaitNode& node) noexcept {
            lock->writers_.push_back(node);
        }
        void cancel(detail::WaitNode& node) noexcept {
            lock->writers_.erase(node);
            if (node.granted) {
                lock->unlock_write();
            }
        }
    };

    void grant_writer() noexcept {
        if (writer_ || readers_ != 0 || writers_.empty()) {
            return;
        }
        auto& node = writers_.front();
        writer_ = true;
        node.granted = true;
        writers_.pop_front();
        node.waker.wake();
    }

    void grant_readers() noexcept {
        assert(!writer_ && readers_ == 0);
        while (!readers_waiting_.empty()) {
            auto& node = readers_waiting_.front();
            ++readers_;
            node.granted = true;
            readers_waiting_.pop_front();
            node.waker.wake();
        }
    }

    std::size_t readers_ = 0;
    bool writer_ = false;
    detail::WaitQueue readers_waiting_{};
    detail::WaitQueue writers_{};
};

inline auto RwLock::read_lock() -> task<ReadGuard> {
    Awaitable<false> wait{*this};
    co_await wait;
    co_return ReadGuard{*this};
}

inline auto RwLock::write_lock() -> task<WriteGuard> {
    Awaitable<true> wait{*this};
    co_await wait;
    co_return WriteGuard{*this};
}

inline void ReadGuard::reset() noexcept {
    if (lock_ != nullptr) {
        std::exchange(lock_, nullptr)->unlock_read();
    }
}

inline void WriteGuard::reset() noexcept {
    if (lock_ != nullptr) {
        std::exchange(lock_, nullptr)->unlock_write();
    }
}

} // namespace muxio::sync
