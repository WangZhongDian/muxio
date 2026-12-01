#pragma once

#include <cassert>
#include <cstddef>
#include <expected>
#include <mutex>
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

    [[nodiscard]] auto read_lock() -> task<expected<ReadGuard, error_code>>;
    [[nodiscard]] auto write_lock() -> task<expected<WriteGuard, error_code>>;

    [[nodiscard]] auto try_read_lock() noexcept -> expected<ReadGuard, error_code> {
        std::lock_guard lock{mutex_};
        if (!try_acquire_read_locked()) {
            return fail(std::errc::resource_unavailable_try_again);
        }
        return ReadGuard{*this};
    }

    [[nodiscard]] auto try_write_lock() noexcept -> expected<WriteGuard, error_code> {
        std::lock_guard lock{mutex_};
        if (!try_acquire_write_locked()) {
            return fail(std::errc::resource_unavailable_try_again);
        }
        return WriteGuard{*this};
    }

private:
    friend class ReadGuard;
    friend class WriteGuard;

    template <bool Write>
    class Awaitable : public detail::WaitAwaitableBase<Awaitable<Write>, RwLock> {
    public:
        explicit Awaitable(RwLock& lock) noexcept
            : Base(lock, Write ? &RwLock::cancel_writer : &RwLock::cancel_reader) {}
        Awaitable(const Awaitable&) = delete;
        Awaitable& operator=(const Awaitable&) = delete;

        [[nodiscard]] bool try_acquire() noexcept {
            std::lock_guard lock{owner_.mutex_};
            const bool acquired = [&]() noexcept {
                if constexpr (Write) {
                    return owner_.try_acquire_write_locked();
                } else {
                    return owner_.try_acquire_read_locked();
                }
            }();
            if (acquired) {
                node_.state = detail::WaitState::acquired;
            }
            return acquired;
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
            if constexpr (Write) {
                if (owner_.try_acquire_write_locked()) {
                    node_.state = detail::WaitState::acquired;
                    return true;
                }
                owner_.writers_.push_back(node_);
            } else {
                if (owner_.try_acquire_read_locked()) {
                    node_.state = detail::WaitState::acquired;
                    return true;
                }
                owner_.readers_waiting_.push_back(node_);
            }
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
        using Base = detail::WaitAwaitableBase<Awaitable<Write>, RwLock>;
        using Base::node_;
        using Base::owner_;
    };

    [[nodiscard]] bool try_acquire_read_locked() noexcept {
        if (writer_ || !writers_.empty()) {
            return false;
        }
        ++readers_;
        return true;
    }

    [[nodiscard]] bool try_acquire_write_locked() noexcept {
        if (writer_ || readers_ != 0 || reader_drains_ != 0 || !writers_.empty()) {
            return false;
        }
        writer_ = true;
        return true;
    }

    void grant_writer_locked(detail::WakeTicket& wake) noexcept {
        if (writer_ || readers_ != 0 || reader_drains_ != 0 || writers_.empty()) {
            return;
        }
        auto& node = writers_.front();
        assert(node.state == detail::WaitState::waiting);
        writer_ = true;
        node.state = detail::WaitState::granted;
        wake.capture(node);
        writers_.pop_front();
    }

    /// Select one writer, or snapshot the currently blocked readers. A reader
    /// drain reserves shared access even between batches when readers_ can be
    /// zero; writers cannot slip into that gap. New readers/writers never join
    /// an already selected snapshot.
    [[nodiscard]] bool select_waiters_locked(detail::WakeTicket& writer,
                                             detail::WaitQueue& readers) noexcept {
        if (writer_) {
            return false;
        }
        if (!writers_.empty()) {
            grant_writer_locked(writer);
            return false;
        }
        if (readers_waiting_.empty()) {
            return false;
        }
        readers.take_all(readers_waiting_);
        ++reader_drains_;
        return true;
    }

    void drain_readers(detail::WaitQueue& pending) noexcept {
        for (;;) {
            detail::WakeBatch wakes;
            detail::WakeTicket writer;
            bool done;
            {
                std::lock_guard lock{mutex_};
                assert(!writer_ && reader_drains_ != 0);
                while (!pending.empty() && !wakes.full()) {
                    auto& node = pending.front();
                    assert(node.state == detail::WaitState::waiting);
                    ++readers_;
                    node.state = detail::WaitState::granted;
                    wakes.push(node);
                    pending.pop_front();
                }
                done = pending.empty();
                if (done) {
                    --reader_drains_;
                    // All reserved readers may have been cancelled before
                    // selection. Do not leave a queued writer stranded.
                    grant_writer_locked(writer);
                }
            }
            wakes.wake_all();
            writer.wake();
            if (done) {
                return;
            }
        }
    }

    void notify_selected(detail::WakeTicket& writer, detail::WaitQueue& readers,
                         bool drain) noexcept {
        writer.wake();
        if (drain) {
            drain_readers(readers);
        }
    }

    void unlock_read() noexcept {
        detail::WakeTicket writer;
        detail::WaitQueue readers;
        bool drain;
        {
            std::lock_guard lock{mutex_};
            assert(readers_ != 0);
            --readers_;
            drain = select_waiters_locked(writer, readers);
        }
        notify_selected(writer, readers, drain);
    }

    void unlock_write() noexcept {
        detail::WakeTicket writer;
        detail::WaitQueue readers;
        bool drain;
        {
            std::lock_guard lock{mutex_};
            assert(writer_);
            writer_ = false;
            drain = select_waiters_locked(writer, readers);
        }
        notify_selected(writer, readers, drain);
    }

    static void cancel_writer(RwLock& lock, detail::WaitNode& node) noexcept {
        detail::WakeTicket writer;
        detail::WaitQueue readers;
        bool drain;
        {
            std::lock_guard guard{lock.mutex_};
            const auto state = node.state;
            if (state == detail::WaitState::completed ||
                state == detail::WaitState::idle ||
                state == detail::WaitState::cancelled) {
                return;
            }
            node.state = detail::WaitState::cancelled;
            detail::WaitQueue::erase(node);
            if (state == detail::WaitState::granted ||
                state == detail::WaitState::acquired) {
                assert(lock.writer_);
                lock.writer_ = false;
            }
            // Removing either an authorized writer or the last queued writer
            // may enable progress, even while existing readers are active.
            drain = lock.select_waiters_locked(writer, readers);
        }
        lock.notify_selected(writer, readers, drain);
    }

    static void cancel_reader(RwLock& lock, detail::WaitNode& node) noexcept {
        detail::WakeTicket writer;
        detail::WaitQueue readers;
        bool drain;
        {
            std::lock_guard guard{lock.mutex_};
            const auto state = node.state;
            if (state == detail::WaitState::completed ||
                state == detail::WaitState::idle ||
                state == detail::WaitState::cancelled) {
                return;
            }
            node.state = detail::WaitState::cancelled;
            detail::WaitQueue::erase(node);
            if (state == detail::WaitState::granted ||
                state == detail::WaitState::acquired) {
                assert(lock.readers_ != 0);
                --lock.readers_;
            }
            drain = lock.select_waiters_locked(writer, readers);
        }
        lock.notify_selected(writer, readers, drain);
    }

    std::size_t readers_ = 0;
    std::size_t reader_drains_ = 0;
    bool writer_ = false;
    std::mutex mutex_{};
    detail::WaitQueue readers_waiting_{};
    detail::WaitQueue writers_{};
};

inline auto RwLock::read_lock() -> task<expected<ReadGuard, error_code>> {
    Awaitable<false> wait{*this};
    auto acquired = co_await wait;
    if (!acquired) {
        co_return fail(std::move(acquired).error());
    }
    co_return expected<ReadGuard, error_code>{ReadGuard{*this}};
}

inline auto RwLock::write_lock() -> task<expected<WriteGuard, error_code>> {
    Awaitable<true> wait{*this};
    auto acquired = co_await wait;
    if (!acquired) {
        co_return fail(std::move(acquired).error());
    }
    co_return expected<WriteGuard, error_code>{WriteGuard{*this}};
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
