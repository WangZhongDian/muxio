#pragma once

// Linux-only completion backend. Keep the body inert when an editor parses
// this header on another platform.
#if defined(__linux__)

#include <atomic>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <system_error>
#include <thread>
#include <utility>

#include <linux/io_uring.h>

#include <muxio/core/error.hpp>
#include <muxio/io/backend/uring/ring.hpp>

namespace muxio::io::uring {

/// A single reactor consumes CQEs. The submission lock also protects the
/// intrusive active list and serializes poisoning against all admissions.
class UringDriver {
public:
    UringDriver() noexcept = default;
    UringDriver(const UringDriver&) = delete;
    UringDriver& operator=(const UringDriver&) = delete;
    ~UringDriver() { detach_all(); }

    [[nodiscard]] auto open() noexcept -> status<error_code> {
        lock();
        if (failure_) {
            const auto error = failure_;
            unlock();
            return fail(error);
        }
        auto result = ring_.open();
        if (result) {
            stop_locked_ = false;
            stopped_.store(false, std::memory_order_release);
        }
        unlock();
        return result;
    }

    [[nodiscard]] bool valid() const noexcept { return ring_.valid(); }
    [[nodiscard]] bool stopped() const noexcept {
        return stopped_.load(std::memory_order_acquire);
    }

    /// Also used before synchronous socket probes: cancellation shields must
    /// not allow new operations to bypass a failed reactor's admission gate.
    [[nodiscard]] auto admission() noexcept -> status<error_code> {
        lock();
        const auto error = admission_error_locked();
        unlock();
        return error ? status<error_code>{fail(error)} : status<error_code>{};
    }

    void notify() noexcept { ring_.notify(); }

    [[nodiscard]] auto wait(int timeout_ms) noexcept -> status<error_code> {
        if (stopped()) {
            return fail(std::errc::operation_canceled);
        }
        while (cq_lock_.test_and_set(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        auto result = ring_.wait(timeout_ms, [this](std::uint64_t data, int value) noexcept {
            complete(data, value);
        });
        cq_lock_.clear(std::memory_order_release);
        if (!result) {
            lock();
            if (active_ != nullptr) {
                muxio::detail::fatal("io_uring transport failed with unretired request buffers");
            }
            unlock();
        }
        return result;
    }

    template <typename Prepare>
        requires std::invocable<Prepare&, io_uring_sqe&>
    [[nodiscard]] auto submit(Request* request, Prepare&& prepare) noexcept
        -> status<error_code> {
        Batch batch{*this};
        auto added = batch.add(request, std::forward<Prepare>(prepare));
        if (!added) {
            return added;
        }
        return batch.commit();
    }

    /// Batch holds the submission lock through SQE publication and enter.
    class Batch {
    public:
        explicit Batch(UringDriver& driver) noexcept : driver_(&driver) {
            driver_->lock();
            error_ = driver_->admission_error_locked();
        }
        Batch(const Batch&) = delete;
        Batch& operator=(const Batch&) = delete;
        ~Batch() {
            if (!committed_) {
                (void)commit();
            }
        }

        /// Preflight an indivisible group before publishing its first SQE.
        [[nodiscard]] auto reserve(unsigned count) noexcept -> status<error_code> {
            if (error_) {
                return fail(error_);
            }
            if (driver_ == nullptr) {
                return fail(std::errc::invalid_argument);
            }
            if (driver_->ring_.available_sqes() < count) {
                if (auto flushed = driver_->flush_locked(); !flushed) {
                    return flushed;
                }
                if (driver_->ring_.available_sqes() < count) {
                    return fail(std::errc::resource_unavailable_try_again);
                }
            }
            return {};
        }

        template <typename Prepare>
            requires std::invocable<Prepare&, io_uring_sqe&>
        [[nodiscard]] auto add(Request* request, Prepare&& prepare) noexcept
            -> status<error_code> {
            if (error_) {
                return fail(error_);
            }
            if (driver_ == nullptr || request == nullptr) {
                return fail(std::errc::invalid_argument);
            }
            if (request->active) {
                muxio::detail::fatal("io_uring request submitted twice before retirement");
            }
            auto* sqe = driver_->next_sqe_locked();
            // A backpressure retry may release the lock to retire CQEs. The
            // driver could have been poisoned in that interval.
            if (const auto error = driver_->admission_error_locked(); error) {
                return fail(error);
            }
            if (sqe == nullptr) {
                return fail(std::errc::resource_unavailable_try_again);
            }
            request->done.store(false, std::memory_order_relaxed);
            request->result = -EINPROGRESS;
            prepare(*sqe);
            sqe->user_data = reinterpret_cast<std::uint64_t>(request);
            driver_->link_locked(request);
            driver_->ring_.commit_sqe();
            return {};
        }

        [[nodiscard]] auto commit() noexcept -> status<error_code> {
            if (committed_) {
                return error_ ? status<error_code>{fail(error_)} : status<error_code>{};
            }
            committed_ = true;
            auto result = error_ ? status<error_code>{fail(error_)}
                                 : driver_->flush_locked();
            driver_->unlock();
            driver_ = nullptr;
            return result;
        }

    private:
        UringDriver* driver_ = nullptr;
        error_code error_{};
        bool committed_ = false;
    };

    /// Cancellation remains permitted after poison. Only the target CQE is a
    /// retirement fence; the cancel CQE uses user_data 0 and is ignored.
    [[nodiscard]] auto cancel(Request* request) noexcept -> status<error_code> {
        if (request == nullptr) {
            return fail(std::errc::invalid_argument);
        }
        lock();
        while (request->active && !request->cancel_queued) {
            if (queue_cancel_locked(request)) {
                (void)flush_locked();
            } else {
                (void)flush_locked();
                progress_locked();
            }
        }
        unlock();
        return {};
    }

    /// Poison is immutable. Keep the ring and reactor alive to retire the real
    /// CQEs, including operations belonging to cancellation-shielded tasks.
    void fail_all(error_code error) noexcept {
        lock();
        if (!failure_) {
            failure_ = error ? error : std::make_error_code(std::errc::io_error);
            cancel_all_locked();
        }
        unlock();
        notify();
    }

    template <typename Prepare>
        requires std::invocable<Prepare&, io_uring_sqe&>
    [[nodiscard]] auto submit_with_timeout(Request* request, Request* timer,
                                           __kernel_timespec* timeout,
                                           Prepare&& prepare) noexcept
        -> status<error_code> {
        if (request == nullptr || timer == nullptr || timeout == nullptr || request == timer) {
            return fail(std::errc::invalid_argument);
        }
        Batch batch{*this};
        if (auto reserved = batch.reserve(2); !reserved) {
            return reserved;
        }
        auto added = batch.add(request, [&](io_uring_sqe& sqe) {
            prepare(sqe);
            sqe.flags |= IOSQE_IO_LINK;
        });
        if (!added) {
            return added;
        }
        auto timed = batch.add(timer, [timeout](io_uring_sqe& sqe) noexcept {
            sqe.opcode = IORING_OP_LINK_TIMEOUT;
            sqe.addr = reinterpret_cast<std::uint64_t>(timeout);
            sqe.len = 1;
        });
        if (!timed) {
            // reserve(2) held the only producer lock, so SQ exhaustion cannot
            // occur here. Do not release a partially published linked group.
            muxio::detail::fatal("io_uring lost reserved linked-timeout SQE capacity");
        }
        return batch.commit();
    }

    [[nodiscard]] auto submit_nop(Request* request) noexcept -> status<error_code> {
        return submit(request, [](io_uring_sqe& sqe) noexcept {
            sqe.opcode = IORING_OP_NOP;
        });
    }

    /// Called after the normal reactor has joined. Never substitute close() or
    /// a stopped flag for CQE retirement: the kernel may still own frame buffers.
    void detach_all() noexcept {
        lock();
        stop_locked_ = true;
        cancel_all_locked();
        while (active_ != nullptr) {
            unlock();
            const auto result = wait(-1);
            lock();
            if (!result && active_ != nullptr) {
                muxio::detail::fatal("io_uring teardown cannot retire request buffers");
            }
        }
        ring_.close();
        stopped_.store(true, std::memory_order_release);
        unlock();
    }

private:
    void lock() noexcept {
        while (lock_.test_and_set(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }
    void unlock() noexcept { lock_.clear(std::memory_order_release); }

    [[nodiscard]] auto admission_error_locked() const noexcept -> error_code {
        if (failure_) {
            return failure_;
        }
        if (stop_locked_ || stopped() || !ring_.valid()) {
            return std::make_error_code(std::errc::bad_file_descriptor);
        }
        return {};
    }

    [[nodiscard]] auto next_sqe_locked() noexcept -> io_uring_sqe* {
        auto* sqe = ring_.next_sqe();
        if (sqe == nullptr) {
            (void)flush_locked();
            sqe = ring_.next_sqe();
        }
        return sqe;
    }

    /// Backpressure needs CQ progress even when the caller IS the reactor or
    /// Local's only worker. Drop the producer lock, then try to become the CQ
    /// consumer. A blocked reactor is notified first; never wait for its CQ lock
    /// while holding the producer lock that its completion callback needs.
    void progress_locked() noexcept {
        unlock();
        notify();
        if (!cq_lock_.test_and_set(std::memory_order_acquire)) {
            (void)ring_.drain([this](std::uint64_t data, int value) noexcept {
                complete(data, value);
            });
            cq_lock_.clear(std::memory_order_release);
        }
        std::this_thread::yield();
        lock();
    }

    [[nodiscard]] auto flush_locked() noexcept -> status<error_code> {
        for (;;) {
            auto result = ring_.flush();
            if (result) {
                return result;
            }
            if (result.error().value() == EAGAIN || result.error().value() == EBUSY) {
                progress_locked();
                continue;
            }
            if (active_ != nullptr) {
                // A non-retryable failed enter leaves ownership ambiguous.
                // close() cannot fence kernel access to accepted frame buffers.
                muxio::detail::fatal("io_uring submission failed with unretired request buffers");
            }
            return result;
        }
    }

    /// Does not unlock or flush: callers must discard raw list pointers before
    /// making CQ progress, since retirement may release their frames.
    [[nodiscard]] bool queue_cancel_locked(Request* request) noexcept {
        auto* sqe = ring_.next_sqe();
        if (sqe == nullptr) {
            return false;
        }
        sqe->opcode = IORING_OP_ASYNC_CANCEL;
        sqe->addr = reinterpret_cast<std::uint64_t>(request);
        sqe->cancel_flags = IORING_ASYNC_CANCEL_USERDATA;
        sqe->user_data = 0;
        ring_.commit_sqe();
        request->cancel_queued = true;
        return true;
    }

    void cancel_all_locked() noexcept {
        for (;;) {
            bool complete = true;
            for (auto* request = active_; request != nullptr; request = request->next) {
                if (!request->cancel_queued) {
                    if (!queue_cancel_locked(request)) {
                        complete = false;
                        break;
                    }
                }
            }
            // No node pointer survives this potentially unlocked retry. Start
            // from the live list again if the SQ could not hold all cancels.
            (void)flush_locked();
            if (complete) {
                return;
            }
            progress_locked();
        }
    }

    void link_locked(Request* request) noexcept {
        request->previous = nullptr;
        request->next = active_;
        if (active_ != nullptr) {
            active_->previous = request;
        }
        active_ = request;
        request->active = true;
        request->cancel_queued = false;
    }

    void complete(std::uint64_t user_data, int result) noexcept {
        if (user_data == 0) {
            return;
        }
        auto* request = reinterpret_cast<Request*>(user_data);
        lock();
        if (!request->active) {
            muxio::detail::fatal("io_uring completed an inactive request");
        }
        if (request->previous != nullptr) {
            request->previous->next = request->next;
        } else {
            active_ = request->next;
        }
        if (request->next != nullptr) {
            request->next->previous = request->previous;
        }
        request->previous = nullptr;
        request->next = nullptr;
        request->active = false;
        Waker waker = std::exchange(request->waker, Waker{});
        request->result = result;
        unlock();
        // A copied waker does not retain TaskControl. Cancellation may already
        // have resumed the task, so done must fence this final wake as well as
        // kernel retirement before a waiter can release its frame/control.
        waker.wake();
        request->done.store(true, std::memory_order_release);
        // No frame access after publishing done.
    }

    Ring ring_{};
    std::atomic_flag lock_ = ATOMIC_FLAG_INIT;
    std::atomic_flag cq_lock_ = ATOMIC_FLAG_INIT;
    std::atomic<bool> stopped_{false};
    Request* active_ = nullptr;
    error_code failure_{};
    bool stop_locked_ = false;
};

} // namespace muxio::io::uring

namespace muxio {

using backend_driver = io::uring::UringDriver;

} // namespace muxio

#endif // defined(__linux__)
