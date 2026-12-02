#pragma once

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

/// Completion backend driver. A single reactor consumes CQEs; submissions are
/// serialized with a spinlock because SQEs come from every scheduler worker.
/// The lock covers SQE publication and `io_uring_enter`, never a poll or wake.
class UringDriver {
public:
    UringDriver() noexcept = default;
    UringDriver(const UringDriver&) = delete;
    UringDriver& operator=(const UringDriver&) = delete;
    ~UringDriver() { detach_all(); }

    [[nodiscard]] auto open() noexcept -> status<error_code> {
        if (ring_.valid()) {
            return {};
        }
        stopped_.store(false, std::memory_order_release);
        return ring_.open();
    }

    [[nodiscard]] bool valid() const noexcept { return ring_.valid(); }
    [[nodiscard]] bool stopped() const noexcept {
        return stopped_.load(std::memory_order_acquire);
    }

    void notify() noexcept { ring_.notify(); }

    [[nodiscard]] auto wait(int timeout_ms) noexcept -> status<error_code> {
        if (stopped_.load(std::memory_order_acquire)) {
            return fail(std::errc::operation_canceled);
        }
        auto deliver = [this](std::uint64_t user_data, int result) noexcept {
            complete(user_data, result);
        };
        auto result = ring_.wait(timeout_ms, deliver);
        if (!result && !ring_.valid()) {
            stopped_.store(true, std::memory_order_release);
        }
        return result;
    }

    /// Submit one prepared SQE. The caller has already stored its waker in the
    /// request; `done` is cleared here so a previous generation cannot leak.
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

    /// Queue multiple requests and enter the kernel once. This is the batching
    /// path used when one logical step owns several operations.
    class Batch {
    public:
        explicit Batch(UringDriver& driver) noexcept : driver_(&driver) {
            driver_->lock();
            if (driver_->stopped_.load(std::memory_order_acquire)) {
                failed_ = true;
            }
        }

        Batch(const Batch&) = delete;
        Batch& operator=(const Batch&) = delete;

        ~Batch() {
            if (!committed_) {
                (void)commit();
            }
        }

        template <typename Prepare>
            requires std::invocable<Prepare&, io_uring_sqe&>
        [[nodiscard]] auto add(Request* request, Prepare&& prepare) noexcept
            -> status<error_code> {
            if (failed_ || driver_ == nullptr) {
                return fail(std::errc::bad_file_descriptor);
            }
            if (request == nullptr) {
                return fail(std::errc::invalid_argument);
            }
            auto* sqe = driver_->next_sqe_locked();
            if (sqe == nullptr) {
                auto flushed = driver_->flush_locked();
                if (!flushed) {
                    failed_ = true;
                    return flushed;
                }
                sqe = driver_->next_sqe_locked();
                if (sqe == nullptr) {
                    return fail(std::errc::resource_unavailable_try_again);
                }
            }
            request->done.store(false, std::memory_order_relaxed);
            request->result = -EINPROGRESS;
            prepare(*sqe);
            sqe->user_data = reinterpret_cast<std::uint64_t>(request);
            driver_->ring_.commit_sqe();
            ++pending_;
            return {};
        }

        [[nodiscard]] auto commit() noexcept -> status<error_code> {
            if (committed_) {
                return {};
            }
            committed_ = true;
            if (driver_ == nullptr) {
                return {};
            }
            status<error_code> result{};
            if (!failed_) {
                result = driver_->flush_locked();
            }
            driver_->unlock();
            driver_ = nullptr;
            return failed_ ? status<error_code>{fail(std::errc::bad_file_descriptor)}
                           : result;
        }

    private:
        UringDriver* driver_ = nullptr;
        unsigned pending_ = 0;
        bool committed_ = false;
        bool failed_ = false;
    };

    /// Cancel one in-flight request. The cancellation CQE carries user_data 0
    /// and is ignored by the reaper; the target request still completes with
    /// -ECANCELED (or its real result when the race was already won).
    [[nodiscard]] auto cancel(Request* request) noexcept -> status<error_code> {
        return submit_raw([request](io_uring_sqe& sqe) noexcept {
            sqe.opcode = IORING_OP_ASYNC_CANCEL;
            sqe.addr = reinterpret_cast<std::uint64_t>(request);
            sqe.cancel_flags = IORING_ASYNC_CANCEL_USERDATA;
        });
    }

    /// Link a request with `IORING_OP_LINK_TIMEOUT`. The timeout node reports
    /// `-ETIME`; the linked request reports `-ECANCELED` when it fires. Storage
    /// for `timeout` must outlive both completions (it normally lives in the
    /// awaiting frame).
    template <typename Prepare>
        requires std::invocable<Prepare&, io_uring_sqe&>
    [[nodiscard]] auto submit_with_timeout(Request* request, Request* timer,
                                           __kernel_timespec* timeout,
                                           Prepare&& prepare) noexcept
        -> status<error_code> {
        Batch batch{*this};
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
            return timed;
        }
        return batch.commit();
    }

    /// NOP batch used by the backend self-test. Each request completes with 0.
    [[nodiscard]] auto submit_nop(Request* request) noexcept -> status<error_code> {
        return submit(request, [](io_uring_sqe& sqe) noexcept {
            sqe.opcode = IORING_OP_NOP;
        });
    }

    /// Event-loop teardown. Closing the ring waits for every in-flight request,
    /// so buffers owned by frames that are about to be destroyed stay valid
    /// until this call returns. The stopped flag lets cancellation waiters
    /// leave without a completion that will never be reaped.
    void detach_all() noexcept {
        lock();
        if (!stop_locked_) {
            stop_locked_ = true;
            // close() waits for every in-flight request before returning, so
            // cancellation waiters must observe `stopped` only afterwards.
            ring_.close();
            stopped_.store(true, std::memory_order_release);
        }
        unlock();
    }

private:
    void lock() noexcept {
        while (lock_.test_and_set(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }

    void unlock() noexcept { lock_.clear(std::memory_order_release); }

    [[nodiscard]] auto next_sqe_locked() noexcept -> io_uring_sqe* {
        if (stopped_.load(std::memory_order_acquire)) {
            return nullptr;
        }
        return ring_.next_sqe();
    }

    [[nodiscard]] auto flush_locked() noexcept -> status<error_code> {
        auto result = ring_.flush();
        if (!result) {
            // A submission failure leaves SQE ownership ambiguous; retire the
            // ring so no queued request can complete into a freed frame.
            ring_.close();
            stopped_.store(true, std::memory_order_release);
        }
        return result;
    }

    template <typename Prepare>
        requires std::invocable<Prepare&, io_uring_sqe&>
    [[nodiscard]] auto submit_raw(Prepare&& prepare) noexcept -> status<error_code> {
        lock();
        if (stopped_.load(std::memory_order_acquire)) {
            unlock();
            return fail(std::errc::bad_file_descriptor);
        }
        auto* sqe = ring_.next_sqe();
        if (sqe == nullptr) {
            auto flushed = flush_locked();
            if (!flushed) {
                unlock();
                return flushed;
            }
            sqe = ring_.next_sqe();
            if (sqe == nullptr) {
                unlock();
                return fail(std::errc::resource_unavailable_try_again);
            }
        }
        prepare(*sqe);
        sqe->user_data = 0;
        ring_.commit_sqe();
        auto result = flush_locked();
        unlock();
        return result;
    }

    void complete(std::uint64_t user_data, int result) noexcept {
        if (user_data == 0) {
            return;
        }
        auto* request = reinterpret_cast<Request*>(user_data);
        Waker waker = std::exchange(request->waker, Waker{});
        request->result = result;
        request->done.store(true, std::memory_order_release);
        waker.wake();
    }

    Ring ring_{};
    std::atomic_flag lock_ = ATOMIC_FLAG_INIT;
    std::atomic<bool> stopped_{false};
    bool stop_locked_ = false;
};

} // namespace muxio::io::uring

namespace muxio {

using backend_driver = io::uring::UringDriver;

} // namespace muxio
