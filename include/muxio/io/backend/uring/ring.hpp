#pragma once

// Linux-only io_uring ring. Keep the body inert when an editor parses this
// header on another platform.
#if defined(__linux__)

#include <atomic>
#include <cerrno>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <expected>
#include <system_error>
#include <thread>
#include <utility>

#include <linux/io_uring.h>
#include <poll.h>
#include <sys/eventfd.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

#include <muxio/core/error.hpp>
#include <muxio/core/waker.hpp>

namespace muxio::io::uring {

/// One in-flight request. The node lives in the awaiting coroutine frame, so a
/// completion publishes `done` (release) only after unlinking, copying the
/// result and invoking its waker. This fences both kernel and waker access.
struct Request {
    std::atomic<bool> done{false};
    int result = -EINPROGRESS;
    Waker waker{};
    // Protected by the driver's submission lock, including CQE retirement.
    Request* previous = nullptr;
    Request* next = nullptr;
    bool active = false;
    bool cancel_queued = false;
};

namespace detail {

#if defined(MUXIO_TEST_FAULTS)
// Per-submitter injection; never changes kernel ownership or CQE retirement.
inline thread_local int enter_error = 0;
inline thread_local unsigned enter_failures = 0;
inline void fail_uring_enter(int error, unsigned count = 1) noexcept {
    enter_error = error;
    enter_failures = count;
}
#endif

[[nodiscard]] inline auto load_acquire(const unsigned* value) noexcept -> unsigned {
    return __atomic_load_n(value, __ATOMIC_ACQUIRE);
}

inline void store_release(unsigned* value, unsigned next) noexcept {
    __atomic_store_n(value, next, __ATOMIC_RELEASE);
}

} // namespace detail

/// Raw io_uring owner: setup, mmap, SQE publication and CQE draining. The
/// submission lock lives in `UringDriver`; this class is single-consumer for
/// completions and serialized by the caller for submissions.
class Ring {
public:
    Ring() noexcept = default;
    Ring(const Ring&) = delete;
    Ring& operator=(const Ring&) = delete;
    ~Ring() { close(); }

    [[nodiscard]] static auto supported() noexcept -> bool {
        io_uring_params params{};
        const long fd = ::syscall(__NR_io_uring_setup, 1U, &params);
        if (fd < 0) {
            return false;
        }
        ::close(static_cast<int>(fd));
        return true;
    }

    [[nodiscard]] auto open(unsigned entries = 256) noexcept -> status<error_code> {
        if (fd_ >= 0) {
            return {};
        }
        io_uring_params params{};
        const long ring_fd = ::syscall(__NR_io_uring_setup, entries, &params);
        if (ring_fd < 0) {
            return fail(error_code{errno, std::generic_category()});
        }
        fd_ = static_cast<int>(ring_fd);
        if (auto mapped = map_rings(params); !mapped) {
            close();
            return mapped;
        }
        ring_event_fd_ = ::eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
        wake_fd_ = ::eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
        if (ring_event_fd_ < 0 || wake_fd_ < 0) {
            const error_code error{errno, std::generic_category()};
            close();
            return fail(error);
        }
        // The kernel writes the eventfd whenever a CQE is posted. The reactor
        // polls it together with the external wake descriptor, so it never has
        // to spin or guess a completion timeout.
        if (::syscall(__NR_io_uring_register, fd_, IORING_REGISTER_EVENTFD,
                      &ring_event_fd_, 1U) < 0) {
            const error_code error{errno, std::generic_category()};
            close();
            return fail(error);
        }
        return {};
    }

    void close() noexcept {
        if (fd_ >= 0) {
            // The owner must retire every buffer-bearing CQE first. close(2)
            // is NOT a synchronous cancellation fence for io_uring requests.
            ::close(fd_);
            fd_ = -1;
        }
        if (ring_event_fd_ >= 0) {
            ::close(ring_event_fd_);
            ring_event_fd_ = -1;
        }
        if (wake_fd_ >= 0) {
            ::close(wake_fd_);
            wake_fd_ = -1;
        }
        if (sqes_ != nullptr) {
            ::munmap(sqes_, sqes_size_);
            sqes_ = nullptr;
            sqes_size_ = 0;
        }
        const bool single_mmap = cq_ptr_ == sq_ptr_;
        if (cq_ptr_ != nullptr && !single_mmap) {
            ::munmap(cq_ptr_, cq_map_size_);
        }
        if (sq_ptr_ != nullptr) {
            ::munmap(sq_ptr_, sq_map_size_);
        }
        sq_ptr_ = nullptr;
        sq_map_size_ = 0;
        cq_ptr_ = nullptr;
        cq_map_size_ = 0;
        sq_head_ = nullptr;
        sq_tail_ = nullptr;
        sq_mask_ = nullptr;
        sq_entries_ = nullptr;
        sq_flags_ = nullptr;
        sq_array_ = nullptr;
        cq_head_ = nullptr;
        cq_tail_ = nullptr;
        cq_mask_ = nullptr;
        cq_entries_ = nullptr;
        cq_overflow_ = nullptr;
        cqes_ = nullptr;
        queued_ = 0;
    }

    [[nodiscard]] bool valid() const noexcept { return fd_ >= 0; }
    [[nodiscard]] int native_handle() const noexcept { return fd_; }
    [[nodiscard]] int ring_event_fd() const noexcept { return ring_event_fd_; }
    [[nodiscard]] int wake_fd() const noexcept { return wake_fd_; }

    /// Sample under the driver's submission lock. The kernel may consume SQEs
    /// concurrently, so available capacity can only increase until publication.
    [[nodiscard]] auto available_sqes() const noexcept -> unsigned {
        if (!valid()) {
            return 0;
        }
        const unsigned head = detail::load_acquire(sq_head_);
        const unsigned tail = detail::load_acquire(sq_tail_);
        return *sq_entries_ - (tail - head);
    }

    /// Next free SQE, or nullptr when the submission queue is full.
    [[nodiscard]] auto next_sqe() noexcept -> io_uring_sqe* {
        if (!valid()) {
            return nullptr;
        }
        const unsigned head = detail::load_acquire(sq_head_);
        const unsigned tail = detail::load_acquire(sq_tail_);
        if (tail - head >= *sq_entries_) {
            return nullptr;
        }
        queued_index_ = tail & *sq_mask_;
        auto* sqe = &sqes_[queued_index_];
        std::memset(sqe, 0, sizeof(*sqe));
        return sqe;
    }

    void commit_sqe() noexcept {
        sq_array_[queued_index_] = queued_index_;
        detail::store_release(sq_tail_, detail::load_acquire(sq_tail_) + 1U);
        ++queued_;
    }

    [[nodiscard]] auto flush() noexcept -> status<error_code> {
        while (queued_ > 0) {
#if defined(MUXIO_TEST_FAULTS)
            if (detail::enter_failures != 0) {
                --detail::enter_failures;
                return fail(error_code{detail::enter_error, std::generic_category()});
            }
#endif
            const long submitted = ::syscall(__NR_io_uring_enter, fd_, queued_, 0U, 0U,
                                             nullptr, 0U);
            if (submitted < 0) {
                if (errno == EINTR) {
                    continue;
                }
                return fail(error_code{errno, std::generic_category()});
            }
            if (submitted == 0) {
                return fail(std::errc::io_error);
            }
            // Retain unsubmitted SQEs on EAGAIN/EBUSY and partial submission.
            // The caller keeps every accepted frame alive while retrying.
            queued_ -= static_cast<unsigned>(submitted);
        }
        return {};
    }

    [[nodiscard]] auto queued() const noexcept -> unsigned { return queued_; }

    void notify() noexcept {
        if (wake_fd_ < 0) {
            return;
        }
        const std::uint64_t value = 1;
        const ssize_t ignored = ::write(wake_fd_, &value, sizeof(value));
        (void)ignored;
    }

    /// Drain every posted CQE. `deliver` receives the user_data and result.
    template <typename Deliver>
        requires std::invocable<Deliver&, std::uint64_t, int>
    auto drain(Deliver&& deliver) noexcept -> bool {
        if (!valid()) {
            return false;
        }
        bool reaped = false;
        for (;;) {
            unsigned head = detail::load_acquire(cq_head_);
            const unsigned tail = detail::load_acquire(cq_tail_);
            while (head != tail) {
                io_uring_cqe* cqe = &cqes_[head & *cq_mask_];
                const std::uint64_t user_data = cqe->user_data;
                const int result = cqe->res;
                ++head;
                detail::store_release(cq_head_, head);
                deliver(user_data, result);
                reaped = true;
            }
            if (!no_drop_ && detail::load_acquire(cq_overflow_) != 0U) {
                muxio::detail::fatal("io_uring lost a completion; cannot retire request buffers");
            }
            if ((detail::load_acquire(sq_flags_) & IORING_SQ_CQ_OVERFLOW) == 0U) {
                break;
            }
            // NODROP kernels retain overflowed CQEs internally. Recover them
            // before sleeping; failure is not a buffer-reclamation fence.
            long result;
            do {
                result = ::syscall(__NR_io_uring_enter, fd_, 0U, 0U,
                                   IORING_ENTER_GETEVENTS, nullptr, 0U);
            } while (result < 0 && errno == EINTR);
            if (result < 0) {
                if (errno == EBUSY || errno == EAGAIN) {
                    // GETEVENTS may have moved only part of the overflow. Drain
                    // that part and retry rather than discarding CQE ownership.
                    std::this_thread::yield();
                    continue;
                }
                muxio::detail::fatal("io_uring cannot recover overflowed completions");
            }
        }
        return reaped;
    }

    /// Wait up to `timeout_ms` for a completion or an external wake, then drain.
    template <typename Deliver>
        requires std::invocable<Deliver&, std::uint64_t, int>
    auto wait(int timeout_ms, Deliver&& deliver) noexcept -> status<error_code> {
        if (!valid()) {
            if (timeout_ms > 0) {
                timespec req{timeout_ms / 1000, (timeout_ms % 1000) * 1'000'000L};
                while (::nanosleep(&req, &req) < 0 && errno == EINTR) {
                }
            }
            return {};
        }
        // Clear a stale kernel signal before sampling the CQ. A completion
        // posted after this point either lands in the CQ we drain or signals
        // the eventfd that the poll below observes.
        drain_eventfd(ring_event_fd_);
        if (drain(deliver)) {
            return {};
        }
        pollfd fds[2] = {
            pollfd{.fd = ring_event_fd_, .events = POLLIN, .revents = 0},
            pollfd{.fd = wake_fd_, .events = POLLIN, .revents = 0},
        };
        int ready;
        do {
            ready = ::poll(fds, 2, timeout_ms);
        } while (ready < 0 && errno == EINTR);
        if (ready < 0) {
            return fail(error_code{errno, std::generic_category()});
        }
        if (((fds[0].revents | fds[1].revents) & (POLLERR | POLLHUP | POLLNVAL)) != 0) {
            return fail(std::errc::io_error);
        }
        if ((fds[1].revents & POLLIN) != 0) {
            drain_eventfd(wake_fd_);
        }
        if ((fds[0].revents & POLLIN) != 0) {
            drain_eventfd(ring_event_fd_);
        }
        (void)drain(deliver);
        return {};
    }

private:
    [[nodiscard]] auto map_rings(const io_uring_params& params) noexcept
        -> status<error_code> {
        const std::size_t sq_size =
            params.sq_off.array + params.sq_entries * sizeof(unsigned);
        const std::size_t cq_size =
            params.cq_off.cqes + params.cq_entries * sizeof(io_uring_cqe);
        const bool single = (params.features & IORING_FEAT_SINGLE_MMAP) != 0;
        sq_map_size_ = sq_size;
        if (single && cq_size > sq_size) {
            sq_map_size_ = cq_size;
        }
        void* sq = ::mmap(nullptr, sq_map_size_, PROT_READ | PROT_WRITE,
                          MAP_SHARED | MAP_POPULATE, fd_, IORING_OFF_SQ_RING);
        if (sq == MAP_FAILED) {
            return fail(error_code{errno, std::generic_category()});
        }
        sq_ptr_ = sq;
        auto* sq_bytes = static_cast<std::byte*>(sq);
        sq_head_ = reinterpret_cast<unsigned*>(sq_bytes + params.sq_off.head);
        sq_tail_ = reinterpret_cast<unsigned*>(sq_bytes + params.sq_off.tail);
        sq_mask_ = reinterpret_cast<unsigned*>(sq_bytes + params.sq_off.ring_mask);
        sq_entries_ =
            reinterpret_cast<unsigned*>(sq_bytes + params.sq_off.ring_entries);
        sq_flags_ = reinterpret_cast<unsigned*>(sq_bytes + params.sq_off.flags);
        no_drop_ = (params.features & IORING_FEAT_NODROP) != 0;
        sq_array_ = reinterpret_cast<unsigned*>(sq_bytes + params.sq_off.array);

        if (single) {
            cq_ptr_ = sq;
            cq_map_size_ = sq_map_size_;
        } else {
            cq_map_size_ = cq_size;
            cq_ptr_ = ::mmap(nullptr, cq_map_size_, PROT_READ | PROT_WRITE,
                             MAP_SHARED | MAP_POPULATE, fd_, IORING_OFF_CQ_RING);
            if (cq_ptr_ == MAP_FAILED) {
                cq_ptr_ = nullptr;
                return fail(error_code{errno, std::generic_category()});
            }
        }
        auto* cq_bytes = static_cast<std::byte*>(cq_ptr_);
        cq_head_ = reinterpret_cast<unsigned*>(cq_bytes + params.cq_off.head);
        cq_tail_ = reinterpret_cast<unsigned*>(cq_bytes + params.cq_off.tail);
        cq_mask_ = reinterpret_cast<unsigned*>(cq_bytes + params.cq_off.ring_mask);
        cq_entries_ =
            reinterpret_cast<unsigned*>(cq_bytes + params.cq_off.ring_entries);
        cq_overflow_ = reinterpret_cast<unsigned*>(cq_bytes + params.cq_off.overflow);
        cqes_ = reinterpret_cast<io_uring_cqe*>(cq_bytes + params.cq_off.cqes);

        sqes_size_ = params.sq_entries * sizeof(io_uring_sqe);
        void* sqes = ::mmap(nullptr, sqes_size_, PROT_READ | PROT_WRITE,
                            MAP_SHARED | MAP_POPULATE, fd_, IORING_OFF_SQES);
        if (sqes == MAP_FAILED) {
            return fail(error_code{errno, std::generic_category()});
        }
        sqes_ = static_cast<io_uring_sqe*>(sqes);
        return {};
    }

    static void drain_eventfd(int fd) noexcept {
        if (fd < 0) {
            return;
        }
        std::uint64_t value = 0;
        while (::read(fd, &value, sizeof(value)) > 0) {
        }
    }

    int fd_ = -1;
    int ring_event_fd_ = -1;
    int wake_fd_ = -1;
    void* sq_ptr_ = nullptr;
    std::size_t sq_map_size_ = 0;
    void* cq_ptr_ = nullptr;
    std::size_t cq_map_size_ = 0;
    io_uring_sqe* sqes_ = nullptr;
    std::size_t sqes_size_ = 0;
    unsigned* sq_head_ = nullptr;
    unsigned* sq_tail_ = nullptr;
    unsigned* sq_mask_ = nullptr;
    unsigned* sq_entries_ = nullptr;
    unsigned* sq_flags_ = nullptr;
    unsigned* sq_array_ = nullptr;
    unsigned* cq_head_ = nullptr;
    unsigned* cq_tail_ = nullptr;
    unsigned* cq_mask_ = nullptr;
    unsigned* cq_entries_ = nullptr;
    unsigned* cq_overflow_ = nullptr;
    io_uring_cqe* cqes_ = nullptr;
    unsigned queued_ = 0;
    unsigned queued_index_ = 0;
    bool no_drop_ = false;
};

} // namespace muxio::io::uring

#endif // defined(__linux__)
