#pragma once

// Linux-only readiness driver. Keep the body inert when an editor parses this
// header on another platform.
#if defined(__linux__)

#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <system_error>
#include <utility>

#include <ctime>
#include <sys/eventfd.h>
#include <sys/epoll.h>
#include <unistd.h>

#include <muxio/core/error.hpp>
#include <muxio/core/waker.hpp>
#include <muxio/pal/socket.hpp>

namespace muxio {

enum class IoArm : std::uint8_t {
    suspended,
    retry,
    busy,
    closed,
};

/// Persistent readiness registration. One node belongs to one socket for the
/// whole descriptor lifetime; read and write waiters are independent slots so a
/// single stream supports concurrent full-duplex operations. The node lives in
/// the socket's shared state, never in a per-operation coroutine frame.
struct IoRegistration {
    std::atomic<IoRegistration*> next_{nullptr};
    std::atomic<bool> command_done_{true};
    bool remove_command_ = false;
    int fd = -1;
    error_code submit_error{};
    // Borrowed watches use exactly one route for a combined interest mask.
    // The wake is published under lock: disarm also fences copied task wakers.
    Waker combined_waker{};
    unsigned combined_mask = 0;
    unsigned allowed_mask = 3;
    bool borrowed = false;
    Waker read_waker{};
    Waker write_waker{};
    bool read_armed = false;
    bool write_armed = false;
    bool read_ready = false;
    bool write_ready = false;
    std::atomic<bool> registered{false};
    std::atomic<bool> closed{false};
    IoRegistration* registered_next_ = nullptr;

    IoRegistration() noexcept = default;
    IoRegistration(const IoRegistration&) = delete;
    IoRegistration& operator=(const IoRegistration&) = delete;

    void lock() noexcept {
        while (lock_.test_and_set(std::memory_order_acquire)) {
        }
    }
    void unlock() noexcept { lock_.clear(std::memory_order_release); }

    void set_error(error_code error) noexcept {
        lock();
        submit_error = std::move(error);
        unlock();
    }

    [[nodiscard]] error_code error() noexcept {
        lock();
        error_code result = submit_error;
        unlock();
        return result;
    }

    /// Arm one direction. `retry` means readiness was already latched and the
    /// caller must retry its syscall instead of suspending. `busy` rejects a
    /// second concurrent operation in the same direction.
    [[nodiscard]] IoArm arm(bool read, Waker waker) noexcept {
        lock();
        if (closed.load(std::memory_order_acquire) || submit_error) {
            unlock();
            return IoArm::closed;
        }
        bool& ready = read ? read_ready : write_ready;
        bool& armed = read ? read_armed : write_armed;
        if (ready) {
            ready = false;
            unlock();
            return IoArm::retry;
        }
        if (armed) {
            unlock();
            return IoArm::busy;
        }
        Waker& slot = read ? read_waker : write_waker;
        slot = waker;
        armed = true;
        unlock();
        return IoArm::suspended;
    }

    void disarm(bool read) noexcept {
        lock();
        (read ? read_waker : write_waker) = {};
        (read ? read_armed : write_armed) = false;
        unlock();
    }

    /// Consume a latched edge after a syscall already made progress. Without
    /// this, a readiness bit left from a previous operation would make the next
    /// wait retry the syscall and report a spurious EAGAIN.
    void clear_ready(bool read) noexcept {
        lock();
        (read ? read_ready : write_ready) = false;
        unlock();
    }

    /// Called by the reactor. Readiness with no waiter is latched so a later
    /// await observes it even though edge-triggered epoll reports the edge once.
    void notify(std::uint32_t events) noexcept {
        Waker read_wake{};
        Waker write_wake{};
        lock();
        if (borrowed) {
            const unsigned mask = ((events & (EPOLLIN | EPOLLERR | EPOLLHUP | EPOLLRDHUP)) ? 1u : 0u) |
                                  ((events & (EPOLLOUT | EPOLLERR | EPOLLHUP)) ? 2u : 0u);
            if ((combined_mask & mask) != 0) {
                combined_mask = 0;
                std::exchange(combined_waker, Waker{}).wake();
            }
            unlock();
            return;
        }
        if ((events & (EPOLLIN | EPOLLERR | EPOLLHUP | EPOLLRDHUP)) != 0) {
            if (read_armed) {
                read_wake = std::exchange(read_waker, Waker{});
                read_armed = false;
            } else {
                read_ready = true;
            }
        }
        if ((events & (EPOLLOUT | EPOLLERR | EPOLLHUP)) != 0) {
            if (write_armed) {
                write_wake = std::exchange(write_waker, Waker{});
                write_armed = false;
            } else {
                write_ready = true;
            }
        }
        unlock();
        read_wake.wake();
        write_wake.wake();
    }

    /// Wake both directions with a latched submit failure. The awaiting
    /// syscall retries and observes the recorded error.
    void notify_error() noexcept { notify(EPOLLIN | EPOLLOUT); }

    /// Detach every waiter on close without touching the reactor.
    void notify_closed() noexcept {
        Waker read_wake{};
        Waker write_wake{};
        lock();
        read_wake = std::exchange(read_waker, Waker{});
        write_wake = std::exchange(write_waker, Waker{});
        read_armed = false;
        write_armed = false;
        read_ready = false;
        write_ready = false;
        closed.store(true, std::memory_order_release);
        combined_mask = 0;
        std::exchange(combined_waker, Waker{}).wake();
        unlock();
        read_wake.wake();
        write_wake.wake();
    }

private:
    std::atomic_flag lock_ = ATOMIC_FLAG_INIT;
};

/// Linux readiness driver. Registration is persistent: adding a descriptor
/// arms both directions once, and steady-state reads/writes issue no epoll_ctl.
class EpollDriver {
public:
    EpollDriver() noexcept = default;
    EpollDriver(const EpollDriver&) = delete;
    EpollDriver& operator=(const EpollDriver&) = delete;

    ~EpollDriver() {
        detach_all();
        if (wake_fd_ >= 0) {
            ::close(wake_fd_);
        }
        if (fd_ >= 0) {
            ::close(fd_);
        }
    }

    [[nodiscard]] auto open() noexcept -> status<error_code> {
        if (fd_ >= 0) {
            return {};
        }
        wake_fd_ = ::eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
        if (wake_fd_ < 0) {
            return fail(pal::last_error());
        }
        fd_ = ::epoll_create1(EPOLL_CLOEXEC);
        if (fd_ < 0) {
            const error_code error = pal::last_error();
            ::close(wake_fd_);
            wake_fd_ = -1;
            return fail(error);
        }
        epoll_event event{};
        event.events = EPOLLIN;
        event.data.ptr = nullptr;
        if (::epoll_ctl(fd_, EPOLL_CTL_ADD, wake_fd_, &event) < 0) {
            const error_code error = pal::last_error();
            ::close(fd_);
            ::close(wake_fd_);
            fd_ = wake_fd_ = -1;
            return fail(error);
        }
        return {};
    }

    void notify() noexcept {
        if (wake_fd_ >= 0) {
            const std::uint64_t value = 1;
            const ssize_t ignored = ::write(wake_fd_, &value, sizeof(value));
            (void)ignored;
        }
    }

    [[nodiscard]] bool valid() const noexcept { return fd_ >= 0; }

    /// Register one descriptor for the whole socket lifetime.
    [[nodiscard]] auto add(IoRegistration* r, int fd) noexcept -> status<error_code> {
        if (failed_) {
            return fail(failure_);
        }
        if (auto r_open = open(); !r_open) {
            return r_open;
        }
        epoll_event ev{};
        ev.events = EPOLLET;
        if ((r->allowed_mask & 1) != 0) ev.events |= EPOLLIN | EPOLLRDHUP;
        if ((r->allowed_mask & 2) != 0) ev.events |= EPOLLOUT;
        ev.data.ptr = r;
        if (::epoll_ctl(fd_, EPOLL_CTL_ADD, fd, &ev) < 0) {
            if (errno == EEXIST) return fail(std::errc::operation_in_progress);
            return fail(pal::last_error());
        }
        r->fd = fd;
        r->registered.store(true, std::memory_order_release);
        r->registered_next_ = registrations_;
        registrations_ = r;
        return {};
    }

    void remove(IoRegistration* r) noexcept {
        if (r == nullptr || !r->registered.load(std::memory_order_acquire)) {
            return;
        }
        // A closed descriptor is automatically removed by Linux. It is fine for
        // this cleanup call to fail; all registration state is cleared below.
        ::epoll_ctl(fd_, EPOLL_CTL_DEL, r->fd, nullptr);
        r->registered.store(false, std::memory_order_release);
        r->fd = -1;
        IoRegistration** link = &registrations_;
        while (*link != nullptr && *link != r) {
            link = &(*link)->registered_next_;
        }
        if (*link == r) {
            *link = r->registered_next_;
        }
        r->registered_next_ = nullptr;
    }

    /// Reactor fault: preserve the first error and wake every registered
    /// direction. Removal is reactor-exclusive, so queued worker removals cannot
    /// reclaim a node until this traversal has retired it.
    void fail_all(error_code error) noexcept {
        if (failed_) {
            return;
        }
        failure_ = error;
        failed_ = true;
        for (IoRegistration* r = registrations_; r != nullptr;) {
            IoRegistration* next = r->registered_next_;
            r->set_error(failure_);
            r->notify_error();
            r = next;
        }
    }

    /// Event-loop teardown: registered socket states remain valid objects, but
    /// they must not touch the destroyed driver when their descriptor closes.
    void detach_all() noexcept {
        for (IoRegistration* r = registrations_; r != nullptr; r = r->registered_next_) {
            r->registered.store(false, std::memory_order_release);
            r->command_done_.store(true, std::memory_order_release);
            r->combined_mask = 0;
            r->combined_waker = {};
            r->read_armed = false;
            r->write_armed = false;
            r->read_waker = {};
            r->write_waker = {};
            r->fd = -1;
        }
        registrations_ = nullptr;
    }

    [[nodiscard]] auto wait(int timeout_ms) noexcept -> status<error_code> {
        if (failed_) {
            return fail(failure_);
        }
        if (fd_ < 0) {
            if (timeout_ms > 0) {
                timespec req{timeout_ms / 1000, (timeout_ms % 1000) * 1'000'000L};
                while (::nanosleep(&req, &req) < 0 && errno == EINTR) {
                }
            }
            return {};
        }
        int n;
        do {
            n = ::epoll_wait(fd_, events_, max_events, timeout_ms);
        } while (n < 0 && errno == EINTR);
        if (n < 0) {
            return fail(pal::last_error());
        }
        for (int i = 0; i < n; ++i) {
            auto* r = static_cast<IoRegistration*>(events_[i].data.ptr);
            if (r == nullptr) {
                std::uint64_t value = 0;
                while (::read(wake_fd_, &value, sizeof(value)) > 0) {
                }
                continue;
            }
            if (!r->registered.load(std::memory_order_acquire)) {
                continue;
            }
            r->notify(events_[i].events);
        }
        return {};
    }

private:
    static constexpr int max_events = 256;
    int fd_ = -1;
    int wake_fd_ = -1;
    IoRegistration* registrations_ = nullptr;
    error_code failure_{};
    bool failed_ = false;
    epoll_event events_[max_events]{};
};

using backend_driver = EpollDriver;

#define MUXIO_IO_COMMANDS 1

} // namespace muxio

#endif // defined(__linux__)
