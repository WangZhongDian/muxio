#pragma once

// kqueue-only backend. Editors and indexers may parse this header with a
// Linux compile command; keep the body inert unless kqueue is the selected
// platform or an explicit libkqueue build asks for it.
#if defined(MUXIO_IO_BACKEND_KQUEUE) || defined(__APPLE__) || \
    defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__) || \
    defined(__DragonFly__)

#include <atomic>
#include <cerrno>
#include <cstdint>
#include <ctime>
#include <expected>
#include <mutex>
#include <system_error>
#include <utility>

#include <fcntl.h>
#include <sys/event.h>
#include <sys/types.h>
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

/// Persistent kqueue registration shared by both filters. Read and write
/// waiters are independent so one stream supports full-duplex operations.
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

    void clear_ready(bool read) noexcept {
        lock();
        (read ? read_ready : write_ready) = false;
        unlock();
    }

    void notify(bool readable, bool writable) noexcept {
        Waker read_wake{};
        Waker write_wake{};
        lock();
        if (borrowed) {
            const unsigned mask = (readable ? 1u : 0u) | (writable ? 2u : 0u);
            if ((combined_mask & mask) != 0) {
                combined_mask = 0;
                std::exchange(combined_waker, Waker{}).wake();
            }
            unlock();
            return;
        }
        if (readable) {
            if (read_armed) {
                read_wake = std::exchange(read_waker, Waker{});
                read_armed = false;
            } else {
                read_ready = true;
            }
        }
        if (writable) {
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

    void notify_error() noexcept { notify(true, true); }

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

/// BSD/macOS readiness driver. Registration is persistent for the descriptor
/// lifetime and both filters are added in one kevent batch.
class KqueueDriver {
public:
    KqueueDriver() noexcept = default;
    KqueueDriver(const KqueueDriver&) = delete;
    KqueueDriver& operator=(const KqueueDriver&) = delete;

    ~KqueueDriver() {
        detach_all();
        if (kq_ >= 0) {
            ::close(kq_);
        }
        if (wake_pipe_[0] >= 0) {
            ::close(wake_pipe_[0]);
        }
        if (wake_pipe_[1] >= 0) {
            ::close(wake_pipe_[1]);
        }
    }

    [[nodiscard]] auto open() noexcept -> status<error_code> {
        if (kq_ >= 0) {
            return {};
        }
        kq_ = ::kqueue();
        if (kq_ < 0) {
            return fail(pal::last_error());
        }
        if (::pipe(wake_pipe_) < 0) {
            const error_code error = pal::last_error();
            ::close(kq_);
            kq_ = -1;
            return fail(error);
        }
        const int read_flags = ::fcntl(wake_pipe_[0], F_GETFL, 0);
        const int write_flags = ::fcntl(wake_pipe_[1], F_GETFL, 0);
        (void)::fcntl(wake_pipe_[0], F_SETFL, read_flags | O_NONBLOCK);
        (void)::fcntl(wake_pipe_[1], F_SETFL, write_flags | O_NONBLOCK);
        (void)::fcntl(wake_pipe_[0], F_SETFD, FD_CLOEXEC);
        (void)::fcntl(wake_pipe_[1], F_SETFD, FD_CLOEXEC);
        struct kevent change{};
        EV_SET(&change, wake_pipe_[0], EVFILT_READ, EV_ADD | EV_CLEAR, 0, 0, nullptr);
        if (::kevent(kq_, &change, 1, nullptr, 0, nullptr) < 0) {
            const error_code error = pal::last_error();
            ::close(wake_pipe_[0]);
            ::close(wake_pipe_[1]);
            wake_pipe_[0] = wake_pipe_[1] = -1;
            ::close(kq_);
            kq_ = -1;
            return fail(error);
        }
        return {};
    }

    void notify() noexcept {
        if (wake_pipe_[1] < 0) {
            return;
        }
        const char byte = 1;
        const ssize_t ignored = ::write(wake_pipe_[1], &byte, 1);
        (void)ignored;
    }

    [[nodiscard]] bool valid() const noexcept { return kq_ >= 0; }
    [[nodiscard]] int native_handle() const noexcept { return kq_; }

    [[nodiscard]] auto add(IoRegistration* registration, int fd) noexcept
        -> status<error_code> {
        std::lock_guard lock{registry_mutex_};
        if (failed_) {
            return fail(failure_);
        }
        if (auto opened = open(); !opened) {
            return opened;
        }
        for (auto* existing = registrations_; existing != nullptr;
             existing = existing->registered_next_) {
            if (existing->fd == fd) return fail(std::errc::operation_in_progress);
        }
        // One filter per call keeps the registration portable across kqueue
        // implementations; it runs once per socket, never on the I/O path.
        struct kevent change{};
        EV_SET(&change, fd, EVFILT_READ, EV_ADD | EV_CLEAR, 0, 0, registration);
        if ((registration->allowed_mask & 1) != 0 &&
            ::kevent(kq_, &change, 1, nullptr, 0, nullptr) < 0) {
            return fail(pal::last_error());
        }
        EV_SET(&change, fd, EVFILT_WRITE, EV_ADD | EV_CLEAR, 0, 0, registration);
        if ((registration->allowed_mask & 2) != 0 &&
            ::kevent(kq_, &change, 1, nullptr, 0, nullptr) < 0) {
            const error_code error = pal::last_error();
            if ((registration->allowed_mask & 1) != 0) {
                EV_SET(&change, fd, EVFILT_READ, EV_DELETE, 0, 0, nullptr);
                (void)::kevent(kq_, &change, 1, nullptr, 0, nullptr);
            }
            return fail(error);
        }
        registration->fd = fd;
        registration->registered.store(true, std::memory_order_release);
        registration->registered_next_ = registrations_;
        registrations_ = registration;
        return {};
    }

    void remove(IoRegistration* registration) noexcept {
        std::lock_guard lock{registry_mutex_};
        if (registration == nullptr ||
            !registration->registered.load(std::memory_order_acquire)) {
            return;
        }
        struct kevent change{};
        if ((registration->allowed_mask & 1) != 0) {
            EV_SET(&change, registration->fd, EVFILT_READ, EV_DELETE, 0, 0, nullptr);
            (void)::kevent(kq_, &change, 1, nullptr, 0, nullptr);
        }
        if ((registration->allowed_mask & 2) != 0) {
            EV_SET(&change, registration->fd, EVFILT_WRITE, EV_DELETE, 0, 0, nullptr);
            (void)::kevent(kq_, &change, 1, nullptr, 0, nullptr);
        }
        registration->registered.store(false, std::memory_order_release);
        registration->fd = -1;
        IoRegistration** link = &registrations_;
        while (*link != nullptr && *link != registration) {
            link = &(*link)->registered_next_;
        }
        if (*link == registration) {
            *link = registration->registered_next_;
        }
        registration->registered_next_ = nullptr;
    }

    /// Serialize with foreign add/remove calls so a woken worker cannot reclaim
    /// a registration until every failure notification has been published.
    void fail_all(error_code error) noexcept {
        std::lock_guard lock{registry_mutex_};
        if (failed_) {
            return;
        }
        failure_ = error;
        failed_ = true;
        for (IoRegistration* registration = registrations_; registration != nullptr;) {
            IoRegistration* next = registration->registered_next_;
            registration->set_error(failure_);
            registration->notify_error();
            registration = next;
        }
    }

    void detach_all() noexcept {
        std::lock_guard lock{registry_mutex_};
        for (IoRegistration* registration = registrations_; registration != nullptr;
             registration = registration->registered_next_) {
            registration->registered.store(false, std::memory_order_release);
            registration->command_done_.store(true, std::memory_order_release);
            registration->combined_mask = 0;
            registration->combined_waker = {};
            registration->read_armed = false;
            registration->write_armed = false;
            registration->read_waker = {};
            registration->write_waker = {};
            registration->fd = -1;
        }
        registrations_ = nullptr;
    }

    [[nodiscard]] auto wait(int timeout_ms) noexcept -> status<error_code> {
        {
            std::lock_guard lock{registry_mutex_};
            if (failed_) {
                return fail(failure_);
            }
        }
        if (kq_ < 0) {
            if (timeout_ms > 0) {
                timespec req{timeout_ms / 1000, (timeout_ms % 1000) * 1'000'000L};
                while (::nanosleep(&req, &req) < 0 && errno == EINTR) {
                }
            }
            return {};
        }
        timespec timeout{};
        timespec* timeout_ptr = nullptr;
        if (timeout_ms >= 0) {
            timeout.tv_sec = timeout_ms / 1000;
            timeout.tv_nsec = (timeout_ms % 1000) * 1'000'000L;
            timeout_ptr = &timeout;
        }
        int count;
        do {
            count = ::kevent(kq_, nullptr, 0, events_, max_events, timeout_ptr);
        } while (count < 0 && errno == EINTR);
        if (count < 0) {
            return fail(pal::last_error());
        }
        for (int i = 0; i < count; ++i) {
            const struct kevent& event = events_[i];
            if (event.udata == nullptr && event.ident == static_cast<std::uintptr_t>(wake_pipe_[0])) {
                char bytes[64];
                while (::read(wake_pipe_[0], bytes, sizeof(bytes)) > 0) {
                }
                continue;
            }
            auto* registration = static_cast<IoRegistration*>(event.udata);
            if (registration == nullptr ||
                !registration->registered.load(std::memory_order_acquire)) {
                continue;
            }
            if ((event.flags & EV_ERROR) != 0) {
                registration->set_error(error_code{static_cast<int>(event.data),
                                                   std::generic_category()});
                registration->notify_error();
                continue;
            }
            bool readable = event.filter == EVFILT_READ;
            bool writable = event.filter == EVFILT_WRITE;
            if ((event.flags & EV_EOF) != 0) {
                readable = true;
                writable = true;
            }
            registration->notify(readable, writable);
        }
        return {};
    }

private:
    static constexpr int max_events = 256;
    int kq_ = -1;
    int wake_pipe_[2] = {-1, -1};
    IoRegistration* registrations_ = nullptr;
    std::mutex registry_mutex_{};
    error_code failure_{};
    bool failed_ = false;
    struct kevent events_[max_events]{};
};

using backend_driver = KqueueDriver;

} // namespace muxio

// Serialize descriptor registration retirement with event-batch dispatch. A
// foreign close must not release udata storage while kevent's batch holds it.
#define MUXIO_IO_COMMANDS 1

#endif // kqueue platform
