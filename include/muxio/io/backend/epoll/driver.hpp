#pragma once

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

enum class IoEvent : std::uint32_t {
    readable = EPOLLIN,
    writable = EPOLLOUT,
};

struct IoRegistration {
    std::atomic<IoRegistration*> next_{nullptr};
    std::atomic<bool> command_done_{true};
    bool remove_command_ = false;
    IoEvent command_event_ = IoEvent::readable;
    int fd = -1;
    error_code submit_error{};
    Waker read_waker{};
    Waker write_waker{};
    bool read_armed = false;
    bool write_armed = false;
    bool registered = false;
};

/// Linux readiness driver. Registration nodes live in the coroutine frame;
/// waking a waiter is an intrusive scheduler push, with no I/O-path allocation.
class EpollDriver {
public:
    EpollDriver() noexcept = default;
    EpollDriver(const EpollDriver&) = delete;
    EpollDriver& operator=(const EpollDriver&) = delete;

    ~EpollDriver() {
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
    [[nodiscard]] bool has_waiters() const noexcept { return waiters_ != 0; }

    [[nodiscard]] auto submit(IoRegistration* r, pal::NativeSocket fd,
                              IoEvent event) noexcept -> status<error_code> {
        if (auto added = add(r, fd); !added) {
            return added;
        }
        if (auto armed = arm(r, event); !armed) {
            remove(r);
            return armed;
        }
        return {};
    }

    [[nodiscard]] auto add(IoRegistration* r, int fd) noexcept -> status<error_code> {
        if (auto r_open = open(); !r_open) {
            return r_open;
        }
        epoll_event ev{};
        ev.events = EPOLLET;
        ev.data.ptr = r;
        if (::epoll_ctl(fd_, EPOLL_CTL_ADD, fd, &ev) < 0) {
            return fail(pal::last_error());
        }
        r->fd = fd;
        r->registered = true;
        ++waiters_;
        return {};
    }

    [[nodiscard]] auto arm(IoRegistration* r, IoEvent event) noexcept -> status<error_code> {
        if (event == IoEvent::readable) {
            r->read_armed = true;
        } else {
            r->write_armed = true;
        }
        return update(r);
    }

    void remove(IoRegistration* r) noexcept {
        if (r == nullptr || !r->registered) {
            return;
        }
        // A closed descriptor is automatically removed by Linux. It is fine for
        // this cleanup call to fail; all registration state is cleared below.
        ::epoll_ctl(fd_, EPOLL_CTL_DEL, r->fd, nullptr);
        r->registered = false;
        r->read_armed = false;
        r->write_armed = false;
        r->read_waker = {};
        r->write_waker = {};
        r->fd = -1;
        --waiters_;
    }

    [[nodiscard]] auto wait(int timeout_ms) noexcept -> status<error_code> {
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
            if (!r->registered) {
                continue;
            }
            const std::uint32_t ready = events_[i].events;
            // EPOLLIN may be reported as zero while EPOLLOUT is pending. Only
            // readiness, error and hangup bits clear the matching registration.
            if ((ready & (EPOLLIN | EPOLLERR | EPOLLHUP | EPOLLRDHUP)) != 0) {
                r->read_armed = false;
            }
            if ((ready & (EPOLLOUT | EPOLLERR | EPOLLHUP)) != 0) {
                r->write_armed = false;
            }
            if (auto result = update(r); !result) {
                return result;
            }
            if ((ready & (EPOLLIN | EPOLLERR | EPOLLHUP | EPOLLRDHUP)) != 0) {
                auto waker = std::exchange(r->read_waker, Waker{});
                waker.wake();
            }
            if ((ready & (EPOLLOUT | EPOLLERR | EPOLLHUP)) != 0) {
                auto waker = std::exchange(r->write_waker, Waker{});
                waker.wake();
            }
        }
        return {};
    }

private:
    [[nodiscard]] auto update(IoRegistration* r) noexcept -> status<error_code> {
        if (!r->registered) {
            return {};
        }
        epoll_event ev{};
        ev.events = EPOLLET;
        if (r->read_armed) {
            ev.events |= EPOLLIN | EPOLLRDHUP;
        }
        if (r->write_armed) {
            ev.events |= EPOLLOUT;
        }
        ev.data.ptr = r;
        if (::epoll_ctl(fd_, EPOLL_CTL_MOD, r->fd, &ev) < 0) {
            return fail(pal::last_error());
        }
        return {};
    }

    static constexpr int max_events = 64;
    int fd_ = -1;
    int wake_fd_ = -1;
    std::size_t waiters_ = 0;
    epoll_event events_[max_events]{};
};

} // namespace muxio
