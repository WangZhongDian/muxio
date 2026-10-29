#pragma once

#include <concepts>
#include <cstddef>
#include <coroutine>
#include <expected>
#include <utility>

#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>
#include <muxio/io/backend/posix_socket.hpp>
#include <muxio/io/net/socket.hpp>
#include <muxio/sched/executor.hpp>

namespace muxio::io::detail {

enum class SocketOperation {
    read,
    write,
    accept,
    connect,
};

template <typename P>
concept SocketPromise = PromiseWithWaker<P> && PromiseWithExecutor<P>;

template <typename Attempt>
concept SocketAttempt = requires(Attempt& attempt, pal::NativeSocket fd) {
    { attempt(fd) } -> std::same_as<expected<std::size_t>>;
};

/// Completion-oriented operation boundary shared by network API types. Linux
/// retries a nonblocking syscall on readiness; a completion backend (IOCP or
/// io_uring) replaces this awaiter without changing TcpStream/TcpListener.
template <SocketAttempt Attempt>
class SocketAwaitable {
public:
    using Driver = IoDriver;
    using Registration = IoRegistration;

    SocketAwaitable(pal::NativeSocket fd, SocketOperation operation,
                    Attempt attempt) noexcept
        : fd_(fd), operation_(operation), attempt_(std::move(attempt)) {}

    SocketAwaitable(const SocketAwaitable&) = delete;
    SocketAwaitable& operator=(const SocketAwaitable&) = delete;

    [[nodiscard]] bool await_ready() {
        if (operation_ == SocketOperation::connect) {
            return false;
        }
        result_ = attempt_(fd_);
        return !would_block();
    }

    template <SocketPromise Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        if (operation_ != SocketOperation::connect) {
            result_ = attempt_(fd_);
            if (!would_block()) {
                return false;
            }
        }
        auto driver = h.promise().executor()->io();
        if (!driver) {
            result_ = fail(driver.error());
            return false;
        }
        driver_ = *driver;
        const IoEvent event = operation_ == SocketOperation::write ||
                                      operation_ == SocketOperation::connect
                                  ? IoEvent::writable
                                  : IoEvent::readable;
        Waker& waker = event == IoEvent::readable ? registration_.read_waker
                                                  : registration_.write_waker;
        waker = h.promise().waker();
        if (auto submitted = driver_->submit(&registration_, fd_, event); !submitted) {
            result_ = fail(submitted.error());
            return false;
        }
        return true;
    }

    [[nodiscard]] auto await_resume() noexcept -> expected<std::size_t> {
        if (operation_ == SocketOperation::connect) {
            if (auto connected = pal::finish_connect(fd_); !connected) {
                result_ = fail(connected.error());
            } else {
                result_ = std::size_t{0};
            }
        } else if (would_block()) {
            result_ = attempt_(fd_);
        }
        return std::move(result_);
    }

    ~SocketAwaitable() {
        if (driver_ != nullptr) {
            driver_->remove(&registration_);
        }
    }

private:
    [[nodiscard]] bool would_block() const noexcept {
        return !result_ && (result_.error() == std::errc::operation_would_block ||
                            result_.error() == std::errc::resource_unavailable_try_again);
    }

    pal::NativeSocket fd_;
    SocketOperation operation_;
    Attempt attempt_;
    expected<std::size_t> result_ = fail(std::errc::operation_in_progress);
    Driver* driver_ = nullptr;
    Registration registration_{};
};

[[nodiscard]] inline auto submit_read(const net::Socket& socket, void* buffer,
                                      std::size_t size) noexcept {
    return SocketAwaitable{socket.native_handle(), SocketOperation::read,
                           [buffer, size](pal::NativeSocket fd) noexcept {
                               return read_socket(fd, buffer, size);
                           }};
}

[[nodiscard]] inline auto submit_write(const net::Socket& socket, const void* buffer,
                                       std::size_t size) noexcept {
    return SocketAwaitable{socket.native_handle(), SocketOperation::write,
                           [buffer, size](pal::NativeSocket fd) noexcept {
                               return write_socket(fd, buffer, size);
                           }};
}

[[nodiscard]] inline auto submit_accept(const net::Socket& socket) noexcept {
    return SocketAwaitable{socket.native_handle(), SocketOperation::accept,
                           [](pal::NativeSocket fd) noexcept -> expected<std::size_t> {
                               auto client = accept_socket(fd);
                               if (!client) {
                                   return fail(client.error());
                               }
                               return static_cast<std::size_t>(*client);
                           }};
}

[[nodiscard]] inline auto submit_connect(const net::Socket& socket) noexcept {
    return SocketAwaitable{socket.native_handle(), SocketOperation::connect,
                           [](pal::NativeSocket) noexcept -> expected<std::size_t> {
                               return std::size_t{0};
                           }};
}

} // namespace muxio::io::detail
