#pragma once

#include <concepts>
#include <cstddef>
#include <coroutine>
#include <expected>
#include <utility>

#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/io/backend/posix_socket.hpp>
#include <muxio/io/net/socket.hpp>
#include <muxio/runtime/context.hpp>

namespace muxio::io::detail {

enum class SocketOperation {
    read,
    write,
    accept,
    connect,
};

template <typename P>
concept SocketPromise = PromiseWithWaker<P> && PromiseWithCancellation<P>;

template <typename Attempt>
concept SocketAttempt = requires(Attempt& attempt, pal::NativeSocket fd) {
    { attempt(fd) } -> std::same_as<expected<std::size_t, error_code>>;
};

/// Completion-oriented operation boundary shared by network API types. Linux
/// retries a nonblocking syscall on readiness; a completion backend (IOCP or
/// io_uring) replaces this awaiter without changing TcpStream/TcpListener.
template <SocketAttempt Attempt>
class SocketAwaitable {
public:
    using Driver = EpollDriver;
    using Registration = IoRegistration;

    SocketAwaitable(pal::NativeSocket fd, SocketOperation operation,
                    Attempt attempt) noexcept
        : fd_(fd), operation_(operation), attempt_(std::move(attempt)) {
        cancellation_.ctx = this;
        cancellation_.fn = [](muxio::detail::CancellationNode* node) noexcept {
            auto* self = static_cast<SocketAwaitable*>(node->ctx);
            const Waker wake = self->waker_;
            self->cancelled_ = true;
            self->retire();
            wake.wake();
        };
    }

    SocketAwaitable(const SocketAwaitable&) = delete;
    SocketAwaitable& operator=(const SocketAwaitable&) = delete;

    // Every operation must observe its promise before any syscall, including
    // ready reads/writes. A successful irreversible syscall may still win a
    // request racing the syscall itself.
    [[nodiscard]] bool await_ready() const noexcept { return false; }

    template <SocketPromise Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        runtime_ = h.promise().runtime();
        control_ = &h.promise().control();
        waker_ = h.promise().waker();
        if (control_->cancellation_pending()) {
            cancelled_ = true;
            return false;
        }
        if (operation_ != SocketOperation::connect) {
            result_ = attempt_(fd_);
            if (!would_block()) {
                return false;
            }
        }
        if (!h.promise().cancellation_root().arm(cancellation_)) {
            cancelled_ = true;
            return false;
        }
        const IoEvent event = operation_ == SocketOperation::write ||
                                      operation_ == SocketOperation::connect
                                  ? IoEvent::writable
                                  : IoEvent::readable;
        Waker& waker = event == IoEvent::readable ? registration_.read_waker
                                                  : registration_.write_waker;
        waker = waker_;
        submitted_ = true;
        if (auto submitted = runtime_->events().submit_io(&registration_, fd_, event);
            !submitted) {
            result_ = fail(submitted.error());
            return false;
        }
        return true;
    }

    [[nodiscard]] auto await_resume() noexcept -> expected<std::size_t, error_code> {
        (void)cancellation_.disarm();
        retire();
        if (result_) {
            return std::move(result_);
        }
        // A cancelled operation must never consume bytes/accept/connect by
        // retrying its syscall, even when readiness and cancellation coalesced.
        if (cancelled_ || control_->cancellation_pending()) {
            return fail(std::errc::operation_canceled);
        }
        if (registration_.submit_error) {
            return fail(registration_.submit_error);
        }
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
        (void)cancellation_.disarm();
        retire();
    }

private:
    void retire() noexcept {
        if (submitted_) {
            runtime_->events().remove_io(&registration_);
            submitted_ = false;
        }
    }

    [[nodiscard]] bool would_block() const noexcept {
        return !result_ && (result_.error() == std::errc::operation_would_block ||
                            result_.error() == std::errc::resource_unavailable_try_again);
    }

    pal::NativeSocket fd_;
    SocketOperation operation_;
    Attempt attempt_;
    expected<std::size_t, error_code> result_ = fail(std::errc::operation_in_progress);
    RuntimeContext* runtime_ = nullptr;
    muxio::detail::TaskControl* control_ = nullptr;
    Waker waker_{};
    Registration registration_{};
    muxio::detail::CancellationNode cancellation_{};
    bool submitted_ = false;
    bool cancelled_ = false;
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
                           [](pal::NativeSocket fd) noexcept -> expected<std::size_t, error_code> {
                               auto client = accept_socket(fd);
                               if (!client) {
                                   return fail(client.error());
                               }
                               return static_cast<std::size_t>(*client);
                           }};
}

[[nodiscard]] inline auto submit_connect(const net::Socket& socket) noexcept {
    return SocketAwaitable{socket.native_handle(), SocketOperation::connect,
                           [](pal::NativeSocket) noexcept -> expected<std::size_t, error_code> {
                               return std::size_t{0};
                           }};
}

} // namespace muxio::io::detail
