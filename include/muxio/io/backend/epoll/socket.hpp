#pragma once

// Linux readiness backend. Editors and indexers may parse this header with a
// completion-backend compile command; keep the body inert unless epoll is the
// selected backend.
#if defined(__linux__) && !defined(MUXIO_IO_BACKEND_URING) && \
    !defined(MUXIO_IO_BACKEND_KQUEUE) && !defined(MUXIO_IO_URING)

#include <concepts>
#include <cstddef>
#include <coroutine>
#include <expected>
#include <memory>
#include <mutex>
#include <utility>

#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/io/backend/epoll/driver.hpp>
#include <muxio/io/backend/posix_socket.hpp>
#include <muxio/io/net/iovec.hpp>
#include <muxio/io/net/socket.hpp>
#include <muxio/runtime/context.hpp>

namespace muxio::io::detail {

/// Linux socket state: the descriptor and its single persistent registration.
/// Read and write waiters are independent, enabling concurrent full-duplex
/// operations on one stream. The state is shared by split halves.
class SocketState final : public SocketStateBase {
public:
    explicit SocketState(pal::NativeSocket native) noexcept : SocketStateBase(native) {}

    ~SocketState() override { close(); }

    [[nodiscard]] status<error_code> ensure_registered(EventLoop& loop) noexcept {
        if (auto error = loop.io_error(); error) return fail(error);
        if (auto error = registration.error(); error) return fail(error);
        if (registration.registered.load(std::memory_order_acquire)) {
            return {};
        }
        std::lock_guard lock{setup_mutex_};
        const pal::NativeSocket native = fd.load(std::memory_order_acquire);
        if (native == pal::invalid_socket ||
            registration.closed.load(std::memory_order_acquire)) {
            return fail(std::errc::bad_file_descriptor);
        }
        if (events_ == nullptr) {
            events_ = &loop;
        } else if (events_ != &loop) {
            return fail(std::errc::operation_not_permitted);
        }
        if (registration.registered.load(std::memory_order_acquire) ||
            !registration.command_done_.load(std::memory_order_acquire)) {
            return {};
        }
        auto added = loop.register_io(&registration, native);
        if (!added) {
            return added;
        }
        return {};
    }

    void close() noexcept override {
        std::lock_guard lock{setup_mutex_};
        const pal::NativeSocket native = fd.load(std::memory_order_acquire);
        if (native == pal::invalid_socket) {
            return;
        }
        registration.notify_closed();
        if (events_ != nullptr &&
            (registration.registered.load(std::memory_order_acquire) ||
             !registration.command_done_.load(std::memory_order_acquire))) {
            // Also retires a still-pending add command: the registration node
            // lives inside this state and must not be freed while queued. A
            // detached loop (Runtime destroyed first) leaves both flags clear.
            events_->remove_io(&registration);
        }
        fd.store(pal::invalid_socket, std::memory_order_release);
        pal::close_socket(native);
    }

    IoRegistration registration{};

private:
    std::mutex setup_mutex_{};
    EventLoop* events_ = nullptr;
};

} // namespace muxio::io::detail

namespace muxio::io::net {

inline Socket::Socket(pal::NativeSocket native) noexcept {
    if (native != pal::invalid_socket) {
        state_ = std::make_shared<muxio::io::detail::SocketState>(native);
    }
}

} // namespace muxio::io::net

namespace muxio::io::detail {

enum class SocketOperation {
    read,
    write,
    accept,
    connect,
    readiness,
};

template <typename P>
concept SocketPromise = PromiseWithWaker<P> && PromiseWithCancellation<P>;

template <typename Attempt>
concept SocketAttempt = requires(Attempt& attempt, pal::NativeSocket fd) {
    { attempt(fd) } -> std::same_as<expected<std::size_t, error_code>>;
};

/// Completion-oriented operation boundary shared by network API types. A
/// readiness backend retries the nonblocking syscall after the persistent
/// registration wakes it; a completion backend can replace this awaiter without
/// changing TcpStream/TcpListener.
template <SocketAttempt Attempt>
class SocketAwaitable {
public:
    SocketAwaitable(std::shared_ptr<SocketStateBase> state, SocketOperation operation,
                    Attempt attempt) noexcept
        : state_(std::move(state)), operation_(operation), attempt_(std::move(attempt)) {
        cancellation_.ctx = this;
        cancellation_.fn = [](muxio::detail::CancellationNode* node) noexcept {
            auto* self = static_cast<SocketAwaitable*>(node->ctx);
            const Waker wake = self->waker_;
            self->cancelled_ = true;
            if (auto* state = self->socket_state(); state != nullptr) {
                state->registration.disarm(self->read_direction());
            }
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
        auto* state = socket_state();
        if (state == nullptr) {
            result_ = fail(std::errc::bad_file_descriptor);
            return false;
        }
        runtime_ = h.promise().runtime();
        control_ = &h.promise().control();
        waker_ = h.promise().waker();
        if (control_->cancellation_pending()) {
            cancelled_ = true;
            return false;
        }
        if (auto registered = state->ensure_registered(runtime_->events()); !registered) {
            result_ = fail(registered.error());
            completed_ = true;
            return false;
        }
        const pal::NativeSocket native = state->fd.load(std::memory_order_acquire);
        if (native == pal::invalid_socket ||
            state->registration.closed.load(std::memory_order_acquire)) {
            result_ = fail(std::errc::bad_file_descriptor);
            return false;
        }
        if (!h.promise().cancellation_root().arm(cancellation_)) {
            cancelled_ = true;
            return false;
        }
        if (operation_ == SocketOperation::readiness) {
            const IoArm armed = state->registration.arm(true, waker_);
            if (armed == IoArm::suspended) {
                submitted_ = true;
                return true;
            }
            if (armed == IoArm::retry) {
                // A readiness edge is already latched; the caller's next
                // operation will consume it. This path is always ready, so it
                // must still respect the cooperative budget.
                completed_ = true;
                result_ = std::size_t{0};
                if (!muxio::detail::poll_budget_consume()) {
                    h.promise().waker().wake();
                    return true;
                }
                return false;
            }
            if (armed == IoArm::busy) {
                result_ = fail(std::errc::operation_in_progress);
                return false;
            }
            result_ = fail(std::errc::bad_file_descriptor);
            return false;
        }
        if (operation_ == SocketOperation::connect) {
            const IoArm armed = state->registration.arm(false, waker_);
            if (armed == IoArm::suspended) {
                submitted_ = true;
                return true;
            }
            if (armed == IoArm::busy) {
                result_ = fail(std::errc::operation_in_progress);
                return false;
            }
            if (armed == IoArm::closed) {
                result_ = fail(std::errc::bad_file_descriptor);
                return false;
            }
            retry_ = true;
            // Readiness is already latched, so this connect can finish
            // inline. Still charge the cooperative budget before the retry.
            if (!muxio::detail::poll_budget_consume()) {
                h.promise().waker().wake();
                return true;
            }
            return false;
        }
        // Probe the syscall before suspending. A latched readiness bit is
        // consumed after a syscall makes progress; otherwise it would be
        // mistaken for data and produce a spurious EAGAIN on the next wait.
        for (int probe = 0; probe < 4; ++probe) {
            result_ = attempt_(native);
            if (!would_block()) {
                state->registration.clear_ready(read_direction());
                return immediate_success(h);
            }
            const IoArm armed = state->registration.arm(read_direction(), waker_);
            if (armed == IoArm::suspended) {
                submitted_ = true;
                return true;
            }
            if (armed == IoArm::busy) {
                result_ = fail(std::errc::operation_in_progress);
                return false;
            }
            if (armed == IoArm::closed) {
                result_ = fail(std::errc::bad_file_descriptor);
                return false;
            }
            // `retry`: readiness was latched before the probe; loop and read it.
        }
        result_ = fail(std::errc::operation_would_block);
        return false;
    }

    [[nodiscard]] auto await_resume() noexcept -> expected<std::size_t, error_code> {
        (void)cancellation_.disarm();
        submitted_ = false;
        if (completed_) {
            // A syscall that already succeeded survives a cancellation request
            // racing it: the bytes are in the caller's buffer (or an accepted
            // descriptor is owned) and reporting cancellation would lose them.
            return std::move(result_);
        }
        if (cancelled_ || (control_ != nullptr && control_->cancellation_pending())) {
            return fail(std::errc::operation_canceled);
        }
        auto* state = socket_state();
        const pal::NativeSocket native =
            state != nullptr ? state->fd.load(std::memory_order_acquire) : pal::invalid_socket;
        if (state == nullptr || native == pal::invalid_socket ||
            state->registration.closed.load(std::memory_order_acquire)) {
            return fail(std::errc::bad_file_descriptor);
        }
        if (const error_code submit_error = state->registration.error(); submit_error) {
            return fail(submit_error);
        }
        if (operation_ == SocketOperation::readiness) {
            result_ = std::size_t{0};
            return std::move(result_);
        }
        if (operation_ == SocketOperation::connect) {
            if (auto connected = pal::finish_connect(native); !connected) {
                result_ = fail(connected.error());
            } else {
                result_ = std::size_t{0};
            }
            state->registration.clear_ready(false);
            return std::move(result_);
        }
        if (!result_ || would_block() || retry_) {
            result_ = attempt_(native);
            if (!would_block()) {
                state->registration.clear_ready(read_direction());
            }
        }
        return std::move(result_);
    }

    ~SocketAwaitable() {
        (void)cancellation_.disarm();
        if (submitted_) {
            if (auto* state = socket_state(); state != nullptr) {
                state->registration.disarm(read_direction());
            }
        }
    }

private:
    template <SocketPromise Promise>
    bool immediate_success(std::coroutine_handle<Promise> h) noexcept {
        // The syscall already produced its outcome. Keep it, but do not let a
        // stream of immediately-ready operations bypass the poll budget.
        completed_ = true;
        if (!muxio::detail::poll_budget_consume()) {
            h.promise().waker().wake();
            return true;
        }
        return false;
    }

    [[nodiscard]] SocketState* socket_state() const noexcept {
        return static_cast<SocketState*>(state_.get());
    }

    [[nodiscard]] bool read_direction() const noexcept {
        return operation_ == SocketOperation::read ||
               operation_ == SocketOperation::accept ||
               operation_ == SocketOperation::readiness;
    }

    [[nodiscard]] bool would_block() const noexcept {
        return !result_ && (result_.error() == std::errc::operation_would_block ||
                            result_.error() == std::errc::resource_unavailable_try_again);
    }

    std::shared_ptr<SocketStateBase> state_;
    SocketOperation operation_;
    Attempt attempt_;
    expected<std::size_t, error_code> result_ = fail(std::errc::operation_in_progress);
    RuntimeContext* runtime_ = nullptr;
    muxio::detail::TaskControl* control_ = nullptr;
    Waker waker_{};
    muxio::detail::CancellationNode cancellation_{};
    bool submitted_ = false;
    bool cancelled_ = false;
    bool completed_ = false;
    bool retry_ = false;
};

[[nodiscard]] inline auto submit_read(const net::Socket& socket, void* buffer,
                                      std::size_t size) noexcept {
    return SocketAwaitable{socket.state(), SocketOperation::read,
                           [buffer, size](pal::NativeSocket fd) noexcept {
                               return read_socket(fd, buffer, size);
                           }};
}

[[nodiscard]] inline auto submit_read(const std::shared_ptr<SocketStateBase>& state,
                                      void* buffer, std::size_t size) noexcept {
    return SocketAwaitable{state, SocketOperation::read,
                           [buffer, size](pal::NativeSocket fd) noexcept {
                               return read_socket(fd, buffer, size);
                           }};
}

[[nodiscard]] inline auto submit_readable(const net::Socket& socket) noexcept {
    return SocketAwaitable{socket.state(), SocketOperation::readiness,
                           [](pal::NativeSocket) noexcept
                               -> expected<std::size_t, error_code> {
                               return std::size_t{0};
                           }};
}

[[nodiscard]] inline auto submit_readable(
    const std::shared_ptr<SocketStateBase>& state) noexcept {
    return SocketAwaitable{state, SocketOperation::readiness,
                           [](pal::NativeSocket) noexcept
                               -> expected<std::size_t, error_code> {
                               return std::size_t{0};
                           }};
}

[[nodiscard]] inline auto submit_write(const net::Socket& socket, const void* buffer,
                                       std::size_t size) noexcept {
    return SocketAwaitable{socket.state(), SocketOperation::write,
                           [buffer, size](pal::NativeSocket fd) noexcept {
                               return write_socket(fd, buffer, size);
                           }};
}

[[nodiscard]] inline auto submit_write(const std::shared_ptr<SocketStateBase>& state,
                                       const void* buffer, std::size_t size) noexcept {
    return SocketAwaitable{state, SocketOperation::write,
                           [buffer, size](pal::NativeSocket fd) noexcept {
                               return write_socket(fd, buffer, size);
                           }};
}

[[nodiscard]] inline auto submit_accept(const net::Socket& socket) noexcept {
    return SocketAwaitable{socket.state(), SocketOperation::accept,
                           [](pal::NativeSocket fd) noexcept -> expected<std::size_t, error_code> {
                               auto client = accept_socket(fd);
                               if (!client) {
                                   return fail(client.error());
                               }
                               return static_cast<std::size_t>(*client);
                           }};
}

[[nodiscard]] inline auto submit_recv_from(const net::Socket& socket, void* buffer,
                                           std::size_t size,
                                           net::Endpoint* peer) noexcept {
    return SocketAwaitable{socket.state(), SocketOperation::read,
                           [buffer, size, peer](pal::NativeSocket fd) noexcept
                               -> expected<std::size_t, error_code> {
                               pal::SocketAddress address{};
                               auto received =
                                   pal::recv_from_socket(fd, buffer, size, &address);
                               if (!received) {
                                   return fail(received.error());
                               }
                               auto endpoint = pal::from_native(address);
                               if (!endpoint) {
                                   return fail(endpoint.error());
                               }
                               *peer = std::move(*endpoint);
                               return *received;
                           }};
}

[[nodiscard]] inline auto submit_send_to(const net::Socket& socket, const void* buffer,
                                         std::size_t size,
                                         const net::Endpoint& peer) noexcept {
    auto native = pal::to_native(peer);
    return SocketAwaitable{socket.state(), SocketOperation::write,
                           [buffer, size, native = std::move(native)](
                               pal::NativeSocket fd) noexcept
                               -> expected<std::size_t, error_code> {
                               if (!native) {
                                   return fail(native.error());
                               }
                               return pal::send_to_socket(fd, buffer, size, *native);
                           }};
}

template <net::IovecSlice Slice>
[[nodiscard]] inline auto build_iovecs(std::span<Slice> buffers, iovec* out,
                                       std::size_t* count) noexcept
    -> status<error_code> {
    if (buffers.size() > net::max_iovecs) {
        return fail(std::errc::invalid_argument);
    }
    *count = buffers.size();
    for (std::size_t i = 0; i < buffers.size(); ++i) {
        out[i].iov_base = const_cast<void*>(buffers[i].data);
        out[i].iov_len = buffers[i].size;
    }
    return {};
}

[[nodiscard]] inline auto submit_readv(const net::Socket& socket,
                                       std::span<net::IoSliceMut> buffers) noexcept {
    return SocketAwaitable{socket.state(), SocketOperation::read,
                           [buffers](pal::NativeSocket fd) noexcept
                               -> expected<std::size_t, error_code> {
                               iovec native[net::max_iovecs];
                               std::size_t count = 0;
                               if (auto built = build_iovecs(buffers, native, &count);
                                   !built) {
                                   return fail(built.error());
                               }
                               return pal::readv_socket(fd, native, static_cast<int>(count));
                           }};
}

[[nodiscard]] inline auto submit_readv(const std::shared_ptr<SocketStateBase>& state,
                                       std::span<net::IoSliceMut> buffers) noexcept {
    return SocketAwaitable{state, SocketOperation::read,
                           [buffers](pal::NativeSocket fd) noexcept
                               -> expected<std::size_t, error_code> {
                               iovec native[net::max_iovecs];
                               std::size_t count = 0;
                               if (auto built = build_iovecs(buffers, native, &count);
                                   !built) {
                                   return fail(built.error());
                               }
                               return pal::readv_socket(fd, native, static_cast<int>(count));
                           }};
}

[[nodiscard]] inline auto submit_writev(const net::Socket& socket,
                                        std::span<const net::IoSlice> buffers) noexcept {
    return SocketAwaitable{socket.state(), SocketOperation::write,
                           [buffers](pal::NativeSocket fd) noexcept
                               -> expected<std::size_t, error_code> {
                               iovec native[net::max_iovecs];
                               std::size_t count = 0;
                               if (auto built = build_iovecs(buffers, native, &count);
                                   !built) {
                                   return fail(built.error());
                               }
                               return pal::writev_socket(fd, native, static_cast<int>(count));
                           }};
}

[[nodiscard]] inline auto submit_writev(const std::shared_ptr<SocketStateBase>& state,
                                        std::span<const net::IoSlice> buffers) noexcept {
    return SocketAwaitable{state, SocketOperation::write,
                           [buffers](pal::NativeSocket fd) noexcept
                               -> expected<std::size_t, error_code> {
                               iovec native[net::max_iovecs];
                               std::size_t count = 0;
                               if (auto built = build_iovecs(buffers, native, &count);
                                   !built) {
                                   return fail(built.error());
                               }
                               return pal::writev_socket(fd, native, static_cast<int>(count));
                           }};
}

[[nodiscard]] inline auto submit_connect(const net::Socket& socket,
                                         const net::Endpoint&) noexcept {
    return SocketAwaitable{socket.state(), SocketOperation::connect,
                           [](pal::NativeSocket) noexcept -> expected<std::size_t, error_code> {
                               return std::size_t{0};
                           }};
}

} // namespace muxio::io::detail

#endif // epoll backend
