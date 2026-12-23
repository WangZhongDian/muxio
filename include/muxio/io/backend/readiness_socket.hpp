#pragma once

#include <muxio/io/backend/driver.hpp>

// Shared epoll/kqueue operation state machine. Completion backends retain
// their own request lifecycle and never use this readiness retry path.
#if defined(MUXIO_IO_REGISTRATIONS)

#include <atomic>
#include <cerrno>
#include <concepts>
#include <cstddef>
#include <coroutine>
#include <expected>
#include <memory>
#include <mutex>
#include <poll.h>
#include <utility>

#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/io/backend/posix_socket.hpp>
#include <muxio/io/net/iovec.hpp>
#include <muxio/io/net/socket.hpp>
#include <muxio/runtime/context.hpp>

namespace muxio::io::detail {

/// Readiness socket state: the descriptor and its persistent registration.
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
        if (!registration.command_done_.load(std::memory_order_acquire)) {
            // A previous command still owns this intrusive node on the loop's
            // command queue. Drain it before issuing a fresh add; otherwise
            // callers could observe unacked state and race close()'s removal.
            loop.wait_io_setup(registration);
            if (registration.registered.load(std::memory_order_acquire)) {
                return {};
            }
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
            // detached loop (Runtime destroyed first, whose stop() cleared both
            // flags in detach_all after joining the reactor) is skipped so a
            // late-closing socket never touches a destroyed EventLoop.
            events_->remove_io(&registration);
        }
        fd.store(pal::invalid_socket, std::memory_order_release);
        pal::close_socket(native);
    }

    IoRegistration registration{};
    std::atomic_flag read_busy = ATOMIC_FLAG_INIT;
    std::atomic_flag write_busy = ATOMIC_FLAG_INIT;

private:
    template <typename Attempt>
        requires SocketAttemptFor<Attempt, pal::NativeSocket>
    friend class SocketAwaitable;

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

/// Completion-oriented operation boundary shared by network API types. A
/// readiness backend retries the nonblocking syscall after the persistent
/// registration wakes it; a completion backend can replace this awaiter without
/// changing TcpStream/TcpListener.
template <typename Attempt>
    requires SocketAttemptFor<Attempt, pal::NativeSocket>
class SocketAwaitable {
public:
    SocketAwaitable(std::shared_ptr<SocketStateBase> state, SocketOperation operation,
                    Attempt attempt) noexcept
        : state_(std::move(state)), operation_(operation), attempt_(std::move(attempt)) {
        cancellation_.ctx = this;
        cancellation_.fn = [](muxio::detail::CancellationNode* node) noexcept {
            auto* self = static_cast<SocketAwaitable*>(node->ctx);
            self->cancelled_ = true;
            self->disarm_wait();
            self->waker_.wake();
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
            return suspend_unless(finish(fail(std::errc::operation_canceled)));
        }
        auto* state = socket_state();
        if (state == nullptr) {
            return suspend_unless(finish(fail(std::errc::bad_file_descriptor)));
        }
        // Admission covers ready syscalls as well as suspended waiters. A
        // rejected duplicate must not consume data or disarm its peer.
        if (busy_flag().test_and_set(std::memory_order_acquire)) {
            return suspend_unless(finish(fail(std::errc::operation_in_progress)));
        }
        owned_ = true;
        if (auto registered = state->ensure_registered(runtime_->events()); !registered) {
            return suspend_unless(finish(fail(registered.error())));
        }
        if (!h.promise().cancellation_root().arm(cancellation_)) {
            return suspend_unless(finish(fail(std::errc::operation_canceled)));
        }
        return suspend_unless(poll());
    }

    [[nodiscard]] auto await_resume() noexcept -> expected<std::size_t, error_code> {
        release();
        // EAGAIN is handled by worker-side re-polling before resume. This
        // function only consumes a terminal result; it never spins or retries.
        return std::move(result_);
    }

    ~SocketAwaitable() { release(); }

private:
    bool suspend_unless(bool ready) noexcept {
        if (!ready) {
            control_->set_resume_poll(this, [](void* context) noexcept {
                return static_cast<SocketAwaitable*>(context)->poll();
            });
        }
        return !ready;
    }

    bool finish(expected<std::size_t, error_code> result) noexcept {
#if MUXIO_DIAGNOSTICS
        end_wait();
#endif
        result_ = std::move(result);
        completed_ = true;
        // Success owns its bytes/fd even if cancellation races a budget yield.
        if (!muxio::detail::poll_budget_consume()) {
            waker_.wake();
            return false;
        }
        return true;
    }

    IoArm arm() noexcept {
        const auto result = socket_state()->registration.arm(read_direction(), waker_);
        submitted_ = result == IoArm::suspended;
#if MUXIO_DIAGNOSTICS
        if (submitted_ && !waiting_) {
            waiting_ = true;
            runtime_->record_readiness_wait(1);
            control_->diagnostics.update_wait(wait_kind(),
                static_cast<std::uintptr_t>(socket_state()->fd.load(std::memory_order_relaxed)));
        }
#endif
        return result;
    }

    bool arm_error(IoArm result) noexcept {
        if (result == IoArm::busy) {
            return finish(fail(std::errc::operation_in_progress));
        }
        if (const auto error = socket_state()->registration.error(); error) {
            return finish(fail(error));
        }
        return finish(fail(std::errc::bad_file_descriptor));
    }

    bool poll() noexcept {
        if (completed_) return true;
        auto* state = socket_state();
        // Serialize descriptor snapshots, nonblocking probes and readiness arms
        // with close's remove-and-close fence. Reactor/cancellation callbacks
        // only take the registration lock, never this state gate.
        std::lock_guard gate{state->setup_mutex_};
        const bool notified = submitted_;
        disarm_wait();
        if (cancelled_ || control_->cancellation_pending()) {
            return finish(fail(std::errc::operation_canceled));
        }
        const auto native = state->fd.load(std::memory_order_acquire);
        if (native == pal::invalid_socket ||
            state->registration.closed.load(std::memory_order_acquire)) {
            return finish(fail(std::errc::bad_file_descriptor));
        }
        if (const auto error = state->registration.error(); error) {
            return finish(fail(error));
        }
        if (operation_ == SocketOperation::readiness) {
            // Only the non-consuming readiness path pays for poll(2): epoll
            // (EPOLLET) and kqueue (EV_CLEAR) deliver edges, so unread bytes
            // left by a partial read or an external recv() need a current
            // kernel probe before arming the persistent SocketState slot.
            (void)notified;
            for (;;) {
                pollfd descriptor{native, POLLIN, 0};
#if defined(POLLRDHUP)
                descriptor.events |= POLLRDHUP;
#endif
                int rc = 0;
                do {
                    rc = ::poll(&descriptor, 1, 0);
                } while (rc < 0 && errno == EINTR);
                if (rc < 0) return finish(fail(pal::last_error()));
                if ((descriptor.revents & POLLNVAL) != 0) {
                    return finish(fail(std::errc::bad_file_descriptor));
                }
                if ((descriptor.revents &
                     (POLLIN | POLLPRI | POLLERR | POLLHUP
#if defined(POLLRDHUP)
                      | POLLRDHUP
#endif
                     )) != 0) {
                    // Never let a consumed edge latch bounce a following read.
                    state->registration.clear_ready(true);
                    return finish(std::size_t{0});
                }
                const auto armed = arm();
                if (armed == IoArm::suspended) return false;
                if (armed != IoArm::retry) return arm_error(armed);
                // arm() consumed a latched edge; re-probe the socket itself
                // instead of treating a stale edge as current readability.
                if (!muxio::detail::poll_budget_consume()) {
                    waker_.wake();
                    return false;
                }
            }
        }
        if (operation_ == SocketOperation::connect) {
            if (!notified) {
                const auto armed = arm();
                if (armed == IoArm::suspended) return false;
                if (armed != IoArm::retry) return arm_error(armed);
            }
            auto connected = pal::finish_connect(native);
            state->registration.clear_ready(false);
            if (!connected) return finish(fail(connected.error()));
            return finish(std::size_t{0});
        }
        for (;;) {
            if (control_->cancellation_pending()) {
                return finish(fail(std::errc::operation_canceled));
            }
            if (state->registration.closed.load(std::memory_order_acquire)) {
                return finish(fail(std::errc::bad_file_descriptor));
            }
            auto result = attempt_(native);
            const bool would_block = !result &&
                (result.error() == std::errc::operation_would_block ||
                 result.error() == std::errc::resource_unavailable_try_again);
            if (!would_block) {
                state->registration.clear_ready(read_direction());
                return finish(std::move(result));
            }
            // Bound repeated stale/cached edges by the cooperative budget,
            // not by a retry limit that fabricates an I/O failure.
            if (!muxio::detail::poll_budget_consume()) {
                waker_.wake();
                return false;
            }
            const auto armed = arm();
            if (armed == IoArm::suspended) return false;
            if (armed != IoArm::retry) return arm_error(armed);
        }
    }

    void disarm_wait() noexcept {
        if (submitted_) {
            submitted_ = false;
            socket_state()->registration.disarm(read_direction());
        }
    }

    void release() noexcept {
        // A stored awaiter may outlive its completed task and runtime. Include
        // CancellationNode's retained owner in the one-shot teardown fence.
        if (std::exchange(released_, true)) return;
        (void)cancellation_.disarm();
        disarm_wait();
#if MUXIO_DIAGNOSTICS
        end_wait();
#endif
        if (auto* control = std::exchange(control_, nullptr); control != nullptr)
            control->clear_resume_poll(this);
        if (owned_) {
            owned_ = false;
            busy_flag().clear(std::memory_order_release);
        }
    }

    [[nodiscard]] SocketState* socket_state() const noexcept {
        return static_cast<SocketState*>(state_.get());
    }

#if MUXIO_DIAGNOSTICS
    void end_wait() noexcept {
        if (waiting_) {
            waiting_ = false;
            runtime_->record_readiness_wait(-1);
            control_->diagnostics.update_wait(diagnostics::WaitKind::none, 0);
        }
    }

    [[nodiscard]] diagnostics::WaitKind wait_kind() const noexcept {
        switch (operation_) {
        case SocketOperation::read: return diagnostics::WaitKind::read;
        case SocketOperation::write: return diagnostics::WaitKind::write;
        case SocketOperation::accept: return diagnostics::WaitKind::accept;
        case SocketOperation::connect: return diagnostics::WaitKind::connect;
        case SocketOperation::readiness: return diagnostics::WaitKind::readiness;
        }
        return diagnostics::WaitKind::none;
    }
#endif

    [[nodiscard]] bool read_direction() const noexcept {
        return operation_ == SocketOperation::read ||
               operation_ == SocketOperation::accept ||
               operation_ == SocketOperation::readiness;
    }

    [[nodiscard]] std::atomic_flag& busy_flag() noexcept {
        auto* state = socket_state();
        return read_direction() ? state->read_busy : state->write_busy;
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
    bool owned_ = false;
    bool released_ = false;
#if MUXIO_DIAGNOSTICS
    bool waiting_ = false;
#endif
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

// Shares SocketState::read_busy and the persistent registration's read waker
// slot with read()/accept(). Only one read-side protocol owner may be active
// on a socket: an in-flight read rejects readable() (and vice versa) with
// operation_in_progress. Does not consume data or SO_ERROR.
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

#endif // MUXIO_IO_REGISTRATIONS
