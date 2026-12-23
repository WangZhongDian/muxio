#pragma once

// Windows-only completion backend. Editors and indexers may parse this header
// with a non-Windows compile command; keep the body inert there instead of
// diagnosing Windows APIs against the selected POSIX driver.
#if defined(_WIN32)

#include <algorithm>
#include <climits>
#include <array>
#include <atomic>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <expected>
#include <limits>
#include <memory>
#include <mutex>
#include <span>
#include <system_error>
#include <thread>
#include <utility>

#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/io/backend/iocp/driver.hpp>
#include <muxio/io/fd_watch.hpp>
#include <muxio/io/net/iovec.hpp>
#include <muxio/io/net/socket.hpp>
#include <muxio/pal/handle.hpp>
#include <muxio/pal/socket.hpp>
#include <muxio/runtime/context.hpp>

namespace muxio::io::detail {

[[nodiscard]] inline auto socket_readable_wait(
    std::shared_ptr<SocketStateBase> state) -> task<expected<std::size_t, error_code>>;

/// Windows socket state. The descriptor is associated with the completion
/// port once, lazily on the first operation.
class SocketState final : public SocketStateBase {
public:
    explicit SocketState(pal::NativeSocket native) noexcept : SocketStateBase(native) {}

    ~SocketState() override { close(); }

    [[nodiscard]] status<error_code> ensure_registered(EventLoop& loop) noexcept {
        if (auto admitted = loop.driver().admission(); !admitted) {
            return admitted;
        }
        if (associated_.load(std::memory_order_acquire)) {
            return {};
        }
        std::lock_guard lock{setup_mutex_};
        const pal::NativeSocket native = fd.load(std::memory_order_acquire);
        if (native == pal::invalid_socket) {
            return fail(std::errc::bad_file_descriptor);
        }
        if (auto result = loop.driver().associate(native); !result) {
            return result;
        }
        associated_.store(true, std::memory_order_release);
        return {};
    }

    void close() noexcept override {
        std::lock_guard lock{setup_mutex_};
        // Publish invalid fd BEFORE waking waiters via watch reset so a task
        // resuming on another worker observes close and reports
        // bad_file_descriptor rather than operation_canceled. Retire the watch
        // before closesocket so no stale WSAPoll request can observe a reused
        // SOCKET value. FdWatch never changes the socket's IOCP association,
        // mode or event subscriptions.
        const pal::NativeSocket native =
            fd.exchange(pal::invalid_socket, std::memory_order_acq_rel);
        associated_.store(false, std::memory_order_release);
        readable_watch_.reset();
        if (native != pal::invalid_socket) {
            pal::close_socket(native);
        }
    }

private:
    friend auto socket_readable_wait(
        std::shared_ptr<SocketStateBase> state) -> task<expected<std::size_t, error_code>>;

    std::mutex setup_mutex_{};
    std::atomic<bool> associated_{false};
    FdWatch readable_watch_{};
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

using ConnectExFn = BOOL(WSAAPI*)(SOCKET, const struct sockaddr*, int, PVOID, DWORD,
                                  LPDWORD, LPOVERLAPPED);
using AcceptExFn = BOOL(WSAAPI*)(SOCKET, SOCKET, PVOID, DWORD, DWORD, DWORD, LPDWORD,
                                 LPOVERLAPPED);
using GetAcceptExSockaddrsFn = VOID(WSAAPI*)(PVOID, DWORD, DWORD, DWORD,
                                             struct sockaddr**, LPINT,
                                             struct sockaddr**, LPINT);

[[nodiscard]] inline auto connect_ex_function(SOCKET socket) noexcept -> ConnectExFn {
    static ConnectExFn function = [] {
        ConnectExFn loaded = nullptr;
        SOCKET probe = INVALID_SOCKET;
        if (auto opened = pal::tcp_socket(AF_INET); opened) {
            probe = *opened;
        } else {
            return static_cast<ConnectExFn>(nullptr);
        }
        GUID guid = WSAID_CONNECTEX;
        DWORD bytes = 0;
        (void)::WSAIoctl(probe, SIO_GET_EXTENSION_FUNCTION_POINTER, &guid,
                         sizeof(guid), &loaded, sizeof(loaded), &bytes, nullptr, nullptr);
        pal::close_socket(probe);
        return loaded;
    }();
    (void)socket;
    return function;
}

[[nodiscard]] inline auto accept_ex_function(SOCKET socket) noexcept -> AcceptExFn {
    static AcceptExFn function = [] {
        AcceptExFn loaded = nullptr;
        SOCKET probe = INVALID_SOCKET;
        if (auto opened = pal::tcp_socket(AF_INET); opened) {
            probe = *opened;
        } else {
            return static_cast<AcceptExFn>(nullptr);
        }
        GUID guid = WSAID_ACCEPTEX;
        DWORD bytes = 0;
        (void)::WSAIoctl(probe, SIO_GET_EXTENSION_FUNCTION_POINTER, &guid,
                         sizeof(guid), &loaded, sizeof(loaded), &bytes, nullptr, nullptr);
        pal::close_socket(probe);
        return loaded;
    }();
    (void)socket;
    return function;
}

/// Shared overlapped lifetime. Every operation is submitted to Winsock and the
/// frame waits for the completion port to publish `done`; cancellation uses
/// CancelIoEx and still waits for the aborted completion.
class IocpOperationBase {
public:
    IocpOperationBase() noexcept {
        cancellation_.ctx = this;
        cancellation_.fn = [](muxio::detail::CancellationNode* node) noexcept {
            auto* self = static_cast<IocpOperationBase*>(node->ctx);
            self->cancelled_ = true;
            if (self->submitted_) {
                // CancelIoEx still retires through the target's completion
                // packet. Do not publish early readiness plus a second packet
                // wake that can leak into the task's next unrelated await.
                self->events_->driver().cancel(&self->request_);
            }
        };
    }

    IocpOperationBase(const IocpOperationBase&) = delete;
    IocpOperationBase& operator=(const IocpOperationBase&) = delete;

    ~IocpOperationBase() { release(); }

    [[nodiscard]] bool await_ready() const noexcept { return false; }

protected:
    template <SocketPromise Promise>
    [[nodiscard]] bool bind(std::coroutine_handle<Promise> h) noexcept {
        auto* state = static_cast<SocketState*>(state_.get());
        if (state == nullptr) {
            sync_result_ = fail(std::errc::bad_file_descriptor);
            return false;
        }
        fd_ = state->fd.load(std::memory_order_acquire);
        if (fd_ == pal::invalid_socket) {
            sync_result_ = fail(std::errc::bad_file_descriptor);
            return false;
        }
        runtime_ = h.promise().runtime();
        control_ = &h.promise().control();
        waker_ = h.promise().waker();
        events_ = &runtime_->events();
        if (auto registered = state->ensure_registered(*events_); !registered) {
            sync_result_ = fail(registered.error());
            return false;
        }
        if (control_->cancellation_pending()) {
            cancelled_ = true;
            return false;
        }
        if (!h.promise().cancellation_root().arm(cancellation_)) {
            cancelled_ = true;
            return false;
        }
        return true;
    }

    template <typename Submit>
        requires std::invocable<Submit&, OVERLAPPED&>
    [[nodiscard]] bool launch(Submit&& submit) noexcept {
        std::memset(&request_.overlapped, 0, sizeof(request_.overlapped));
        request_.socket = fd_;
        request_.result = -1;
        request_.done.store(false, std::memory_order_relaxed);
        request_.waker = waker_;
        auto& driver = events_->driver();
        if (auto registered = driver.register_request(&request_); !registered) {
            sync_result_ = fail(registered.error());
            return false;
        }
        const int result = submit(request_.overlapped);
        const int error = result == 0 ? 0 : ::WSAGetLastError();
        submitted_ = result == 0 || error == WSA_IO_PENDING;
        driver.finish_submission(&request_, submitted_);
        if (!submitted_) {
            sync_result_ = fail(pal::wsa_error(error));
        }
#if MUXIO_DIAGNOSTICS
        if (submitted_) {
            control_->diagnostics.update_wait(diagnostic_kind_, static_cast<std::uintptr_t>(fd_));
        }
#endif
        return submitted_;
    }

    [[nodiscard]] auto completion_result() noexcept -> expected<std::size_t, error_code> {
        (void)cancellation_.disarm();
        if (!submitted_) {
            if (cancelled_ ||
                (control_ != nullptr && control_->cancellation_pending())) {
                return fail(std::errc::operation_canceled);
            }
            return std::move(sync_result_);
        }
        // A completion already published by the port wins a cancellation that
        // raced it: read/write bytes are in the caller's buffer and an accepted
        // socket is already owned. Cancelling after the kernel finished must
        // not discard either.
        if (request_.done.load(std::memory_order_acquire)) {
            return take_completed_result();
        }
        if (cancelled_ || (control_ != nullptr && control_->cancellation_pending())) {
            return fail(std::errc::operation_canceled);
        }
        while (!request_.done.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        return take_completed_result();
    }

    [[nodiscard]] auto take_completed_result() noexcept
        -> expected<std::size_t, error_code> {
        const int result = request_.result;
        request_.result = -1;
        if (result < 0) {
            if (cancelled_ && -result == ERROR_OPERATION_ABORTED) {
                return fail(std::errc::operation_canceled);
            }
            return fail(pal::wsa_error(-result));
        }
        return static_cast<std::size_t>(result);
    }

    void release() noexcept {
        (void)cancellation_.disarm();
        if (!submitted_) {
            return;
        }
        submitted_ = false;
        if (events_ == nullptr || request_.done.load(std::memory_order_acquire)) {
            return;
        }
        auto& driver = events_->driver();
        driver.cancel(&request_);
        const bool inline_reactor = !events_->background();
        while (!request_.done.load(std::memory_order_acquire)) {
            if (inline_reactor) {
                (void)events_->poll_inline();
            } else {
                std::this_thread::yield();
            }
        }
    }

    std::shared_ptr<SocketStateBase> state_{};
    IocpRequest request_{};
    RuntimeContext* runtime_ = nullptr;
    EventLoop* events_ = nullptr;
    muxio::detail::TaskControl* control_ = nullptr;
    Waker waker_{};
    muxio::detail::CancellationNode cancellation_{};
    expected<std::size_t, error_code> sync_result_ = fail(std::errc::operation_in_progress);
    pal::NativeSocket fd_ = pal::invalid_socket;
    bool submitted_ = false;
    bool cancelled_ = false;
#if MUXIO_DIAGNOSTICS
    diagnostics::WaitKind diagnostic_kind_ = diagnostics::WaitKind::none;
#endif
};

class IocpReadWriteOp final : public IocpOperationBase {
public:
    IocpReadWriteOp(std::shared_ptr<SocketStateBase> state, bool read, void* buffer,
                    std::size_t size) noexcept
        : read_(read), buffer_(buffer), size_(size) {
        state_ = std::move(state);
#if MUXIO_DIAGNOSTICS
        diagnostic_kind_ = read ? diagnostics::WaitKind::read : diagnostics::WaitKind::write;
#endif
    }

    template <SocketPromise Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        if (!bind(h)) {
            return false;
        }
        if (size_ > static_cast<std::size_t>(INT_MAX)) {
            sync_result_ = fail(std::errc::message_size);
            return false;
        }
        return launch([this](OVERLAPPED& overlapped) noexcept {
            WSABUF buffer{};
            buffer.buf = static_cast<char*>(buffer_);
            buffer.len = static_cast<ULONG>(size_);
            DWORD bytes = 0;
            DWORD flags = 0;
            if (read_) {
                return ::WSARecv(fd_, &buffer, 1, &bytes, &flags, &overlapped, nullptr);
            }
            return ::WSASend(fd_, &buffer, 1, &bytes, 0, &overlapped, nullptr);
        });
    }

    [[nodiscard]] auto await_resume() noexcept -> expected<std::size_t, error_code> {
        return completion_result();
    }

private:
    bool read_ = true;
    void* buffer_ = nullptr;
    std::size_t size_ = 0;
};

class IocpVectoredOp final : public IocpOperationBase {
public:
    IocpVectoredOp(std::shared_ptr<SocketStateBase> state, bool read,
                   std::span<net::IoSliceMut> read_buffers,
                   std::span<const net::IoSlice> write_buffers) noexcept
        : read_(read), read_buffers_(read_buffers), write_buffers_(write_buffers) {
        state_ = std::move(state);
#if MUXIO_DIAGNOSTICS
        diagnostic_kind_ = read ? diagnostics::WaitKind::read : diagnostics::WaitKind::write;
#endif
    }

    template <SocketPromise Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        if (!bind(h)) {
            return false;
        }
        const std::size_t count =
            read_ ? read_buffers_.size() : write_buffers_.size();
        if (count > net::max_iovecs) {
            sync_result_ = fail(std::errc::invalid_argument);
            return false;
        }
        for (std::size_t i = 0; i < count; ++i) {
            const std::size_t length =
                read_ ? read_buffers_[i].size : write_buffers_[i].size;
            if (length > std::numeric_limits<ULONG>::max()) {
                sync_result_ = fail(std::errc::message_size);
                return false;
            }
            if (read_) {
                native_[i].buf = static_cast<char*>(read_buffers_[i].data);
                native_[i].len = static_cast<ULONG>(length);
            } else {
                native_[i].buf = const_cast<char*>(
                    static_cast<const char*>(write_buffers_[i].data));
                native_[i].len = static_cast<ULONG>(length);
            }
        }
        count_ = static_cast<DWORD>(count);
        return launch([this](OVERLAPPED& overlapped) noexcept {
            DWORD bytes = 0;
            DWORD flags = 0;
            if (read_) {
                return ::WSARecv(fd_, native_, count_, &bytes, &flags, &overlapped,
                                 nullptr);
            }
            return ::WSASend(fd_, native_, count_, &bytes, 0, &overlapped, nullptr);
        });
    }

    [[nodiscard]] auto await_resume() noexcept -> expected<std::size_t, error_code> {
        return completion_result();
    }

private:
    bool read_ = true;
    std::span<net::IoSliceMut> read_buffers_{};
    std::span<const net::IoSlice> write_buffers_{};
    WSABUF native_[net::max_iovecs]{};
    DWORD count_ = 0;
};

class IocpAcceptOp final : public IocpOperationBase {
public:
    explicit IocpAcceptOp(std::shared_ptr<SocketStateBase> state) noexcept {
        state_ = std::move(state);
#if MUXIO_DIAGNOSTICS
        diagnostic_kind_ = diagnostics::WaitKind::accept;
#endif
    }

    ~IocpAcceptOp() {
        release();
        if (accept_socket_ != INVALID_SOCKET) {
            pal::close_socket(accept_socket_);
        }
    }

    template <SocketPromise Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        if (!bind(h)) {
            return false;
        }
        auto accept = accept_ex_function(fd_);
        if (accept == nullptr) {
            sync_result_ = fail(std::errc::operation_not_supported);
            return false;
        }
        sockaddr_storage local{};
        int local_length = sizeof(local);
        if (::getsockname(fd_, reinterpret_cast<sockaddr*>(&local), &local_length) ==
            SOCKET_ERROR) {
            sync_result_ = fail(pal::last_error());
            return false;
        }
        accept_socket_ = ::WSASocketW(local.ss_family, SOCK_STREAM, IPPROTO_TCP, nullptr,
                                      0, WSA_FLAG_OVERLAPPED);
        if (accept_socket_ == INVALID_SOCKET) {
            sync_result_ = fail(pal::last_error());
            return false;
        }
        return launch([this, accept](OVERLAPPED& overlapped) noexcept {
            DWORD bytes = 0;
            return accept(fd_, accept_socket_, address_buffer_.data(), 0,
                          address_length, address_length, &bytes, &overlapped)
                       ? 0
                       : SOCKET_ERROR;
        });
    }

    [[nodiscard]] auto await_resume() noexcept -> expected<std::size_t, error_code> {
        auto completed = completion_result();
        if (!completed) {
            return completed;
        }
        if (::setsockopt(accept_socket_, SOL_SOCKET, SO_UPDATE_ACCEPT_CONTEXT,
                         reinterpret_cast<const char*>(&fd_), sizeof(fd_)) ==
            SOCKET_ERROR) {
            return fail(pal::last_error());
        }
        const SOCKET accepted = std::exchange(accept_socket_, INVALID_SOCKET);
        return static_cast<std::size_t>(accepted);
    }

private:
    static constexpr DWORD address_length =
        static_cast<DWORD>(sizeof(sockaddr_storage) + 16);
    SOCKET accept_socket_ = INVALID_SOCKET;
    std::array<char, 2 * address_length> address_buffer_{};
};

class IocpConnectOp final : public IocpOperationBase {
public:
    IocpConnectOp(std::shared_ptr<SocketStateBase> state,
                  const net::Endpoint& peer) noexcept
        : address_(pal::to_native(peer)) {
        state_ = std::move(state);
#if MUXIO_DIAGNOSTICS
        diagnostic_kind_ = diagnostics::WaitKind::connect;
#endif
    }

    template <SocketPromise Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        if (!bind(h)) {
            return false;
        }
        if (!address_) {
            sync_result_ = fail(address_.error());
            return false;
        }
        auto connect = connect_ex_function(fd_);
        if (connect == nullptr) {
            sync_result_ = fail(std::errc::operation_not_supported);
            return false;
        }
        return launch([this, connect](OVERLAPPED& overlapped) noexcept {
            DWORD bytes = 0;
            return connect(fd_, address_->addr(), address_->length, nullptr, 0, &bytes,
                           &overlapped)
                       ? 0
                       : SOCKET_ERROR;
        });
    }

    [[nodiscard]] auto await_resume() noexcept -> expected<std::size_t, error_code> {
        auto completed = completion_result();
        if (!completed) {
            return completed;
        }
        if (::setsockopt(fd_, SOL_SOCKET, SO_UPDATE_CONNECT_CONTEXT, nullptr, 0) ==
            SOCKET_ERROR) {
            return fail(pal::last_error());
        }
        return std::size_t{0};
    }

private:
    expected<pal::SocketAddress, error_code> address_;
};

class IocpRecvFromOp final : public IocpOperationBase {
public:
    IocpRecvFromOp(std::shared_ptr<SocketStateBase> state, void* buffer,
                   std::size_t size, net::Endpoint* peer) noexcept
        : buffer_(buffer), size_(size), peer_(peer) {
        state_ = std::move(state);
#if MUXIO_DIAGNOSTICS
        diagnostic_kind_ = diagnostics::WaitKind::read;
#endif
    }

    template <SocketPromise Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        if (!bind(h)) {
            return false;
        }
        if (size_ > static_cast<std::size_t>(INT_MAX)) {
            sync_result_ = fail(std::errc::message_size);
            return false;
        }
        address_.length = sizeof(address_.storage);
        return launch([this](OVERLAPPED& overlapped) noexcept {
            WSABUF buffer{};
            buffer.buf = static_cast<char*>(buffer_);
            buffer.len = static_cast<ULONG>(size_);
            DWORD bytes = 0;
            DWORD flags = 0;
            return ::WSARecvFrom(fd_, &buffer, 1, &bytes, &flags, address_.addr(),
                                 &address_.length, &overlapped, nullptr);
        });
    }

    [[nodiscard]] auto await_resume() noexcept -> expected<std::size_t, error_code> {
        auto completed = completion_result();
        if (!completed) {
            return completed;
        }
        auto endpoint = pal::from_native(address_);
        if (!endpoint) {
            return fail(endpoint.error());
        }
        *peer_ = std::move(*endpoint);
        return completed;
    }

private:
    void* buffer_ = nullptr;
    std::size_t size_ = 0;
    net::Endpoint* peer_ = nullptr;
    pal::SocketAddress address_{};
};

class IocpSendToOp final : public IocpOperationBase {
public:
    IocpSendToOp(std::shared_ptr<SocketStateBase> state, const void* buffer,
                 std::size_t size, const net::Endpoint& peer) noexcept
        : buffer_(buffer), size_(size), address_(pal::to_native(peer)) {
        state_ = std::move(state);
#if MUXIO_DIAGNOSTICS
        diagnostic_kind_ = diagnostics::WaitKind::write;
#endif
    }

    template <SocketPromise Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        if (!bind(h)) {
            return false;
        }
        if (!address_) {
            sync_result_ = fail(address_.error());
            return false;
        }
        if (size_ > static_cast<std::size_t>(INT_MAX)) {
            sync_result_ = fail(std::errc::message_size);
            return false;
        }
        return launch([this](OVERLAPPED& overlapped) noexcept {
            WSABUF buffer{};
            buffer.buf = const_cast<char*>(static_cast<const char*>(buffer_));
            buffer.len = static_cast<ULONG>(size_);
            DWORD bytes = 0;
            return ::WSASendTo(fd_, &buffer, 1, &bytes, 0, address_->addr(),
                               address_->length, &overlapped, nullptr);
        });
    }

    [[nodiscard]] auto await_resume() noexcept -> expected<std::size_t, error_code> {
        return completion_result();
    }

private:
    const void* buffer_ = nullptr;
    std::size_t size_ = 0;
    expected<pal::SocketAddress, error_code> address_;
};

[[nodiscard]] inline auto submit_read(const net::Socket& socket, void* buffer,
                                      std::size_t size) noexcept {
    return IocpReadWriteOp{socket.state(), true, buffer, size};
}

[[nodiscard]] inline auto submit_read(const std::shared_ptr<SocketStateBase>& state,
                                      void* buffer, std::size_t size) noexcept {
    return IocpReadWriteOp{state, true, buffer, size};
}

[[nodiscard]] inline auto submit_write(const net::Socket& socket, const void* buffer,
                                       std::size_t size) noexcept {
    return IocpReadWriteOp{socket.state(), false, const_cast<void*>(buffer), size};
}

[[nodiscard]] inline auto submit_write(const std::shared_ptr<SocketStateBase>& state,
                                       const void* buffer, std::size_t size) noexcept {
    return IocpReadWriteOp{state, false, const_cast<void*>(buffer), size};
}

[[nodiscard]] inline auto submit_readv(const net::Socket& socket,
                                       std::span<net::IoSliceMut> buffers) noexcept {
    return IocpVectoredOp{socket.state(), true, buffers, {}};
}

[[nodiscard]] inline auto submit_readv(const std::shared_ptr<SocketStateBase>& state,
                                       std::span<net::IoSliceMut> buffers) noexcept {
    return IocpVectoredOp{state, true, buffers, {}};
}

[[nodiscard]] inline auto submit_writev(const net::Socket& socket,
                                        std::span<const net::IoSlice> buffers) noexcept {
    return IocpVectoredOp{socket.state(), false, {}, buffers};
}

[[nodiscard]] inline auto submit_writev(const std::shared_ptr<SocketStateBase>& state,
                                        std::span<const net::IoSlice> buffers) noexcept {
    return IocpVectoredOp{state, false, {}, buffers};
}

[[nodiscard]] inline auto submit_accept(const net::Socket& socket) noexcept {
    return IocpAcceptOp{socket.state()};
}

[[nodiscard]] inline auto submit_connect(const net::Socket& socket,
                                         const net::Endpoint& peer) noexcept {
    return IocpConnectOp{socket.state(), peer};
}

[[nodiscard]] inline auto submit_recv_from(const net::Socket& socket, void* buffer,
                                           std::size_t size,
                                           net::Endpoint* peer) noexcept {
    return IocpRecvFromOp{socket.state(), buffer, size, peer};
}

[[nodiscard]] inline auto submit_send_to(const net::Socket& socket, const void* buffer,
                                         std::size_t size,
                                         const net::Endpoint& peer) noexcept {
    return IocpSendToOp{socket.state(), buffer, size, peer};
}

/// Non-consuming socket readability backed by a cached SocketState-owned
/// FdWatch (the Runtime's shared WSAPoll poller). Never associates with IOCP or
/// consumes data/SO_ERROR. Takes `state` by value into the coroutine frame so
/// the SocketState outlives the wait even for a temporary net::Socket caller.
/// FdWatch serializes concurrent readable() calls on this state (returning
/// operation_in_progress); callers must still obey a single read-side protocol
/// owner and not race raw recv() with in-flight reads.
[[nodiscard]] inline auto socket_readable_wait(
    std::shared_ptr<SocketStateBase> state) -> task<expected<std::size_t, error_code>> {
    if (state == nullptr) co_return fail(std::errc::bad_file_descriptor);
    auto* socket_state = static_cast<SocketState*>(state.get());
    error_code error;
    // Obtain the borrowed awaiter under setup_mutex_, serialized with close().
    // Afterwards FdWatch owns the retirement fence against concurrent reset.
    auto wait = [&]() -> WatchAwaiter {
        std::lock_guard lock{socket_state->setup_mutex_};
        const auto native = socket_state->fd.load(std::memory_order_acquire);
        if (native == pal::invalid_socket) {
            error = std::make_error_code(std::errc::bad_file_descriptor);
        } else if (!socket_state->readable_watch_.valid()) {
            socket_state->readable_watch_ = FdWatch{
                pal::from_socket(native), Interest::readable, pal::HandleKind::socket};
        }
        return socket_state->readable_watch_.wait(Interest::readable);
    }();
    if (error) co_return fail(error);
    auto ready = co_await wait;
    if (!ready) co_return fail(ready.error());
    co_return std::size_t{0};
}

[[nodiscard]] inline auto submit_readable(
    const std::shared_ptr<SocketStateBase>& state) noexcept {
    return socket_readable_wait(state);
}

[[nodiscard]] inline auto submit_readable(const net::Socket& socket) noexcept {
    return socket_readable_wait(socket.state());
}

} // namespace muxio::io::detail

#endif // defined(_WIN32)
