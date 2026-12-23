#pragma once

// io_uring-only backend. Editors and indexers may parse this header with the
// default epoll compile command; keep the body inert unless the completion
// backend is selected.
#if defined(__linux__) && \
    (defined(MUXIO_IO_BACKEND_URING) || defined(MUXIO_IO_URING))

#include <atomic>
#include <cerrno>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <expected>
#include <memory>
#include <mutex>
#include <span>
#include <system_error>
#include <thread>
#include <utility>

#include <linux/io_uring.h>
#include <poll.h>
#include <sys/socket.h>

#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/io/backend/posix_socket.hpp>
#include <muxio/io/backend/readiness/readiness.hpp>
#include <muxio/io/backend/uring/driver.hpp>
#include <muxio/io/net/iovec.hpp>
#include <muxio/io/net/socket.hpp>
#include <muxio/runtime/context.hpp>

namespace muxio::io::detail {

// Separate from the driver's intrusive list: the state owns admission/close,
// while only the driver owns kernel request retirement. Nodes live in awaiters.
struct UringPending {
    uring::Request* request = nullptr;
    EventLoop* events = nullptr;
    UringPending* next = nullptr;
};

/// Completion-backend descriptor state. The per-descriptor gate fences native
/// probes and SQE admission against close, without a runtime-global lock.
class SocketState final : public SocketStateBase {
public:
    explicit SocketState(pal::NativeSocket native) noexcept : SocketStateBase(native) {}

    ~SocketState() override { close(); }

    void close() noexcept override {
        std::lock_guard lock{operation};
        const pal::NativeSocket native =
            fd.exchange(pal::invalid_socket, std::memory_order_acq_rel);
        if (native == pal::invalid_socket) return;
        for (auto* node = pending; node != nullptr; node = node->next) {
            if (!node->request->done.load(std::memory_order_acquire)) {
                (void)node->events->driver().cancel(node->request);
                retire(*node);
            }
        }
        // Every target's completion and final wake retired before descriptor
        // reuse. Completion never acquires operation or unlinks these nodes.
        pal::close_socket(native);
    }

    static void retire(UringPending& node) noexcept {
        while (!node.request->done.load(std::memory_order_acquire)) {
            if (!node.events->background()) (void)node.events->poll_inline();
            else std::this_thread::yield();
        }
    }

    std::mutex operation{};
    UringPending* pending = nullptr;
    // Coordinates submit_readable() waiters with each other and with
    // io::Fd::readable() on the same state. Plain UringReadWriteOp reads are
    // deliberately left lock-free: io_uring reads are not mutually serialized
    // with readable() and must not race external raw recv() calls.
    std::atomic_flag readable_busy = ATOMIC_FLAG_INIT;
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

[[nodiscard]] inline auto would_block(error_code error) noexcept -> bool {
    return error == std::errc::operation_would_block ||
           error == std::errc::resource_unavailable_try_again;
}

/// Shared lifetime protocol for one completion operation. The request node is
/// part of the coroutine frame; a destroy/cancel path submits
/// `IORING_OP_ASYNC_CANCEL` and waits for the kernel to stop touching the
/// buffer before the frame is released.
class UringOperationBase {
public:
    UringOperationBase() noexcept {
        cancellation_.ctx = this;
        cancellation_.fn = [](muxio::detail::CancellationNode* node) noexcept {
            auto* self = static_cast<UringOperationBase*>(node->ctx);
            self->cancelled_ = true;
            if (self->submitted_) {
                // Resume only from the target CQE. An early cancellation wake
                // followed by the CQE wake can leave stale readiness for the
                // coroutine's next await (for example a child join).
                (void)self->events_->driver().cancel(&self->request_);
            }
            // Non-submitted synchronous/budget-deferred results already have
            // their own readiness; cancellation must not add a second wake.
        };
    }

    UringOperationBase(const UringOperationBase&) = delete;
    UringOperationBase& operator=(const UringOperationBase&) = delete;

    ~UringOperationBase() { release(); }

    [[nodiscard]] bool await_ready() const noexcept { return false; }

protected:
    [[nodiscard]] std::unique_lock<std::mutex> lock_state() noexcept {
        if (auto* state = static_cast<SocketState*>(state_.get()); state != nullptr)
            return std::unique_lock<std::mutex>{state->operation};
        return {};
    }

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
        if (auto admitted = events_->driver().admission(); !admitted) {
            set_result(fail(admitted.error()));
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

    void set_result(expected<std::size_t, error_code> result) noexcept {
        sync_result_ = std::move(result);
        has_sync_result_ = true;
    }

    /// A ready syscall result was already produced. Keep it, but feed the
    /// cooperative budget; when exhausted, wake the task and suspend so the
    /// next poll returns the stored result from behind other runnable work.
    template <SocketPromise Promise>
    [[nodiscard]] bool defer_ready(std::coroutine_handle<Promise> h) noexcept {
        if (muxio::detail::poll_budget_consume()) {
            return false;
        }
        h.promise().waker().wake();
        return true;
    }

    [[nodiscard]] bool would_block() const noexcept {
        return !sync_result_ && io::detail::would_block(sync_result_.error());
    }

    template <typename Prepare>
        requires std::invocable<Prepare&, io_uring_sqe&>
    [[nodiscard]] bool submit(Prepare&& prepare) noexcept {
        request_.waker = waker_;
        has_sync_result_ = false;
        auto submitted = events_->driver().submit(&request_, std::forward<Prepare>(prepare));
        if (!submitted) {
            sync_result_ = fail(submitted.error());
            return false;
        }
        submitted_ = true;
        auto* state = static_cast<SocketState*>(state_.get());
        pending_.request = &request_;
        pending_.events = events_;
        pending_.next = state->pending;
        state->pending = &pending_;
#if MUXIO_DIAGNOSTICS
        control_->diagnostics.update_wait(diagnostic_kind_, static_cast<std::uintptr_t>(fd_));
#endif
        return true;
    }

    [[nodiscard]] auto completion_result() noexcept -> expected<std::size_t, error_code> {
        (void)cancellation_.disarm();
        auto result = [this]() noexcept -> expected<std::size_t, error_code> {
            // Irreversible synchronous results survive cancellation racing them.
            if (has_sync_result_) return std::move(sync_result_);
            if (!submitted_) {
                if (cancelled_ || (control_ != nullptr && control_->cancellation_pending()))
                    return fail(std::errc::operation_canceled);
                return std::move(sync_result_);
            }
            // Only the target CQE grants readiness. Join its final wake before
            // consuming the result. A successful read/write/accept owns its
            // result even when cancellation raced kernel completion.
            while (!request_.done.load(std::memory_order_acquire))
                std::this_thread::yield();
            const int completed = std::exchange(request_.result, -EINPROGRESS);
            if (completed < 0)
                return fail(error_code{-completed, std::generic_category()});
            return static_cast<std::size_t>(completed);
        }();
        release();
        return result;
    }

    void release() noexcept {
        // Includes cancellation's retained owner pointer: a consumed awaiter
        // may be destroyed after both its TaskControl and Runtime are gone.
        if (std::exchange(released_, true)) return;
        (void)cancellation_.disarm();
        control_ = nullptr;
        if (!submitted_) {
            return;
        }
        auto gate = lock_state();
        if (!request_.done.load(std::memory_order_acquire)) {
            (void)events_->driver().cancel(&request_);
            SocketState::retire(pending_);
        }
        auto* state = static_cast<SocketState*>(state_.get());
        auto** link = &state->pending;
        while (*link != nullptr && *link != &pending_) link = &(*link)->next;
        if (*link == &pending_) *link = pending_.next;
        submitted_ = false;
    }

    std::shared_ptr<SocketStateBase> state_{};
    uring::Request request_{};
    UringPending pending_{};
    RuntimeContext* runtime_ = nullptr;
    EventLoop* events_ = nullptr;
    muxio::detail::TaskControl* control_ = nullptr;
    Waker waker_{};
    muxio::detail::CancellationNode cancellation_{};
    expected<std::size_t, error_code> sync_result_ = fail(std::errc::operation_in_progress);
    pal::NativeSocket fd_ = pal::invalid_socket;
    bool has_sync_result_ = false;
    bool submitted_ = false;
    bool cancelled_ = false;
    bool released_ = false;
#if MUXIO_DIAGNOSTICS
    diagnostics::WaitKind diagnostic_kind_ = diagnostics::WaitKind::none;
#endif
};

/// Plain read/write on a byte stream.
class UringReadWriteOp final : public UringOperationBase {
public:
    UringReadWriteOp(std::shared_ptr<SocketStateBase> state, bool read, void* buffer,
                     std::size_t size) noexcept
        : read_(read) {
        state_ = std::move(state);
#if MUXIO_DIAGNOSTICS
        diagnostic_kind_ = read ? diagnostics::WaitKind::read : diagnostics::WaitKind::write;
#endif
        buffer_ = buffer;
        size_ = size;
    }

    ~UringReadWriteOp() { release(); }

    template <SocketPromise Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        auto gate = lock_state();
        if (!bind(h)) {
            return false;
        }
        if (size_ > static_cast<std::size_t>(UINT32_MAX)) {
            set_result(fail(std::errc::message_size));
            return false;
        }
        set_result(read_ ? read_socket(fd_, buffer_, size_)
                         : write_socket(fd_, buffer_, size_));
        if (!would_block()) {
            return defer_ready(h);
        }
        return submit([this](io_uring_sqe& sqe) noexcept {
            sqe.opcode = read_ ? IORING_OP_READ : IORING_OP_WRITE;
            sqe.fd = fd_;
            sqe.addr = reinterpret_cast<std::uint64_t>(buffer_);
            sqe.len = static_cast<std::uint32_t>(size_);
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

/// Vectored read/write. The iovec array is kernel-visible for the lifetime of
/// the operation, so it lives in this frame rather than on the probe stack.
class UringVectoredOp final : public UringOperationBase {
public:
    UringVectoredOp(std::shared_ptr<SocketStateBase> state, bool read,
                    std::span<net::IoSliceMut> read_buffers,
                    std::span<const net::IoSlice> write_buffers) noexcept
        : read_(read), read_buffers_(read_buffers), write_buffers_(write_buffers) {
        state_ = std::move(state);
#if MUXIO_DIAGNOSTICS
        diagnostic_kind_ = read ? diagnostics::WaitKind::read : diagnostics::WaitKind::write;
#endif
    }

    ~UringVectoredOp() { release(); }

    template <SocketPromise Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        auto gate = lock_state();
        if (!bind(h)) {
            return false;
        }
        const auto count = read_ ? read_buffers_.size() : write_buffers_.size();
        if (count > net::max_iovecs) {
            set_result(fail(std::errc::invalid_argument));
            return false;
        }
        if (count == 0) {
            set_result(std::size_t{0});
            return false;
        }
        for (std::size_t i = 0; i < count; ++i) {
            if (read_) {
                native_[i].iov_base = read_buffers_[i].data;
                native_[i].iov_len = read_buffers_[i].size;
            } else {
                native_[i].iov_base = const_cast<void*>(write_buffers_[i].data);
                native_[i].iov_len = write_buffers_[i].size;
            }
        }
        count_ = static_cast<int>(count);
        set_result(read_ ? pal::readv_socket(fd_, native_, count_)
                         : pal::writev_socket(fd_, native_, count_));
        if (!would_block()) {
            return defer_ready(h);
        }
        return submit([this](io_uring_sqe& sqe) noexcept {
            sqe.opcode = read_ ? IORING_OP_READV : IORING_OP_WRITEV;
            sqe.fd = fd_;
            sqe.addr = reinterpret_cast<std::uint64_t>(native_);
            sqe.len = static_cast<std::uint32_t>(count_);
        });
    }

    [[nodiscard]] auto await_resume() noexcept -> expected<std::size_t, error_code> {
        return completion_result();
    }

private:
    bool read_ = true;
    std::span<net::IoSliceMut> read_buffers_{};
    std::span<const net::IoSlice> write_buffers_{};
    iovec native_[net::max_iovecs]{};
    int count_ = 0;
};

class UringAcceptOp final : public UringOperationBase {
public:
    explicit UringAcceptOp(std::shared_ptr<SocketStateBase> state) noexcept {
        state_ = std::move(state);
#if MUXIO_DIAGNOSTICS
        diagnostic_kind_ = diagnostics::WaitKind::accept;
#endif
    }

    ~UringAcceptOp() {
        release();
        // Cancellation can win await_resume even when accept succeeded in the
        // kernel. A deferred synchronous probe can likewise be dropped before
        // its result is claimed. Both still own the accepted descriptor.
        if (!claimed_) {
            if (has_sync_result_ && sync_result_) {
                pal::close_socket(static_cast<pal::NativeSocket>(*sync_result_));
            } else if (request_.result >= 0) {
                pal::close_socket(static_cast<pal::NativeSocket>(request_.result));
            }
        }
    }

    template <SocketPromise Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        auto gate = lock_state();
        if (!bind(h)) {
            return false;
        }
        set_result(accept_socket(fd_));
        if (!would_block()) {
            return defer_ready(h);
        }
        return submit([this](io_uring_sqe& sqe) noexcept {
            sqe.opcode = IORING_OP_ACCEPT;
            sqe.fd = fd_;
            sqe.accept_flags = SOCK_NONBLOCK | SOCK_CLOEXEC;
        });
    }

    [[nodiscard]] auto await_resume() noexcept -> expected<std::size_t, error_code> {
        auto result = completion_result();
        claimed_ = result.has_value();
        return result;
    }

private:
    bool claimed_ = false;
};

/// Nonblocking connect completion. `connect(2)` already returned EINPROGRESS,
/// so this only waits for writability and reaps SO_ERROR.
class UringConnectOp final : public UringOperationBase {
public:
    explicit UringConnectOp(std::shared_ptr<SocketStateBase> state) noexcept {
        state_ = std::move(state);
#if MUXIO_DIAGNOSTICS
        diagnostic_kind_ = diagnostics::WaitKind::connect;
#endif
    }

    template <SocketPromise Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        auto gate = lock_state();
        if (!bind(h)) {
            return false;
        }
        return submit([this](io_uring_sqe& sqe) noexcept {
            sqe.opcode = IORING_OP_POLL_ADD;
            sqe.fd = fd_;
            sqe.poll32_events = POLLOUT;
        });
    }

    [[nodiscard]] auto await_resume() noexcept -> expected<std::size_t, error_code> {
        auto polled = completion_result();
        if (!polled) {
            return polled;
        }
        auto gate = lock_state();
        if (state_->fd.load(std::memory_order_acquire) != fd_)
            return fail(std::errc::bad_file_descriptor);
        auto finished = pal::finish_connect(fd_);
        if (!finished) {
            return fail(finished.error());
        }
        return std::size_t{0};
    }
};

class UringRecvFromOp final : public UringOperationBase {
public:
    UringRecvFromOp(std::shared_ptr<SocketStateBase> state, void* buffer,
                    std::size_t size, net::Endpoint* peer) noexcept
        : buffer_(buffer), size_(size), peer_(peer) {
        state_ = std::move(state);
#if MUXIO_DIAGNOSTICS
        diagnostic_kind_ = diagnostics::WaitKind::read;
#endif
    }

    ~UringRecvFromOp() { release(); }

    template <SocketPromise Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        auto gate = lock_state();
        if (!bind(h)) {
            return false;
        }
        pal::SocketAddress address{};
        auto received = pal::recv_from_socket(fd_, buffer_, size_, &address);
        if (received) {
            if (auto endpoint = pal::from_native(address); !endpoint) {
                set_result(fail(endpoint.error()));
                return false;
            } else {
                *peer_ = std::move(*endpoint);
                set_result(*received);
                return false;
            }
        }
        set_result(std::move(received));
        if (!would_block()) {
            return defer_ready(h);
        }
        return submit([this](io_uring_sqe& sqe) noexcept {
            message_ = msghdr{};
            iovec_.iov_base = buffer_;
            iovec_.iov_len = size_;
            message_.msg_name = &address_;
            message_.msg_namelen = sizeof(address_);
            message_.msg_iov = &iovec_;
            message_.msg_iovlen = 1;
            sqe.opcode = IORING_OP_RECVMSG;
            sqe.fd = fd_;
            sqe.addr = reinterpret_cast<std::uint64_t>(&message_);
            sqe.len = 1;
        });
    }

    [[nodiscard]] auto await_resume() noexcept -> expected<std::size_t, error_code> {
        auto completed = completion_result();
        if (!completed) {
            return completed;
        }
        if (has_sync_result_) {
            return completed;
        }
        auto endpoint = pal::from_native(address_.addr(), message_.msg_namelen);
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
    msghdr message_{};
    iovec iovec_{};
};

class UringSendToOp final : public UringOperationBase {
public:
    UringSendToOp(std::shared_ptr<SocketStateBase> state, const void* buffer,
                  std::size_t size, const net::Endpoint& peer) noexcept
        : buffer_(buffer), size_(size) {
        state_ = std::move(state);
#if MUXIO_DIAGNOSTICS
        diagnostic_kind_ = diagnostics::WaitKind::write;
#endif
        native_ = pal::to_native(peer);
    }

    ~UringSendToOp() { release(); }

    template <SocketPromise Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        auto gate = lock_state();
        if (!bind(h)) {
            return false;
        }
        if (!native_) {
            set_result(fail(native_.error()));
            return false;
        }
        set_result(pal::send_to_socket(fd_, buffer_, size_, *native_));
        if (!would_block()) {
            return defer_ready(h);
        }
        return submit([this](io_uring_sqe& sqe) noexcept {
            message_ = msghdr{};
            iovec_.iov_base = const_cast<void*>(buffer_);
            iovec_.iov_len = size_;
            message_.msg_name = native_->addr();
            message_.msg_namelen = native_->length;
            message_.msg_iov = &iovec_;
            message_.msg_iovlen = 1;
            sqe.opcode = IORING_OP_SENDMSG;
            sqe.fd = fd_;
            sqe.addr = reinterpret_cast<std::uint64_t>(&message_);
            sqe.len = 1;
            sqe.msg_flags = MSG_NOSIGNAL;
        });
    }

    [[nodiscard]] auto await_resume() noexcept -> expected<std::size_t, error_code> {
        return completion_result();
    }

private:
    const void* buffer_ = nullptr;
    std::size_t size_ = 0;
    expected<pal::SocketAddress, error_code> native_;
    msghdr message_{};
    iovec iovec_{};
};

/// Non-consuming readability completion. Used both by `readable()` sockets and
/// by `io::Fd::readable()` (pidfds/signalfds/pipes) on SocketState. Probes current
/// readiness first, otherwise submits one level-triggered POLL_ADD whose success
/// value is normalized to 0 (never a poll mask). Cancellation and retirement use
/// UringOperationBase's target-CQE + request.done fence unchanged.
class UringReadableOp final : public UringOperationBase {
public:
    UringReadableOp(std::shared_ptr<SocketStateBase> state, short events) noexcept
        : events_(events) {
        state_ = std::move(state);
#if MUXIO_DIAGNOSTICS
        diagnostic_kind_ = diagnostics::WaitKind::readiness;
#endif
    }

    ~UringReadableOp() { release(); }

    template <SocketPromise Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        auto gate = lock_state();
        if (!bind(h)) {
            return false;
        }
        if (events_ != POLLIN) {
            return submit([this](io_uring_sqe& sqe) noexcept {
                sqe.opcode = IORING_OP_POLL_ADD;
                sqe.fd = fd_;
                sqe.poll32_events = static_cast<std::uint32_t>(events_);
            });
        }
        auto* state = static_cast<SocketState*>(state_.get());
        if (state->readable_busy.test_and_set(std::memory_order_acquire)) {
            set_result(fail(std::errc::operation_in_progress));
            return false;
        }
        busy_state_ = state;
        auto ready = probe_watch(fd_, 1);
        if (ready && static_cast<unsigned>(*ready) != 0) {
            set_result(std::size_t{0});
            return defer_ready(h);
        }
        if (!ready && ready.error() == std::errc::bad_file_descriptor) {
            set_result(fail(ready.error()));
            return false;
        }
        // Not ready: submit the real pending request directly rather than
        // yielding without either a submitted request or a stored result.
        return submit([this](io_uring_sqe& sqe) noexcept {
            sqe.opcode = IORING_OP_POLL_ADD;
            sqe.fd = fd_;
            sqe.poll32_events = static_cast<std::uint32_t>(events_);
        });
    }

    [[nodiscard]] auto await_resume() noexcept -> expected<std::size_t, error_code> {
        auto completed = completion_result();
        // completion_result() calls UringOperationBase::release() statically;
        // run the derived release too so a stored awaiter that stays alive past
        // co_await releases readable_busy before the next readable() starts.
        release();
        if (!completed) return completed;
        return std::size_t{0};
    }

private:
    void release() noexcept {
        UringOperationBase::release();
        if (busy_state_ != nullptr) {
            busy_state_->readable_busy.clear(std::memory_order_release);
            busy_state_ = nullptr;
        }
    }

    short events_ = POLLIN;
    SocketState* busy_state_ = nullptr;
};

[[nodiscard]] inline auto submit_read(const net::Socket& socket, void* buffer,
                                      std::size_t size) noexcept {
    return UringReadWriteOp{socket.state(), true, buffer, size};
}

[[nodiscard]] inline auto submit_read(const std::shared_ptr<SocketStateBase>& state,
                                      void* buffer, std::size_t size) noexcept {
    return UringReadWriteOp{state, true, buffer, size};
}

[[nodiscard]] inline auto submit_write(const net::Socket& socket, const void* buffer,
                                       std::size_t size) noexcept {
    return UringReadWriteOp{socket.state(), false, const_cast<void*>(buffer), size};
}

[[nodiscard]] inline auto submit_write(const std::shared_ptr<SocketStateBase>& state,
                                       const void* buffer, std::size_t size) noexcept {
    return UringReadWriteOp{state, false, const_cast<void*>(buffer), size};
}

[[nodiscard]] inline auto submit_readv(const net::Socket& socket,
                                       std::span<net::IoSliceMut> buffers) noexcept {
    return UringVectoredOp{socket.state(), true, buffers, {}};
}

[[nodiscard]] inline auto submit_readv(const std::shared_ptr<SocketStateBase>& state,
                                       std::span<net::IoSliceMut> buffers) noexcept {
    return UringVectoredOp{state, true, buffers, {}};
}

[[nodiscard]] inline auto submit_writev(const net::Socket& socket,
                                        std::span<const net::IoSlice> buffers) noexcept {
    return UringVectoredOp{socket.state(), false, {}, buffers};
}

[[nodiscard]] inline auto submit_writev(const std::shared_ptr<SocketStateBase>& state,
                                        std::span<const net::IoSlice> buffers) noexcept {
    return UringVectoredOp{state, false, {}, buffers};
}

[[nodiscard]] inline auto submit_accept(const net::Socket& socket) noexcept {
    return UringAcceptOp{socket.state()};
}

[[nodiscard]] inline auto submit_connect(const net::Socket& socket,
                                         const net::Endpoint&) noexcept {
    return UringConnectOp{socket.state()};
}

[[nodiscard]] inline auto submit_recv_from(const net::Socket& socket, void* buffer,
                                           std::size_t size,
                                           net::Endpoint* peer) noexcept {
    return UringRecvFromOp{socket.state(), buffer, size, peer};
}

[[nodiscard]] inline auto submit_send_to(const net::Socket& socket, const void* buffer,
                                         std::size_t size,
                                         const net::Endpoint& peer) noexcept {
    return UringSendToOp{socket.state(), buffer, size, peer};
}

[[nodiscard]] inline auto submit_readable(const std::shared_ptr<SocketStateBase>& state,
                                          short events = POLLIN) noexcept {
    return UringReadableOp{state, events};
}

[[nodiscard]] inline auto submit_readable(const net::Socket& socket,
                                          short events = POLLIN) noexcept {
    return UringReadableOp{socket.state(), events};
}

} // namespace muxio::io::detail

#endif // io_uring backend
