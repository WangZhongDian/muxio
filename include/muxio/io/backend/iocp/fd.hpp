#pragma once

#if defined(_WIN32)

#include <atomic>
#include <climits>
#include <cstddef>
#include <cstring>
#include <memory>
#include <mutex>
#include <system_error>
#include <thread>
#include <utility>

#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/io/backend/iocp/driver.hpp>
#include <muxio/io/fd_watch.hpp>
#include <muxio/pal/handle.hpp>
#include <muxio/runtime/context.hpp>

namespace muxio::io::detail {

// Intrusive, in-frame pins. The state gate covers submission, unlink and close;
// IOCP retirement never takes it. close may therefore join each real completion
// (including its final wake) without depending on a coroutine resuming first.
struct FdPending {
    IocpRequest request{};
    EventLoop* events = nullptr;
    FdPending* next = nullptr;
};

class FdState final {
public:
    FdState(pal::NativeHandle native, pal::HandleKind kind) noexcept
        : native_(native), kind_(kind) {
        // This checks the resource class, NOT FILE_FLAG_OVERLAPPED. Adopting a
        // synchronous pipe is a precondition violation, like adopting a blocking
        // descriptor on a readiness backend. Disk files belong to muxio::fs.
        if (kind != pal::HandleKind::native && kind != pal::HandleKind::socket)
            support_error_ = std::make_error_code(std::errc::invalid_argument);
        else if (kind == pal::HandleKind::native && ::GetFileType(native) != FILE_TYPE_PIPE)
            support_error_ = std::make_error_code(std::errc::operation_not_supported);
    }
    FdState(const FdState&) = delete;
    FdState& operator=(const FdState&) = delete;
    ~FdState() { close(); }

    [[nodiscard]] pal::NativeHandle native() const noexcept {
        return native_.load(std::memory_order_acquire);
    }

    void close() noexcept {
        std::lock_guard lock{mutex_};
        const auto native = native_.exchange(pal::invalid_handle, std::memory_order_acq_rel);
        if (!pal::valid_handle(native, kind_)) return;
        // Borrowed probes must retire before the owned socket can be reused.
        readable_watch_.reset();
        for (auto* node = pending_; node != nullptr; node = node->next) {
            if (!node->request.done.load(std::memory_order_acquire)) {
                node->events->driver().cancel(&node->request);
                retire(*node);
            }
        }
        pal::close_handle(native, kind_);
    }

private:
    friend class FdOperation;
    friend auto fd_readable(std::shared_ptr<FdState>) noexcept
        -> task<expected<std::size_t, error_code>>;

    static void retire(FdPending& node) noexcept {
        // Outstanding operations keep the runtime and caller buffers alive.
        // No events pointer is consulted after the done retirement fence.
        while (!node.request.done.load(std::memory_order_acquire)) {
            if (!node.events->background()) (void)node.events->poll_inline();
            else std::this_thread::yield();
        }
    }

    std::atomic<pal::NativeHandle> native_{pal::invalid_handle};
    const pal::HandleKind kind_;
    std::mutex mutex_{};
    FdPending* pending_ = nullptr;
    // Only compared for identity; never dereference a previously bound loop.
    std::shared_ptr<muxio::detail::BorrowedIoLifetime> binding_{};
    FdWatch readable_watch_{};
    error_code support_error_{};
};

[[nodiscard]] inline auto make_fd_state(pal::NativeHandle native,
                                        pal::HandleKind kind) noexcept
    -> std::shared_ptr<FdState> {
    if (!pal::valid_handle(native, kind)) return {};
    return std::make_shared<FdState>(native, kind);
}

[[nodiscard]] inline pal::NativeHandle fd_native(
    const std::shared_ptr<FdState>& state) noexcept {
    return state ? state->native() : pal::invalid_handle;
}

inline void fd_close(const std::shared_ptr<FdState>& state) noexcept {
    if (state) state->close();
}

/// One operation, with no intermediary task/frame or per-submit allocation.
/// Both socket and native pipe requests use the existing driver's retirement
/// protocol; no changes to the networking or regular-file hot paths are needed.
class FdOperation final {
public:
    FdOperation(std::shared_ptr<FdState> state, bool read, void* buffer,
                std::size_t size) noexcept
        : state_(std::move(state)), buffer_(buffer), size_(size), read_(read) {
        cancellation_.ctx = this;
        cancellation_.fn = [](muxio::detail::CancellationNode* node) noexcept {
            auto* self = static_cast<FdOperation*>(node->ctx);
            std::lock_guard lock{self->state_->mutex_};
            self->cancelled_.store(true, std::memory_order_relaxed);
            if (self->submitted_ && !self->pending_.request.done.load(std::memory_order_acquire))
                self->pending_.events->driver().cancel(&self->pending_.request);
            // The target CQE supplies the only wake. No early readiness wake.
        };
    }
    FdOperation(const FdOperation&) = delete;
    FdOperation& operator=(const FdOperation&) = delete;
    ~FdOperation() { release(); }

    [[nodiscard]] bool await_ready() const noexcept { return false; }

    template <SocketPromise Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        control_ = &h.promise().control();
        waker_ = h.promise().waker();
        if (control_->cancellation_pending()) {
            sync_result_ = fail(std::errc::operation_canceled);
            return defer_ready();
        }
        if (!state_) {
            sync_result_ = fail(std::errc::bad_file_descriptor);
            return defer_ready();
        }
        auto& events = h.promise().runtime()->events();
        std::lock_guard lock{state_->mutex_};
        const auto native = state_->native();
        if (!pal::valid_handle(native, state_->kind_)) {
            sync_result_ = fail(std::errc::bad_file_descriptor);
            return defer_ready();
        }
        if (state_->support_error_) {
            sync_result_ = fail(state_->support_error_);
            return defer_ready();
        }
        if (size_ > static_cast<std::size_t>(INT_MAX)) {
            sync_result_ = fail(std::errc::message_size);
            return defer_ready();
        }
        auto& driver = events.driver();
        if (auto admitted = driver.admission(); !admitted) {
            sync_result_ = fail(admitted.error());
            return defer_ready();
        }
        if (state_->binding_ && state_->binding_ != events.borrowed_lifetime()) {
            sync_result_ = fail(std::errc::operation_not_permitted);
            return defer_ready();
        }
        if (!state_->binding_) {
            if (auto associated = driver.associate(native); !associated) {
                sync_result_ = fail(associated.error());
                return defer_ready();
            }
            state_->binding_ = events.borrowed_lifetime();
        }
        if (!h.promise().cancellation_root().arm(cancellation_)) {
            sync_result_ = fail(std::errc::operation_canceled);
            return defer_ready();
        }
        auto& request = pending_.request;
        // Byte-stream handles have no regular-file offset semantics.
        std::memset(&request.overlapped, 0, sizeof(request.overlapped));
        const bool socket = state_->kind_ == pal::HandleKind::socket;
        request.file = socket ? nullptr : native;
        request.socket = socket ? pal::to_socket(native) : pal::invalid_socket;
        request.waker = waker_;
        request.done.store(false, std::memory_order_relaxed);
        pending_.events = &events;
        if (auto registered = driver.register_request(&request); !registered) {
            sync_result_ = fail(registered.error());
            return defer_ready();
        }
        DWORD bytes = 0;
        int error = 0;
        if (socket) {
            WSABUF buffer{static_cast<ULONG>(size_), static_cast<char*>(buffer_)};
            DWORD flags = 0;
            const int result = read_
                ? ::WSARecv(request.socket, &buffer, 1, &bytes, &flags, &request.overlapped, nullptr)
                : ::WSASend(request.socket, &buffer, 1, &bytes, 0, &request.overlapped, nullptr);
            error = result == 0 ? 0 : ::WSAGetLastError();
            submitted_ = result == 0 || error == WSA_IO_PENDING;
        } else {
            const BOOL result = read_
                ? ::ReadFile(native, buffer_, static_cast<DWORD>(size_), &bytes, &request.overlapped)
                : ::WriteFile(native, buffer_, static_cast<DWORD>(size_), &bytes, &request.overlapped);
            error = result != FALSE ? 0 : static_cast<int>(::GetLastError());
            submitted_ = result != FALSE || error == ERROR_IO_PENDING;
        }
        driver.finish_submission(&request, submitted_);
        if (!submitted_) {
            sync_result_ = result_for(-error);
            return defer_ready();
        }
        pending_.next = state_->pending_;
        state_->pending_ = &pending_;
#if MUXIO_DIAGNOSTICS
        control_->diagnostics.update_wait(read_ ? diagnostics::WaitKind::read : diagnostics::WaitKind::write,
                                          pal::handle_bits(native));
        waiting_ = true;
#endif
        return true;
    }

    [[nodiscard]] expected<std::size_t, error_code> await_resume() noexcept {
        expected<std::size_t, error_code> result = std::move(sync_result_);
        if (submitted_) {
            // A task may run just before complete() publishes done, which is
            // deliberately AFTER its copied waker's last TaskControl access.
            FdState::retire(pending_);
            result = result_for(pending_.request.result);
        } else if (cancelled_.load(std::memory_order_relaxed) ||
                   (control_ && control_->cancellation_pending())) {
            result = fail(std::errc::operation_canceled);
        }
        release();
        return result;
    }

private:
    bool defer_ready() noexcept {
        if (muxio::detail::poll_budget_consume()) return false;
        waker_.wake();
        return true;
    }

    [[nodiscard]] expected<std::size_t, error_code> result_for(int result) const noexcept {
        if (result >= 0) return static_cast<std::size_t>(result);
        const int error = -result;
        if (error == ERROR_OPERATION_ABORTED) return fail(std::errc::operation_canceled);
        if (state_->kind_ == pal::HandleKind::socket) return fail(pal::wsa_error(error));
        if (read_ && (error == ERROR_HANDLE_EOF || error == ERROR_BROKEN_PIPE ||
                      error == ERROR_PIPE_NOT_CONNECTED)) return std::size_t{0};
        return fail(error_code{error, std::system_category()});
    }

    void release() noexcept {
        // Stored awaiters can outlive TaskControl and Runtime. The whole cleanup
        // is one-shot, including CancellationNode::disarm's retained owner.
        if (std::exchange(released_, true)) return;
        (void)cancellation_.disarm();
        if (submitted_) {
            std::lock_guard lock{state_->mutex_};
            if (!pending_.request.done.load(std::memory_order_acquire)) {
                pending_.events->driver().cancel(&pending_.request);
                FdState::retire(pending_);
            }
            auto** link = &state_->pending_;
            while (*link && *link != &pending_) link = &(*link)->next;
            if (*link == &pending_) *link = pending_.next;
            submitted_ = false;
        }
#if MUXIO_DIAGNOSTICS
        if (waiting_) control_->diagnostics.update_wait(diagnostics::WaitKind::none, 0);
#endif
        control_ = nullptr;
    }

    std::shared_ptr<FdState> state_;
    FdPending pending_{};
    muxio::detail::CancellationNode cancellation_{};
    muxio::detail::TaskControl* control_ = nullptr;
    Waker waker_{};
    expected<std::size_t, error_code> sync_result_ = fail(std::errc::operation_in_progress);
    void* buffer_;
    std::size_t size_;
    std::atomic<bool> cancelled_{false};
    bool read_;
    bool submitted_ = false;
    bool released_ = false;
#if MUXIO_DIAGNOSTICS
    bool waiting_ = false;
#endif
};

[[nodiscard]] inline auto fd_read(const std::shared_ptr<FdState>& state,
                                  void* buffer, std::size_t size) noexcept {
    return FdOperation{state, true, buffer, size};
}

[[nodiscard]] inline auto fd_write(const std::shared_ptr<FdState>& state,
                                   const void* buffer, std::size_t size) noexcept {
    return FdOperation{state, false, const_cast<void*>(buffer), size};
}

[[nodiscard]] inline auto fd_readable(std::shared_ptr<FdState> state) noexcept
    -> task<expected<std::size_t, error_code>> {
    if (!state) co_return fail(std::errc::bad_file_descriptor);
    error_code error;
    // Creation/copying of the borrowed watch awaiter is serialized with close.
    // Once obtained it may safely race reset; FdWatch owns that retirement fence.
    auto wait = [&] {
        std::lock_guard lock{state->mutex_};
        const auto native = state->native();
        if (!pal::valid_handle(native, state->kind_)) error = std::make_error_code(std::errc::bad_file_descriptor);
        else if (state->support_error_) error = state->support_error_;
        else if (state->kind_ != pal::HandleKind::socket)
            error = std::make_error_code(std::errc::operation_not_supported);
        else if (!state->readable_watch_.valid())
            state->readable_watch_ = FdWatch{native, Interest::readable, pal::HandleKind::socket};
        return state->readable_watch_.wait(Interest::readable);
    }();
    if (error) co_return fail(error);
    auto ready = co_await wait;
    if (!ready) co_return fail(ready.error());
    co_return std::size_t{0};
}

} // namespace muxio::io::detail

#endif
