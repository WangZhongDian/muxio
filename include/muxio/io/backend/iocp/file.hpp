#pragma once

// Windows-only completion backend. Editors and indexers may parse this header
// with a non-Windows compile command; keep the body inert there instead of
// diagnosing Windows APIs against the selected POSIX driver.
#if defined(_WIN32)

#include <climits>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <expected>
#include <memory>
#include <mutex>
#include <system_error>
#include <thread>
#include <utility>

#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/io/backend/iocp/driver.hpp>
#include <muxio/pal/fs.hpp>
#include <muxio/runtime/context.hpp>

namespace muxio::io::detail {

/// One overlapped regular-file read or write. The request node lives in the
/// coroutine frame; completion retirement and its final wake both precede
/// publishing done. Cancellation waits for that fence so neither caller buffers
/// nor TaskControl can be released while a completion callback still uses them.
class IocpFileOperation {
public:
    enum class Kind : std::uint8_t { read, write };

    IocpFileOperation(std::shared_ptr<pal::FileState> state, Kind kind,
                      std::uint64_t offset, void* buffer, std::size_t size) noexcept
        : state_(std::move(state)), kind_(kind), offset_(offset), buffer_(buffer),
          size_(size) {
        cancellation_.ctx = this;
        cancellation_.fn = [](muxio::detail::CancellationNode* node) noexcept {
            auto* self = static_cast<IocpFileOperation*>(node->ctx);
            self->cancelled_ = true;
            if (self->submitted_) {
                // Kernel retirement supplies the sole readiness wake; an early
                // cancellation wake can leave the packet wake for a later wait.
                self->events_->driver().cancel(&self->request_);
            }
        };
    }

    IocpFileOperation(const IocpFileOperation&) = delete;
    IocpFileOperation& operator=(const IocpFileOperation&) = delete;
    ~IocpFileOperation() { release(); }

    [[nodiscard]] bool await_ready() const noexcept { return false; }

    template <muxio::PromiseWithWaker Promise>
        requires muxio::PromiseWithCancellation<Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        runtime_ = h.promise().runtime();
        control_ = &h.promise().control();
        waker_ = h.promise().waker();
        events_ = &runtime_->events();
        if (auto admitted = events_->driver().admission(); !admitted) {
            sync_result_ = fail(admitted.error());
            return false;
        }
        file_ = state_->native();
        if (file_ == pal::invalid_file) {
            sync_result_ = fail(std::errc::bad_file_descriptor);
            return false;
        }
        if (size_ > static_cast<std::size_t>(INT_MAX)) {
            sync_result_ = fail(std::errc::message_size);
            return false;
        }
        if (!state_->associated.load(std::memory_order_acquire)) {
            std::lock_guard lock{state_->setup_mutex};
            if (!state_->associated.load(std::memory_order_relaxed)) {
                if (auto associated = events_->driver().associate(file_);
                    !associated) {
                    sync_result_ = fail(associated.error());
                    return false;
                }
                state_->associated.store(true, std::memory_order_release);
            }
        }
        if (control_->cancellation_pending()) {
            cancelled_ = true;
            return false;
        }
        if (!h.promise().cancellation_root().arm(cancellation_)) {
            cancelled_ = true;
            return false;
        }
        std::memset(&request_.overlapped, 0, sizeof(request_.overlapped));
        // offset_ == ~0ULL sets both Offset and OffsetHigh to 0xFFFFFFFF,
        // WriteFile's documented end-of-file position for appending.
        request_.overlapped.Offset = static_cast<DWORD>(offset_);
        request_.overlapped.OffsetHigh = static_cast<DWORD>(offset_ >> 32);
        request_.socket = INVALID_SOCKET;
        request_.file = file_;
        request_.result = -1;
        request_.done.store(false, std::memory_order_relaxed);
        request_.waker = waker_;
        auto& driver = events_->driver();
        if (auto registered = driver.register_request(&request_); !registered) {
            sync_result_ = fail(registered.error());
            return false;
        }
        DWORD bytes = 0;
        const BOOL submitted =
            kind_ == Kind::read
                ? ::ReadFile(file_, buffer_, static_cast<DWORD>(size_), &bytes,
                             &request_.overlapped)
                : ::WriteFile(file_, buffer_, static_cast<DWORD>(size_), &bytes,
                              &request_.overlapped);
        const DWORD error = submitted != FALSE ? ERROR_SUCCESS : ::GetLastError();
        submitted_ = submitted != FALSE || error == ERROR_IO_PENDING;
        driver.finish_submission(&request_, submitted_);
        if (!submitted_) {
            sync_result_ = fail(pal::win32_error(error));
        }
#if MUXIO_DIAGNOSTICS
        if (submitted_) {
            control_->diagnostics.update_wait(
                kind_ == Kind::read ? diagnostics::WaitKind::file_read : diagnostics::WaitKind::file_write,
                reinterpret_cast<std::uintptr_t>(file_));
        }
#endif
        return submitted_;
    }

    [[nodiscard]] auto await_resume() noexcept -> expected<std::size_t, error_code> {
        (void)cancellation_.disarm();
        if (!submitted_) {
            if (cancelled_ ||
                (control_ != nullptr && control_->cancellation_pending())) {
                return fail(std::errc::operation_canceled);
            }
            return std::move(sync_result_);
        }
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

private:
    [[nodiscard]] auto take_completed_result() noexcept
        -> expected<std::size_t, error_code> {
        const int result = request_.result;
        request_.result = -1;
        if (result < 0) {
            if (cancelled_ && -result == ERROR_OPERATION_ABORTED) {
                return fail(std::errc::operation_canceled);
            }
            // Overlapped ReadFile reports end-of-file as ERROR_HANDLE_EOF,
            // while the POSIX-style contract used by fs::read expects a
            // successful zero-byte read.
            if (result == -static_cast<int>(ERROR_HANDLE_EOF)) {
                return std::size_t{0};
            }
            return fail(error_code{-result, std::system_category()});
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

    std::shared_ptr<pal::FileState> state_{};
    IocpRequest request_{};
    RuntimeContext* runtime_ = nullptr;
    EventLoop* events_ = nullptr;
    muxio::detail::TaskControl* control_ = nullptr;
    Waker waker_{};
    muxio::detail::CancellationNode cancellation_{};
    expected<std::size_t, error_code> sync_result_ = fail(std::errc::operation_in_progress);
    Kind kind_ = Kind::read;
    pal::NativeFile file_ = pal::invalid_file;
    std::uint64_t offset_ = 0;
    void* buffer_ = nullptr;
    std::size_t size_ = 0;
    bool submitted_ = false;
    bool cancelled_ = false;
};

inline auto iocp_file_read(std::shared_ptr<pal::FileState> state,
                           std::uint64_t offset, void* buffer,
                           std::size_t size) noexcept
    -> task<expected<std::size_t, error_code>> {
    IocpFileOperation operation{std::move(state), IocpFileOperation::Kind::read,
                                offset, buffer, size};
    co_return co_await operation;
}

inline auto iocp_file_write(std::shared_ptr<pal::FileState> state,
                            std::uint64_t offset, const void* buffer,
                            std::size_t size) noexcept
    -> task<expected<std::size_t, error_code>> {
    IocpFileOperation operation{std::move(state), IocpFileOperation::Kind::write,
                                offset, const_cast<void*>(buffer), size};
    co_return co_await operation;
}

} // namespace muxio::io::detail

#endif // defined(_WIN32)
