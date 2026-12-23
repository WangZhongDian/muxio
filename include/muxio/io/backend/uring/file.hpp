#pragma once

// io_uring-only backend. Editors and indexers may parse this header with the
// default epoll compile command; keep the body inert unless the completion
// backend is selected.
#if defined(__linux__) && \
    (defined(MUXIO_IO_BACKEND_URING) || defined(MUXIO_IO_URING))

#include <cstddef>
#include <cstdint>
#include <expected>
#include <string>
#include <system_error>
#include <thread>
#include <utility>

#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/io/backend/uring/driver.hpp>
#include <muxio/pal/fs.hpp>
#include <muxio/runtime/context.hpp>

namespace muxio::io::detail {

/// io_uring file operation. Mirrors the socket completion protocol: the
/// request node lives in the coroutine frame, and cancellation waits for the
/// kernel to stop referencing the buffer before the frame is released.
class UringFileOperation {
public:
    UringFileOperation() noexcept {
        cancellation_.ctx = this;
        cancellation_.fn = [](muxio::detail::CancellationNode* node) noexcept {
            auto* self = static_cast<UringFileOperation*>(node->ctx);
            self->cancelled_ = true;
            if (self->submitted_) {
                // The real target CQE is the only readiness publication. A
                // cancellation wake plus a later CQE wake could resume the
                // next unrelated await before its result is ready.
                (void)self->events_->driver().cancel(&self->request_);
            }
        };
    }

    UringFileOperation(const UringFileOperation&) = delete;
    UringFileOperation& operator=(const UringFileOperation&) = delete;
    ~UringFileOperation() { release(); }

    enum class Kind : std::uint8_t { open, read, write, sync };

    [[nodiscard]] bool await_ready() const noexcept { return false; }

    template <muxio::PromiseWithWaker Promise>
        requires muxio::PromiseWithCancellation<Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        runtime_ = h.promise().runtime();
        control_ = &h.promise().control();
        waker_ = h.promise().waker();
        events_ = &runtime_->events();
        if (auto admitted = events_->driver().admission(); !admitted) {
            result_ = fail(admitted.error());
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
        request_.waker = waker_;
        if (size_ > static_cast<std::size_t>(UINT32_MAX)) {
            result_ = fail(std::errc::message_size);
            return false;
        }
        auto submitted = events_->driver().submit(&request_, [this](io_uring_sqe& sqe) {
            switch (kind_) {
            case Kind::open:
                sqe.opcode = IORING_OP_OPENAT;
                sqe.fd = AT_FDCWD;
                sqe.addr = reinterpret_cast<std::uint64_t>(path_.c_str());
                sqe.open_flags = static_cast<std::uint32_t>(flags_);
                sqe.len = 0644;
                break;
            case Kind::read:
                sqe.opcode = IORING_OP_READ;
                sqe.fd = static_cast<__u32>(fd_);
                sqe.addr = reinterpret_cast<std::uint64_t>(buffer_);
                sqe.len = static_cast<std::uint32_t>(size_);
                sqe.off = offset_;
                break;
            case Kind::write:
                sqe.opcode = IORING_OP_WRITE;
                sqe.fd = static_cast<__u32>(fd_);
                sqe.addr = reinterpret_cast<std::uint64_t>(buffer_);
                sqe.len = static_cast<std::uint32_t>(size_);
                // offset_ == ~0ULL sets sqe.off = -1 (current file position);
                // on an O_APPEND descriptor the kernel appends atomically.
                sqe.off = offset_;
                break;
            case Kind::sync:
                sqe.opcode = IORING_OP_FSYNC;
                sqe.fd = static_cast<__u32>(fd_);
                break;
            }
        });
        if (!submitted) {
            result_ = fail(submitted.error());
            return false;
        }
        submitted_ = true;
#if MUXIO_DIAGNOSTICS
        diagnostics::WaitKind wait = diagnostics::WaitKind::none;
        switch (kind_) {
        case Kind::open: wait = diagnostics::WaitKind::file_open; break;
        case Kind::read: wait = diagnostics::WaitKind::file_read; break;
        case Kind::write: wait = diagnostics::WaitKind::file_write; break;
        case Kind::sync: wait = diagnostics::WaitKind::file_sync; break;
        }
        control_->diagnostics.update_wait(wait, static_cast<std::uintptr_t>(fd_));
#endif
        return true;
    }

    [[nodiscard]] auto await_resume() noexcept -> expected<std::size_t, error_code> {
        (void)cancellation_.disarm();
        if (cancelled_ || (control_ != nullptr && control_->cancellation_pending())) {
            return fail(std::errc::operation_canceled);
        }
        if (!submitted_) {
            claimed_ = true;
            return std::move(result_);
        }
        while (!request_.done.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        claimed_ = true;
        const int result = request_.result;
        request_.result = -EINPROGRESS;
        if (result < 0) {
            return fail(error_code{-result, std::generic_category()});
        }
        return static_cast<std::size_t>(result);
    }

    void configure_open(std::string path, int flags) noexcept {
        kind_ = Kind::open;
        path_ = std::move(path);
        fd_ = AT_FDCWD;
        flags_ = flags;
    }

    void configure_io(Kind kind, pal::NativeFile fd, std::uint64_t offset,
                      void* buffer, std::size_t size) noexcept {
        kind_ = kind;
        fd_ = fd;
        offset_ = offset;
        buffer_ = buffer;
        size_ = size;
    }

private:
    void release() noexcept {
        (void)cancellation_.disarm();
        if (!submitted_) {
            return;
        }
        submitted_ = false;
        if (events_ == nullptr || request_.done.load(std::memory_order_acquire)) {
            close_unclaimed_open();
            return;
        }
        auto& driver = events_->driver();
        (void)driver.cancel(&request_);
        const bool inline_reactor = !events_->background();
        while (!request_.done.load(std::memory_order_acquire)) {
            if (inline_reactor) {
                (void)events_->poll_inline();
            } else {
                std::this_thread::yield();
            }
        }
        close_unclaimed_open();
    }

    /// A cancelled open still installs a descriptor in the kernel. If the
    /// coroutine never observed the result, close it before the frame dies.
    void close_unclaimed_open() noexcept {
        if (kind_ == Kind::open && !claimed_ && request_.result >= 0) {
            pal::close_file(static_cast<pal::NativeFile>(request_.result));
            request_.result = -EINPROGRESS;
        }
    }

    muxio::io::uring::Request request_{};
    RuntimeContext* runtime_ = nullptr;
    EventLoop* events_ = nullptr;
    muxio::detail::TaskControl* control_ = nullptr;
    Waker waker_{};
    muxio::detail::CancellationNode cancellation_{};
    expected<std::size_t, error_code> result_ = fail(std::errc::operation_in_progress);
    Kind kind_ = Kind::read;
    pal::NativeFile fd_ = pal::invalid_file;
    std::uint64_t offset_ = 0;
    void* buffer_ = nullptr;
    std::size_t size_ = 0;
    int flags_ = 0;
    std::string path_;
    bool submitted_ = false;
    bool cancelled_ = false;
    bool claimed_ = false;
};

inline auto uring_file_open(std::string path, int flags) noexcept
    -> task<expected<pal::NativeFile, error_code>> {
    UringFileOperation operation;
    operation.configure_open(std::move(path), flags);
    auto result = co_await operation;
    if (!result) {
        co_return fail(result.error());
    }
    co_return static_cast<pal::NativeFile>(*result);
}

inline auto uring_file_read(pal::NativeFile fd, std::uint64_t offset, void* buffer,
                            std::size_t size) noexcept
    -> task<expected<std::size_t, error_code>> {
    UringFileOperation operation;
    operation.configure_io(UringFileOperation::Kind::read, fd, offset, buffer, size);
    co_return co_await operation;
}

inline auto uring_file_write(pal::NativeFile fd, std::uint64_t offset,
                             const void* buffer, std::size_t size) noexcept
    -> task<expected<std::size_t, error_code>> {
    UringFileOperation operation;
    operation.configure_io(UringFileOperation::Kind::write, fd, offset,
                           const_cast<void*>(buffer), size);
    co_return co_await operation;
}

inline auto uring_file_sync(pal::NativeFile fd) noexcept -> task<status<error_code>> {
    UringFileOperation operation;
    operation.configure_io(UringFileOperation::Kind::sync, fd, 0, nullptr, 0);
    auto result = co_await operation;
    if (!result) {
        co_return fail(result.error());
    }
    co_return status<error_code>{};
}

} // namespace muxio::io::detail

#endif // io_uring backend
