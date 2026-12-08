#pragma once

// Windows-only completion backend. Editors and indexers may parse this header
// with a non-Windows compile command; keep the body inert there instead of
// diagnosing Windows APIs against the selected POSIX driver.
#if defined(_WIN32)

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <system_error>
#include <thread>
#include <utility>

#include <muxio/core/error.hpp>
#include <muxio/core/waker.hpp>
#include <muxio/pal/socket.hpp>

namespace muxio {

/// OVERLAPPED must remain first. The intrusive links are protected by the
/// driver's submission lock; only completion-port retirement publishes done.
struct IocpRequest {
    OVERLAPPED overlapped{};
    std::atomic<bool> done{false};
    int result = -1;
    Waker waker{};
    SOCKET socket = INVALID_SOCKET;
    HANDLE file = nullptr;
    IocpRequest* previous = nullptr;
    IocpRequest* next = nullptr;
    bool active = false;
};

class IocpDriver {
public:
    IocpDriver() noexcept = default;
    IocpDriver(const IocpDriver&) = delete;
    IocpDriver& operator=(const IocpDriver&) = delete;
    ~IocpDriver() { detach_all(); }

    [[nodiscard]] auto open() noexcept -> status<error_code> {
        lock();
        if (failure_) {
            const auto error = failure_;
            unlock();
            return fail(error);
        }
        if (port_ == nullptr) {
            port_ = ::CreateIoCompletionPort(INVALID_HANDLE_VALUE, nullptr, 0, 0);
            if (port_ == nullptr) {
                const error_code error{static_cast<int>(::GetLastError()),
                                       std::system_category()};
                unlock();
                return fail(error);
            }
        }
        stop_locked_ = false;
        stopped_.store(false, std::memory_order_release);
        unlock();
        return {};
    }

    [[nodiscard]] bool valid() const noexcept { return port_ != nullptr; }
    [[nodiscard]] bool stopped() const noexcept {
        return stopped_.load(std::memory_order_acquire);
    }

    [[nodiscard]] auto admission() noexcept -> status<error_code> {
        lock();
        const auto error = admission_error_locked();
        unlock();
        return error ? status<error_code>{fail(error)} : status<error_code>{};
    }

    [[nodiscard]] auto associate(SOCKET socket) noexcept -> status<error_code> {
        return associate(reinterpret_cast<HANDLE>(socket));
    }

    [[nodiscard]] auto associate(HANDLE handle) noexcept -> status<error_code> {
        lock();
        if (const auto error = admission_error_locked(); error) {
            unlock();
            return fail(error);
        }
        if (::CreateIoCompletionPort(handle, port_, 0, 0) == nullptr) {
            const error_code error{static_cast<int>(::GetLastError()),
                                   std::system_category()};
            unlock();
            return fail(error);
        }
        unlock();
        return {};
    }

    /// On success, retains the lock until finish_submission(). Keeping the
    /// actual overlapped API invocation inside this interval prevents fail_all
    /// from cancelling before submission and missing a shielded operation.
    [[nodiscard]] auto register_request(IocpRequest* request) noexcept -> status<error_code> {
        lock();
        if (const auto error = admission_error_locked(); error) {
            unlock();
            return fail(error);
        }
        if (request == nullptr) {
            unlock();
            return fail(std::errc::invalid_argument);
        }
        if (request->active) {
            detail::fatal("IOCP request submitted twice before retirement");
        }
        request->previous = nullptr;
        request->next = active_;
        if (active_ != nullptr) {
            active_->previous = request;
        }
        active_ = request;
        request->active = true;
        return {};
    }

    /// completion_queued is true for synchronous success as well as IO_PENDING:
    /// neither uses FILE_SKIP_COMPLETION_PORT_ON_SUCCESS. Immediate API errors
    /// with no completion must unlink before the awaiter can release its frame.
    void finish_submission(IocpRequest* request, bool completion_queued) noexcept {
        if (!completion_queued) {
            unlink_locked(request);
        }
        unlock();
    }

    void notify() noexcept {
        if (port_ != nullptr) {
            (void)::PostQueuedCompletionStatus(port_, 0, wake_key, nullptr);
        }
    }

    [[nodiscard]] auto wait(int timeout_ms) noexcept -> status<error_code> {
        if (port_ == nullptr) {
            if (timeout_ms > 0) {
                ::Sleep(static_cast<DWORD>(timeout_ms));
            }
            return {};
        }
        OVERLAPPED_ENTRY entries[64]{};
        ULONG count = 0;
        const DWORD timeout = timeout_ms < 0 ? INFINITE : static_cast<DWORD>(timeout_ms);
        if (!::GetQueuedCompletionStatusEx(port_, entries, 64, &count, timeout, FALSE)) {
            const DWORD error = ::GetLastError();
            if (error == WAIT_TIMEOUT) {
                return {};
            }
            lock();
            if (active_ != nullptr) {
                detail::fatal("IOCP transport failed with unretired request buffers");
            }
            unlock();
            return fail(error_code{static_cast<int>(error), std::system_category()});
        }
        for (ULONG i = 0; i < count; ++i) {
            if (entries[i].lpOverlapped != nullptr) {
                complete(reinterpret_cast<IocpRequest*>(entries[i].lpOverlapped));
            }
        }
        return {};
    }

    /// Only the target's completion packet permits reclaiming its OVERLAPPED.
    void cancel(IocpRequest* request) noexcept {
        if (request == nullptr) {
            return;
        }
        lock();
        if (request->active) {
            cancel_locked(request);
        }
        unlock();
    }

    void fail_all(error_code error) noexcept {
        lock();
        if (!failure_) {
            failure_ = error ? error : std::make_error_code(std::errc::io_error);
            cancel_all_locked();
        }
        unlock();
        notify();
    }

    /// The EventLoop has joined its reactor before teardown. Drain cancelled
    /// OVERLAPPEDs here rather than closing the port and inventing completions.
    void detach_all() noexcept {
        lock();
        stop_locked_ = true;
        cancel_all_locked();
        while (active_ != nullptr) {
            unlock();
            (void)wait(-1);
            lock();
        }
        if (port_ != nullptr) {
            ::CloseHandle(port_);
            port_ = nullptr;
        }
        stopped_.store(true, std::memory_order_release);
        unlock();
    }

private:
    static constexpr ULONG_PTR wake_key = 0x4D5558494FULL;

    void lock() noexcept {
        while (lock_.test_and_set(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }
    void unlock() noexcept { lock_.clear(std::memory_order_release); }

    [[nodiscard]] auto admission_error_locked() const noexcept -> error_code {
        if (failure_) {
            return failure_;
        }
        if (stop_locked_ || stopped() || port_ == nullptr) {
            return std::make_error_code(std::errc::bad_file_descriptor);
        }
        return {};
    }

    void cancel_locked(IocpRequest* request) noexcept {
        const HANDLE handle = request->file != nullptr
                                  ? request->file
                                  : reinterpret_cast<HANDLE>(request->socket);
        if (::CancelIoEx(handle, &request->overlapped) == FALSE) {
            const DWORD error = ::GetLastError();
            // Already completed, or handle closure cancelled the I/O. The real
            // packet must still be dequeued; neither result fabricates done.
            if (error != ERROR_NOT_FOUND && error != ERROR_INVALID_HANDLE) {
                detail::fatal("IOCP cannot cancel an active request");
            }
        }
    }

    void cancel_all_locked() noexcept {
        for (auto* request = active_; request != nullptr; request = request->next) {
            cancel_locked(request);
        }
    }

    void unlink_locked(IocpRequest* request) noexcept {
        if (!request->active) {
            detail::fatal("IOCP retired an inactive request");
        }
        if (request->previous != nullptr) {
            request->previous->next = request->next;
        } else {
            active_ = request->next;
        }
        if (request->next != nullptr) {
            request->next->previous = request->previous;
        }
        request->previous = nullptr;
        request->next = nullptr;
        request->active = false;
    }

    void complete(IocpRequest* request) noexcept {
        lock();
        DWORD bytes = 0;
        int result;
        if (request->file != nullptr) {
            if (::GetOverlappedResult(request->file, &request->overlapped, &bytes,
                                      FALSE) != FALSE) {
                result = static_cast<int>(bytes);
            } else {
                result = -static_cast<int>(::GetLastError());
            }
        } else {
            DWORD flags = 0;
            if (::WSAGetOverlappedResult(request->socket, &request->overlapped,
                                         &bytes, FALSE, &flags) != FALSE) {
                result = static_cast<int>(bytes);
            } else {
                result = -::WSAGetLastError();
            }
        }
        unlink_locked(request);
        Waker waker = std::exchange(request->waker, Waker{});
        request->result = result;
        unlock();
        // Cancellation may have resumed the task already. The copied waker is
        // not a retain: done must fence the wake's TaskControl access too.
        waker.wake();
        request->done.store(true, std::memory_order_release);
        // No frame access after publishing done.
    }

    HANDLE port_ = nullptr;
    std::atomic_flag lock_ = ATOMIC_FLAG_INIT;
    std::atomic<bool> stopped_{false};
    IocpRequest* active_ = nullptr;
    error_code failure_{};
    bool stop_locked_ = false;
};

using backend_driver = IocpDriver;

} // namespace muxio

#endif // defined(_WIN32)
