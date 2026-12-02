#pragma once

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

/// One overlapped operation. `OVERLAPPED` is the first member so the
/// completion port can recover the request with a pointer cast; the rest of
/// the node lives in the awaiting coroutine frame.
struct IocpRequest {
    OVERLAPPED overlapped{};
    std::atomic<bool> done{false};
    int result = -1;
    Waker waker{};
    SOCKET socket = INVALID_SOCKET;
    /// Non-null for regular-file completions, which use the Win32 result and
    /// cancellation APIs instead of their Winsock counterparts.
    HANDLE file = nullptr;
};

/// Windows completion driver. Sockets are associated with one port for their
/// lifetime; every operation posts an OVERLAPPED completion with no readiness
/// registration and no per-wait polling.
class IocpDriver {
public:
    IocpDriver() noexcept = default;
    IocpDriver(const IocpDriver&) = delete;
    IocpDriver& operator=(const IocpDriver&) = delete;
    ~IocpDriver() { detach_all(); }

    [[nodiscard]] auto open() noexcept -> status<error_code> {
        if (port_ != nullptr) {
            return {};
        }
        port_ = ::CreateIoCompletionPort(INVALID_HANDLE_VALUE, nullptr, 0, 0);
        if (port_ == nullptr) {
            return fail(std::error_code{static_cast<int>(::GetLastError()),
                                        std::system_category()});
        }
        stopped_.store(false, std::memory_order_release);
        return {};
    }

    [[nodiscard]] bool valid() const noexcept { return port_ != nullptr; }
    [[nodiscard]] bool stopped() const noexcept {
        return stopped_.load(std::memory_order_acquire);
    }

    /// Associate a socket with the port. Repeated calls are harmless; the
    /// socket state still guards the setup path so steady-state I/O never
    /// enters this function.
    [[nodiscard]] auto associate(SOCKET socket) noexcept -> status<error_code> {
        return associate(reinterpret_cast<HANDLE>(socket));
    }

    /// Associate a file or pipe handle with the port. The file state guards
    /// the one-time setup, so the steady-state path never repeats this call.
    [[nodiscard]] auto associate(HANDLE handle) noexcept -> status<error_code> {
        if (port_ == nullptr) {
            return fail(std::errc::bad_file_descriptor);
        }
        if (::CreateIoCompletionPort(handle, port_, 0, 0) == nullptr) {
            return fail(std::error_code{static_cast<int>(::GetLastError()),
                                        std::system_category()});
        }
        return {};
    }

    void notify() noexcept {
        if (port_ != nullptr) {
            ::PostQueuedCompletionStatus(port_, 0, wake_key, nullptr);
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
            return fail(std::error_code{static_cast<int>(error), std::system_category()});
        }
        for (ULONG i = 0; i < count; ++i) {
            if (entries[i].lpOverlapped == nullptr) {
                continue;
            }
            auto* request = reinterpret_cast<IocpRequest*>(entries[i].lpOverlapped);
            complete(request);
        }
        return {};
    }

    /// Cancel a pending overlapped operation. A completion always follows
    /// (normally WSA_OPERATION_ABORTED or ERROR_OPERATION_ABORTED), so the
    /// frame can still wait for `done` before releasing its buffer.
    void cancel(IocpRequest* request) noexcept {
        if (request == nullptr) {
            return;
        }
        const HANDLE handle =
            request->file != nullptr
                ? request->file
                : reinterpret_cast<HANDLE>(request->socket);
        if (handle != nullptr && handle != INVALID_HANDLE_VALUE) {
            (void)::CancelIoEx(handle, &request->overlapped);
        }
    }

    void detach_all() noexcept {
        lock();
        if (!stop_locked_) {
            stop_locked_ = true;
            stopped_.store(true, std::memory_order_release);
            if (port_ != nullptr) {
                ::CloseHandle(port_);
                port_ = nullptr;
            }
        }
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

    void complete(IocpRequest* request) noexcept {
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
        Waker waker = std::exchange(request->waker, Waker{});
        request->result = result;
        request->done.store(true, std::memory_order_release);
        waker.wake();
    }

    HANDLE port_ = nullptr;
    std::atomic_flag lock_ = ATOMIC_FLAG_INIT;
    std::atomic<bool> stopped_{false};
    bool stop_locked_ = false;
};

using backend_driver = IocpDriver;

} // namespace muxio
