#pragma once

// Test-only native primitives and public await-protocol observation. No runtime
// worker waits synchronously for a controller or for data from another task.
#include <muxio/muxio.hpp>
#include <muxio/pal/handle.hpp>

#include <atomic>
#include <chrono>
#include <coroutine>
#include <cwchar>
#include <thread>
#include <utility>

#if !defined(_WIN32)
#  include <cerrno>
#  include <fcntl.h>
#  include <sys/socket.h>
#  include <unistd.h>
#endif

namespace handle_test {
namespace mx = muxio;
using Handle = mx::pal::NativeHandle;
using Kind = mx::pal::HandleKind;
inline constexpr auto arm_timeout = std::chrono::seconds{5};

inline bool handle_contract() noexcept {
    const auto zero = mx::pal::from_socket(static_cast<mx::pal::NativeSocket>(0));
    const auto invalid = mx::pal::from_socket(mx::pal::invalid_socket);
    return mx::pal::to_socket(zero) == static_cast<mx::pal::NativeSocket>(0) &&
           mx::pal::handle_bits(zero) == 0 &&
           mx::pal::valid_handle(zero, Kind::socket) &&
#if defined(_WIN32)
           !mx::pal::valid_handle(zero, Kind::native) &&
#else
           mx::pal::valid_handle(zero, Kind::native) &&
#endif
           !mx::pal::valid_handle(invalid, Kind::socket);
}

inline bool would_block() noexcept {
#if defined(_WIN32)
    return ::WSAGetLastError() == WSAEWOULDBLOCK;
#else
    return errno == EAGAIN || errno == EWOULDBLOCK;
#endif
}

inline auto read(Handle h, void* bytes, std::size_t size) noexcept {
#if defined(_WIN32)
    return ::recv(mx::pal::to_socket(h), static_cast<char*>(bytes), static_cast<int>(size), 0);
#else
    return ::read(h, bytes, size);
#endif
}
inline auto write(Handle h, const void* bytes, std::size_t size) noexcept {
#if defined(_WIN32)
    return ::send(mx::pal::to_socket(h), static_cast<const char*>(bytes), static_cast<int>(size), 0);
#else
    return ::write(h, bytes, size);
#endif
}
inline auto peekless_read(Handle h, void* bytes, std::size_t size) noexcept {
#if defined(_WIN32)
    return read(h, bytes, size); // Fixtures are nonblocking except prebuffered ownership tests.
#else
    return ::recv(h, bytes, size, MSG_DONTWAIT);
#endif
}
inline bool shutdown(Handle h) noexcept {
#if defined(_WIN32)
    return ::shutdown(mx::pal::to_socket(h), SD_BOTH) == 0;
#else
    return ::shutdown(h, SHUT_RDWR) == 0;
#endif
}

#if !defined(_WIN32)
inline int get_status_flags(int fd) noexcept {
    const int flags = ::fcntl(fd, F_GETFL, 0);
#if defined(__APPLE__)
    // XNU sets kernel-internal FWASWRITTEN (0x00010000) on the shared fileglob
    // in fp_writev (bsd/kern/sys_generic.c) after any non-empty write(2), and
    // F_GETFL returns OFLAGS(fg_flag) = fg_flag - 1, leaking that internal bit
    // to userspace. It is not an fcntl(F_SETFL) status flag; preserve all real
    // status flags (O_NONBLOCK, O_APPEND, O_ACCMODE, ...) in the comparison.
    if (flags >= 0) return flags & ~0x00010000;
#endif
    return flags;
}
#endif

struct Pair {
    Handle fd[2] = {mx::pal::invalid_handle, mx::pal::invalid_handle};
#if defined(_WIN32)
    static constexpr Kind kind = Kind::socket;
    DWORD descriptor_flags[2]{};
#else
    // Retain the original POSIX default-kind coverage, including real pipes.
    static constexpr Kind kind = Kind::native;
    int status_flags[2] = {-1, -1};
    int descriptor_flags[2] = {-1, -1};
#endif
    Pair() = default;
    Pair(const Pair&) = delete;
    Pair& operator=(const Pair&) = delete;
    ~Pair() { for (auto h : fd) if (mx::pal::valid_handle(h, kind)) mx::pal::close_handle(h, kind); }

    bool snapshot(bool nonblocking) noexcept {
#if defined(_WIN32)
        for (int i = 0; i != 2; ++i) {
            if (!mx::pal::valid_handle(fd[i], kind)) return false;
            u_long mode = nonblocking ? 1 : 0;
            if (::ioctlsocket(mx::pal::to_socket(fd[i]), FIONBIO, &mode) != 0 ||
                !::SetHandleInformation(fd[i], HANDLE_FLAG_INHERIT, 0) ||
                !::GetHandleInformation(fd[i], &descriptor_flags[i])) return false;
        }
#else
        for (int i = 0; i != 2; ++i) {
            const int flags = ::fcntl(fd[i], F_GETFL, 0);
            const int descriptor = ::fcntl(fd[i], F_GETFD, 0);
            if (flags < 0 || descriptor < 0 ||
                ::fcntl(fd[i], F_SETFD, descriptor | FD_CLOEXEC) < 0 ||
                (nonblocking && ::fcntl(fd[i], F_SETFL, flags | O_NONBLOCK) < 0)) return false;
            status_flags[i] = get_status_flags(fd[i]);
            if (status_flags[i] < 0) return false;
            descriptor_flags[i] = ::fcntl(fd[i], F_GETFD, 0);
        }
#endif
        return unchanged();
    }

    bool sockets(bool nonblocking = true) noexcept {
#if defined(_WIN32)
        if (!mx::pal::ensure_winsock()) return false;
        const SOCKET listener = ::WSASocketW(AF_INET, SOCK_STREAM, IPPROTO_TCP, nullptr, 0, WSA_FLAG_OVERLAPPED);
        if (listener == INVALID_SOCKET) return false;
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        int length = sizeof(address);
        bool ok = ::bind(listener, reinterpret_cast<sockaddr*>(&address), length) == 0 &&
                  ::listen(listener, 1) == 0 &&
                  ::getsockname(listener, reinterpret_cast<sockaddr*>(&address), &length) == 0;
        const SOCKET client = ok ? ::WSASocketW(AF_INET, SOCK_STREAM, IPPROTO_TCP, nullptr, 0, WSA_FLAG_OVERLAPPED) : INVALID_SOCKET;
        if (client != INVALID_SOCKET) fd[1] = mx::pal::from_socket(client);
        ok = ok && client != INVALID_SOCKET && ::connect(client, reinterpret_cast<sockaddr*>(&address), length) == 0;
        const SOCKET server = ok ? ::accept(listener, nullptr, nullptr) : INVALID_SOCKET;
        ::closesocket(listener);
        if (server == INVALID_SOCKET) return false;
        fd[0] = mx::pal::from_socket(server);
        const int yes = 1;
        for (auto h : fd) {
            if (::setsockopt(mx::pal::to_socket(h), IPPROTO_TCP, TCP_NODELAY,
                             reinterpret_cast<const char*>(&yes), sizeof(yes)) != 0) return false;
        }
        return snapshot(nonblocking);
#else
        return ::socketpair(AF_UNIX, SOCK_STREAM, 0, fd) == 0 && snapshot(nonblocking);
#endif
    }
#if !defined(_WIN32)
    bool pipe() noexcept { return ::pipe(fd) == 0 && snapshot(true); }
#endif
    bool unchanged() const noexcept {
        for (int i = 0; i != 2; ++i) {
#if defined(_WIN32)
            DWORD flags = 0;
            if (!mx::pal::valid_handle(fd[i], kind) || !::GetHandleInformation(fd[i], &flags) ||
                flags != descriptor_flags[i]) return false;
#else
            if (fd[i] < 0 || ::fcntl(fd[i], F_GETFD, 0) != descriptor_flags[i] ||
                get_status_flags(fd[i]) != status_flags[i]) return false;
#endif
        }
        // Windows has no F_GETFL equivalent; this deliberately does not claim
        // to query nonblocking mode. fd_watch's subscription test detects mode-
        // changing WSAEventSelect, and covers blocking sockets separately.
        return true;
    }
    void close_first() noexcept {
        const auto h = std::exchange(fd[0], mx::pal::invalid_handle);
        if (mx::pal::valid_handle(h, kind)) mx::pal::close_handle(h, kind);
    }
};

inline bool thread_wait_flag(const std::atomic<bool>& flag) noexcept {
    const auto deadline = std::chrono::steady_clock::now() + arm_timeout;
    while (!flag.load(std::memory_order_acquire)) {
        if (std::chrono::steady_clock::now() >= deadline) return false;
        std::this_thread::yield();
    }
    return true;
}
struct Observation { std::atomic<bool> suspended{false}; };

template <mx::Awaiter A>
struct Observed {
    A& operation;
    Observation& observation;
    bool await_ready() noexcept { return operation.await_ready(); }
    template <mx::PromiseWithWaker P>
    bool await_suspend(std::coroutine_handle<P> handle) noexcept {
        auto* signal = &observation.suspended;
        const bool suspended = operation.await_suspend(handle);
        signal->store(suspended, std::memory_order_release);
        return suspended;
    }
    auto await_resume() noexcept { return operation.await_resume(); }
};

template <mx::TaskValue T>
mx::task<bool> pending(mx::JoinHandle<T>& child, Observation& observation) {
    const auto deadline = std::chrono::steady_clock::now() + arm_timeout;
    while (!child.done() && std::chrono::steady_clock::now() < deadline) {
        const bool published = observation.suspended.load(std::memory_order_acquire);
        const auto flags = child.handle().promise().control().state.load(std::memory_order_acquire);
        constexpr auto active = mx::detail::TaskControl::running_bit | mx::detail::TaskControl::scheduled_bit;
        if (published && (flags & active) == 0) co_return true;
        if (!co_await mx::yield_now()) break;
    }
    co_return false;
}

template <mx::TaskValue T>
mx::task<bool> stays_pending(mx::JoinHandle<T>& child) {
    const auto deadline = std::chrono::steady_clock::now() + arm_timeout;
    int quiescent_turns = 0;
    while (quiescent_turns != 64 && std::chrono::steady_clock::now() < deadline) {
        if (child.done() || !co_await mx::yield_now()) co_return false;
        const auto flags = child.handle().promise().control().state.load(std::memory_order_acquire);
        constexpr auto active = mx::detail::TaskControl::running_bit | mx::detail::TaskControl::scheduled_bit;
        if ((flags & active) == 0) ++quiescent_turns;
    }
    co_return quiescent_turns == 64 && !child.done();
}

#if defined(_WIN32)
struct NativeGuard {
    HANDLE handle = nullptr;
    explicit NativeGuard(HANDLE h) noexcept : handle(h) {}
    NativeGuard(const NativeGuard&) = delete;
    NativeGuard& operator=(const NativeGuard&) = delete;
    ~NativeGuard() { if (mx::pal::valid_handle(handle)) ::CloseHandle(handle); }
};

// Cold fixture setup only: client opens before ConnectNamedPipe, so connection
// is already established (ERROR_PIPE_CONNECTED), never a blocking scheduler I/O.
struct NativePipe {
    HANDLE ends[2] = {INVALID_HANDLE_VALUE, INVALID_HANDLE_VALUE};
    NativePipe() = default;
    NativePipe(const NativePipe&) = delete;
    NativePipe& operator=(const NativePipe&) = delete;
    ~NativePipe() { for (auto h : ends) if (mx::pal::valid_handle(h)) ::CloseHandle(h); }
    bool open() noexcept {
        static std::atomic<unsigned> serial{0};
        wchar_t name[160]{};
        std::swprintf(name, 160, L"\\\\.\\pipe\\muxio-handle-test-%lu-%u", ::GetCurrentProcessId(), serial.fetch_add(1));
        ends[0] = ::CreateNamedPipeW(name, PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED,
            PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT, 1, 65536, 65536, 0, nullptr);
        if (!mx::pal::valid_handle(ends[0])) return false;
        ends[1] = ::CreateFileW(name, GENERIC_READ | GENERIC_WRITE, 0, nullptr, OPEN_EXISTING,
                              FILE_FLAG_OVERLAPPED, nullptr);
        if (!mx::pal::valid_handle(ends[1])) return false;
        OVERLAPPED connection{};
        const BOOL connected = ::ConnectNamedPipe(ends[0], &connection);
        return connected || ::GetLastError() == ERROR_PIPE_CONNECTED;
    }
    Handle take(int index) noexcept { return std::exchange(ends[index], INVALID_HANDLE_VALUE); }
};
#endif
} // namespace handle_test
