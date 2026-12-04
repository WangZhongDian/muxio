#pragma once

#if defined(_WIN32)
#  ifndef WIN32_LEAN_AND_MEAN
#    define WIN32_LEAN_AND_MEAN
#  endif
#  ifndef NOMINMAX
#    define NOMINMAX
#  endif
#  if !defined(_WIN32_WINNT)
#    define _WIN32_WINNT 0x0601
#  endif
#  include <winsock2.h>
#  include <windows.h>
#  include <process.h>
#else
#  include <pthread.h>
#endif

#if defined(MUXIO_TEST_FAULTS)
#  include <atomic>
#  include <cstddef>
#endif
#include <cerrno>
#include <new>
#include <utility>

#include <muxio/core/error.hpp>

namespace muxio::detail {

#if defined(MUXIO_TEST_FAULTS)
// Negative disables injection; zero fails the next start once. The atomic also
// permits tests to cover starts initiated by a different submitting thread.
inline std::atomic<std::ptrdiff_t> native_thread_start_failure_countdown{-1};

inline void fail_native_thread_start_after(std::ptrdiff_t successful_starts) noexcept {
    native_thread_start_failure_countdown.store(successful_starts,
                                                std::memory_order_relaxed);
}

[[nodiscard]] inline bool native_thread_start_should_fail() noexcept {
    auto remaining = native_thread_start_failure_countdown.load(std::memory_order_relaxed);
    while (remaining >= 0) {
        const auto next = remaining == 0 ? -1 : remaining - 1;
        if (native_thread_start_failure_countdown.compare_exchange_weak(
                remaining, next, std::memory_order_relaxed)) {
            return remaining == 0;
        }
    }
    return false;
}
#endif

/// Non-throwing, move-only OS thread ownership. Thread creation is a fallible
/// cold path; losing ownership of a joinable thread is an invariant violation.
class NativeThread {
public:
    NativeThread() noexcept = default;
    NativeThread(const NativeThread&) = delete;
    NativeThread& operator=(const NativeThread&) = delete;

    NativeThread(NativeThread&& other) noexcept
        : native_(std::exchange(other.native_, NativeHandle{})),
          joinable_(std::exchange(other.joinable_, false)) {}

    NativeThread& operator=(NativeThread&& other) noexcept {
        if (this != &other) {
            if (joinable_) {
                fatal("NativeThread move assignment would discard a joinable thread");
            }
            native_ = std::exchange(other.native_, NativeHandle{});
            joinable_ = std::exchange(other.joinable_, false);
        }
        return *this;
    }

    ~NativeThread() {
        if (joinable_) {
            fatal("NativeThread destroyed while joinable");
        }
    }

    [[nodiscard]] status<error_code> start(void (*fn)(void*) noexcept, void* arg) noexcept {
        if (joinable_) {
            fatal("NativeThread::start requires an empty thread");
        }
        return start_impl(fn, arg, false);
    }

    /// Start without join ownership. POSIX creates the thread detached rather
    /// than performing a second fallible operation after its callback can run.
    [[nodiscard]] static status<error_code> start_detached(
        void (*fn)(void*) noexcept, void* arg) noexcept {
        NativeThread thread;
        return thread.start_impl(fn, arg, true);
    }

    [[nodiscard]] bool joinable() const noexcept { return joinable_; }

    void join() noexcept {
        if (!joinable_) {
            fatal("NativeThread::join requires a joinable thread");
        }
#if defined(_WIN32)
        if (::GetThreadId(native_) == ::GetCurrentThreadId()) {
            fatal("NativeThread cannot join itself");
        }
        if (::WaitForSingleObject(native_, INFINITE) != WAIT_OBJECT_0) {
            fatal("NativeThread could not wait for its thread");
        }
        if (::CloseHandle(native_) == 0) {
            fatal("NativeThread could not close its thread handle");
        }
#else
        if (::pthread_join(native_, nullptr) != 0) {
            fatal("NativeThread could not join its thread");
        }
#endif
        native_ = NativeHandle{};
        joinable_ = false;
    }

    void detach() noexcept {
        if (!joinable_) {
            fatal("NativeThread::detach requires a joinable thread");
        }
#if defined(_WIN32)
        if (::CloseHandle(native_) == 0) {
            fatal("NativeThread could not detach its thread handle");
        }
#else
        if (::pthread_detach(native_) != 0) {
            fatal("NativeThread could not detach its thread");
        }
#endif
        native_ = NativeHandle{};
        joinable_ = false;
    }

private:
    struct LaunchPacket {
        void (*fn)(void*) noexcept;
        void* arg;
    };

    [[nodiscard]] status<error_code> start_impl(
        void (*fn)(void*) noexcept, void* arg, bool detached) noexcept {
        if (fn == nullptr) {
            return fail(std::errc::invalid_argument);
        }
#if defined(MUXIO_TEST_FAULTS)
        if (native_thread_start_should_fail()) {
            return fail(std::errc::resource_unavailable_try_again);
        }
#endif
        // The trampoline must not reference this: ownership may be moved or
        // detached before the new thread gets its first timeslice.
        auto* packet = new (std::nothrow) LaunchPacket{fn, arg};
        if (packet == nullptr) {
            fatal("NativeThread launch allocation failed");
        }
#if defined(_WIN32)
        const auto handle = ::_beginthreadex(nullptr, 0, &NativeThread::trampoline,
                                            packet, 0, nullptr);
        if (handle == 0) {
            const int error = errno;
            delete packet;
            return fail(error_code{error == 0 ? EAGAIN : error, std::generic_category()});
        }
        native_ = reinterpret_cast<HANDLE>(handle);
        if (detached) {
            if (::CloseHandle(native_) == 0) {
                fatal("NativeThread could not close its detached thread handle");
            }
            native_ = NativeHandle{};
        }
#else
        pthread_attr_t attributes;
        if (detached) {
            int error = ::pthread_attr_init(&attributes);
            if (error != 0) {
                delete packet;
                return fail(error_code{error, std::generic_category()});
            }
            error = ::pthread_attr_setdetachstate(&attributes, PTHREAD_CREATE_DETACHED);
            if (error != 0) {
                if (::pthread_attr_destroy(&attributes) != 0) {
                    fatal("NativeThread could not destroy its thread attributes");
                }
                delete packet;
                return fail(error_code{error, std::generic_category()});
            }
        }
        const int error = ::pthread_create(&native_, detached ? &attributes : nullptr,
                                           &NativeThread::trampoline, packet);
        if (detached && ::pthread_attr_destroy(&attributes) != 0) {
            fatal("NativeThread could not destroy its thread attributes");
        }
        if (error != 0) {
            delete packet;
            native_ = NativeHandle{};
            return fail(error_code{error, std::generic_category()});
        }
        if (detached) {
            native_ = NativeHandle{};
        }
#endif
        joinable_ = !detached;
        return {};
    }

    static void invoke(void* context) noexcept {
        auto* packet = static_cast<LaunchPacket*>(context);
        const LaunchPacket launch = *packet;
        delete packet;
        launch.fn(launch.arg);
    }

#if defined(_WIN32)
    using NativeHandle = HANDLE;

    static unsigned __stdcall trampoline(void* context) noexcept {
        invoke(context);
        return 0;
    }
#else
    using NativeHandle = pthread_t;

    static void* trampoline(void* context) noexcept {
        invoke(context);
        return nullptr;
    }
#endif

    NativeHandle native_{};
    bool joinable_ = false;
};

} // namespace muxio::detail
