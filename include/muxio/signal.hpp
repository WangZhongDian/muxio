#pragma once

#include <array>
#include <atomic>
#include <cerrno>
#include <csignal>
#include <cstdint>
#include <expected>
#include <mutex>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#if defined(_WIN32)
#  include <windows.h>
#else
#  include <fcntl.h>
#  include <sys/types.h>
#  include <unistd.h>
#endif

#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/runtime/context.hpp>

namespace muxio::signal {

namespace detail {

constexpr int max_signal = 64;

[[nodiscard]] inline auto valid_signal(int signum) noexcept -> bool {
    return signum > 0 && signum < max_signal;
}

struct SignalWaiter {
    int signum = 0;
    Waker waker{};
    SignalWaiter* next = nullptr;
    bool linked = false;
};

class SignalHub {
public:
    static auto instance() noexcept -> SignalHub& {
        // The hub and its dispatcher live for the process lifetime. This
        // avoids a static-destruction order race with still-installed handlers.
        static SignalHub* hub = new SignalHub();
        return *hub;
    }

    [[nodiscard]] auto subscribe(int signum) noexcept -> status<error_code> {
        if (!valid_signal(signum)) {
            return fail(std::errc::invalid_argument);
        }
        std::lock_guard lock{mutex_};
        if (refcount_[static_cast<std::size_t>(signum)]++ == 0) {
            if (auto installed = install(signum); !installed) {
                --refcount_[static_cast<std::size_t>(signum)];
                return installed;
            }
        }
        return {};
    }

    void unsubscribe(int signum) noexcept {
        if (!valid_signal(signum)) {
            return;
        }
        std::lock_guard lock{mutex_};
        auto& count = refcount_[static_cast<std::size_t>(signum)];
        if (count == 0) {
            return;
        }
        if (--count == 0) {
            pending_[static_cast<std::size_t>(signum)] = false;
        }
    }

    /// Register a waiter. Returns false when a signal is already pending; the
    /// caller then resumes without suspending.
    [[nodiscard]] auto add_waiter(SignalWaiter& waiter) noexcept -> bool {
        std::lock_guard lock{mutex_};
        auto& pending = pending_[static_cast<std::size_t>(waiter.signum)];
        if (pending) {
            pending = false;
            return false;
        }
        waiter.next = waiters_;
        waiters_ = &waiter;
        waiter.linked = true;
        return true;
    }

    void remove_waiter(SignalWaiter& waiter) noexcept {
        std::lock_guard lock{mutex_};
        if (!waiter.linked) {
            return;
        }
        SignalWaiter** link = &waiters_;
        while (*link != nullptr && *link != &waiter) {
            link = &(*link)->next;
        }
        if (*link == &waiter) {
            *link = waiter.next;
        }
        waiter.next = nullptr;
        waiter.linked = false;
    }

    /// Wake every current waiter for one signal. Called from the dispatcher
    /// thread (POSIX) or the console-control thread (Windows), never from an
    /// async signal context on POSIX.
    void raise(int signum) noexcept {
        if (!valid_signal(signum)) {
            return;
        }
        std::vector<Waker> wakes;
        {
            std::lock_guard lock{mutex_};
            SignalWaiter** link = &waiters_;
            while (*link != nullptr) {
                SignalWaiter* waiter = *link;
                if (waiter->signum != signum) {
                    link = &waiter->next;
                    continue;
                }
                *link = waiter->next;
                waiter->next = nullptr;
                waiter->linked = false;
                wakes.push_back(std::exchange(waiter->waker, Waker{}));
            }
            // No consumer was listening: latch the signal for the next await
            // instead of dropping it.
            pending_[static_cast<std::size_t>(signum)] = wakes.empty();
        }
        for (const Waker& wake : wakes) {
            wake.wake();
        }
    }

private:
    SignalHub() noexcept {
#if !defined(_WIN32)
        if (::pipe(pipe_) == 0) {
            // The read side stays blocking so the dispatcher sleeps in
            // read(2); only the handler-side write must never block.
            const int write_flags = ::fcntl(pipe_[1], F_GETFL, 0);
            (void)::fcntl(pipe_[1], F_SETFL, write_flags | O_NONBLOCK);
            (void)::fcntl(pipe_[0], F_SETFD, FD_CLOEXEC);
            (void)::fcntl(pipe_[1], F_SETFD, FD_CLOEXEC);
            write_fd_.store(pipe_[1], std::memory_order_release);
            thread_ = std::thread{[this] { dispatch(); }};
        }
#else
        ::SetConsoleCtrlHandler(&SignalHub::console_handler, TRUE);
#endif
    }

    SignalHub(const SignalHub&) = delete;
    SignalHub& operator=(const SignalHub&) = delete;

    [[nodiscard]] auto install(int signum) noexcept -> status<error_code> {
#if defined(_WIN32)
        if (signum != SIGINT
#  if defined(SIGBREAK)
            && signum != SIGBREAK
#  endif
        ) {
            return fail(std::errc::operation_not_supported);
        }
        return {};
#else
        struct sigaction action {};
        action.sa_handler = &SignalHub::handle;
        sigemptyset(&action.sa_mask);
        action.sa_flags = SA_RESTART;
        if (::sigaction(signum, &action, nullptr) != 0) {
            return fail(error_code{errno, std::generic_category()});
        }
        return {};
#endif
    }

#if !defined(_WIN32)
    static void handle(int signum) noexcept {
        const int fd = write_fd_.load(std::memory_order_acquire);
        if (fd >= 0) {
            const ssize_t ignored = ::write(fd, &signum, sizeof(signum));
            (void)ignored;
        }
    }

    void dispatch() noexcept {
        for (;;) {
            int signum = 0;
            const ssize_t n = ::read(pipe_[0], &signum, sizeof(signum));
            if (n == static_cast<ssize_t>(sizeof(signum))) {
                raise(signum);
                continue;
            }
            if (n < 0 && errno == EINTR) {
                continue;
            }
            if (n == 0) {
                return;
            }
        }
    }
#else
    static BOOL WINAPI console_handler(DWORD type) {
        if (type == CTRL_C_EVENT) {
            instance().raise(SIGINT);
            return TRUE;
        }
#  if defined(SIGBREAK)
        if (type == CTRL_BREAK_EVENT) {
            instance().raise(SIGBREAK);
            return TRUE;
        }
#  endif
        return FALSE;
    }
#endif

    std::mutex mutex_{};
    std::array<std::uint32_t, max_signal> refcount_{};
    std::array<bool, max_signal> pending_{};
    SignalWaiter* waiters_ = nullptr;
#if !defined(_WIN32)
    int pipe_[2] = {-1, -1};
    static inline std::atomic<int> write_fd_{-1};
    std::thread thread_{};
#endif
};

class SignalAwaiter {
public:
    explicit SignalAwaiter(int signum) noexcept
        : hub_(SignalHub::instance()), signum_(signum) {
        waiter_.signum = signum;
        cancellation_.ctx = this;
        cancellation_.fn = [](muxio::detail::CancellationNode* node) noexcept {
            auto* self = static_cast<SignalAwaiter*>(node->ctx);
            const Waker wake = self->waker_;
            self->cancelled_ = true;
            self->hub_.remove_waiter(self->waiter_);
            wake.wake();
        };
    }

    SignalAwaiter(const SignalAwaiter&) = delete;
    SignalAwaiter& operator=(const SignalAwaiter&) = delete;

    ~SignalAwaiter() {
        (void)cancellation_.disarm();
        hub_.remove_waiter(waiter_);
    }

    [[nodiscard]] bool await_ready() const noexcept { return false; }

    template <muxio::PromiseWithWaker Promise>
        requires muxio::PromiseWithCancellation<Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        control_ = &h.promise().control();
        waker_ = h.promise().waker();
        if (control_->cancellation_pending()) {
            cancelled_ = true;
            return false;
        }
        if (!h.promise().cancellation_root().arm(cancellation_)) {
            cancelled_ = true;
            return false;
        }
        waiter_.waker = waker_;
        return hub_.add_waiter(waiter_);
    }

    [[nodiscard]] auto await_resume() noexcept -> expected<int, error_code> {
        (void)cancellation_.disarm();
        if (cancelled_ || (control_ != nullptr && control_->cancellation_pending())) {
            return fail(std::errc::operation_canceled);
        }
        return signum_;
    }

private:
    SignalHub& hub_;
    int signum_ = 0;
    SignalWaiter waiter_{};
    muxio::detail::TaskControl* control_ = nullptr;
    Waker waker_{};
    muxio::detail::CancellationNode cancellation_{};
    bool cancelled_ = false;
};

} // namespace detail

/// A per-signal subscription. Multiple signals are coalesced when the consumer
/// has not awaited them yet, matching signal semantics.
class SignalStream {
public:
    SignalStream() noexcept = default;

    explicit SignalStream(int signum) noexcept : signum_(signum) {}

    SignalStream(SignalStream&& other) noexcept
        : signum_(std::exchange(other.signum_, -1)) {}
    SignalStream& operator=(SignalStream&& other) noexcept {
        if (this != &other) {
            close();
            signum_ = std::exchange(other.signum_, -1);
        }
        return *this;
    }
    SignalStream(const SignalStream&) = delete;
    SignalStream& operator=(const SignalStream&) = delete;

    ~SignalStream() { close(); }

    [[nodiscard]] static auto subscribe(int signum)
        -> expected<SignalStream, error_code> {
        auto& hub = detail::SignalHub::instance();
        if (auto subscribed = hub.subscribe(signum); !subscribed) {
            return fail(subscribed.error());
        }
        return SignalStream{signum};
    }

    [[nodiscard]] bool valid() const noexcept { return signum_ > 0; }
    [[nodiscard]] int signum() const noexcept { return signum_; }

    [[nodiscard]] auto next() -> task<expected<int, error_code>> {
        if (signum_ <= 0) {
            co_return fail(std::errc::bad_file_descriptor);
        }
        co_return co_await detail::SignalAwaiter{signum_};
    }

private:
    void close() noexcept {
        if (signum_ > 0) {
            detail::SignalHub::instance().unsubscribe(signum_);
            signum_ = -1;
        }
    }

    int signum_ = -1;
};

/// Wait for the first SIGINT. On Windows this is CTRL_C_EVENT.
[[nodiscard]] inline auto ctrl_c() -> task<status<error_code>> {
    auto stream = SignalStream::subscribe(SIGINT);
    if (!stream) {
        co_return fail(stream.error());
    }
    auto signum = co_await stream->next();
    if (!signum) {
        co_return fail(signum.error());
    }
    co_return status<error_code>{};
}

} // namespace muxio::signal
