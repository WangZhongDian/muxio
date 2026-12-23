#pragma once

#include <array>
#include <atomic>
#include <cerrno>
#include <csignal>
#include <cstdint>
#include <expected>
#include <memory>
#include <mutex>
#include <system_error>
#include <utility>
#include <vector>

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
#else
#  include <fcntl.h>
#  include <sys/types.h>
#  include <unistd.h>
#endif

#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/pal/thread.hpp>
#include <muxio/runtime/context.hpp>

namespace muxio::signal {

namespace detail {

constexpr int max_signal = 64;

[[nodiscard]] inline auto valid_signal(int signum) noexcept -> bool {
    return signum > 0 && signum < max_signal;
}

struct SignalSubscription;

/// One in-flight `next()` on a subscription. At most one waiter is registered
/// per subscription, matching the documented single-consumer contract.
struct SignalWaiter {
    SignalSubscription* subscription = nullptr;
    Waker waker{};
};

/// Per-subscription delivery state. Signals are process-wide, so delivery is a
/// broadcast: every subscription for the signal records one pending occurrence
/// and wakes its own waiter. The hub never hands one subscription's occurrence
/// to another one, and a latched occurrence survives only for that stream.
struct SignalSubscription {
    int signum = 0;
    bool pending = false;
    bool linked = false;
    SignalWaiter* waiter = nullptr;
    SignalSubscription* next = nullptr;
};

class SignalHub {
public:
    static auto instance() noexcept -> SignalHub& {
        // The hub and its dispatcher live for the process lifetime. This
        // avoids a static-destruction order race with still-installed handlers.
        static SignalHub* hub = new SignalHub();
        return *hub;
    }

    enum class ArmResult : std::uint8_t {
        ready,
        suspended,
        busy,
        closed,
    };

    /// Link one stream-owned subscription and install the handler on the first
    /// subscriber for the signal.
    [[nodiscard]] auto attach(SignalSubscription& subscription) noexcept
        -> status<error_code> {
        if (!valid_signal(subscription.signum)) {
            return fail(std::errc::invalid_argument);
        }
        std::lock_guard lock{mutex_};
        if (auto initialized = initialize(); !initialized) return initialized;
        auto& count = refcount_[static_cast<std::size_t>(subscription.signum)];
        if (count++ == 0) {
            if (auto installed = install(subscription.signum); !installed) {
                --count;
                return installed;
            }
        }
        subscription.next = subscriptions_;
        subscriptions_ = &subscription;
        subscription.linked = true;
        return {};
    }

    /// Unlink a subscription when its last owner (stream or awaiter) is gone.
    void detach(SignalSubscription& subscription) noexcept {
        if (!valid_signal(subscription.signum)) {
            return;
        }
        std::lock_guard lock{mutex_};
        SignalSubscription** link = &subscriptions_;
        while (*link != nullptr && *link != &subscription) {
            link = &(*link)->next;
        }
        if (*link == &subscription) {
            *link = subscription.next;
        }
        subscription.next = nullptr;
        subscription.linked = false;
        subscription.pending = false;
        subscription.waiter = nullptr;
        auto& count = refcount_[static_cast<std::size_t>(subscription.signum)];
        if (count > 0) {
            --count;
        }
    }

    /// Consume the subscription's latched occurrence or register its waiter.
    [[nodiscard]] auto arm(SignalWaiter& waiter) noexcept -> ArmResult {
        std::lock_guard lock{mutex_};
        auto* subscription = waiter.subscription;
        if (subscription == nullptr || !subscription->linked) {
            return ArmResult::closed;
        }
        if (subscription->pending) {
            subscription->pending = false;
            return ArmResult::ready;
        }
        if (subscription->waiter != nullptr) {
            return ArmResult::busy;
        }
        subscription->waiter = &waiter;
        return ArmResult::suspended;
    }

    void disarm(SignalWaiter& waiter) noexcept {
        std::lock_guard lock{mutex_};
        auto* subscription = waiter.subscription;
        if (subscription != nullptr && subscription->waiter == &waiter) {
            subscription->waiter = nullptr;
        }
    }

    /// Mark one occurrence on every subscription for `signum`, waking each
    /// registered waiter. Called from the dispatcher thread (POSIX) or the
    /// console-control thread (Windows), never from an async signal context on
    /// POSIX.
    void raise(int signum) noexcept {
        if (!valid_signal(signum)) {
            return;
        }
        std::vector<Waker> wakes;
        {
            std::lock_guard lock{mutex_};
            for (SignalSubscription* subscription = subscriptions_;
                 subscription != nullptr; subscription = subscription->next) {
                if (subscription->signum != signum) {
                    continue;
                }
                // A subscribed stream always has its own latched slot, even
                // when nobody is currently awaiting it.
                subscription->pending = true;
                if (subscription->waiter != nullptr) {
                    subscription->pending = false;
                    SignalWaiter* waiter = std::exchange(subscription->waiter, nullptr);
                    wakes.push_back(std::exchange(waiter->waker, Waker{}));
                }
            }
        }
        for (const Waker& wake : wakes) {
            wake.wake();
        }
    }

private:
    SignalHub() noexcept = default;

    [[nodiscard]] status<error_code> initialize() noexcept {
        if (initialized_) return {};
#if !defined(_WIN32)
        if (::pipe(pipe_) != 0) return fail(error_code{errno, std::generic_category()});
        {
            // The read side stays blocking so the dispatcher sleeps in
            // read(2); only the handler-side write must never block.
            const int write_flags = ::fcntl(pipe_[1], F_GETFL, 0);
            (void)::fcntl(pipe_[1], F_SETFL, write_flags | O_NONBLOCK);
            (void)::fcntl(pipe_[0], F_SETFD, FD_CLOEXEC);
            (void)::fcntl(pipe_[1], F_SETFD, FD_CLOEXEC);
            auto started = thread_.start([](void* self) noexcept {
                static_cast<SignalHub*>(self)->dispatch();
            }, this);
            if (!started) {
                ::close(std::exchange(pipe_[0], -1));
                ::close(std::exchange(pipe_[1], -1));
                return started;
            }
            write_fd_.store(pipe_[1], std::memory_order_release);
        }
#else
        if (!::SetConsoleCtrlHandler(&SignalHub::console_handler, TRUE)) {
            return fail(error_code{static_cast<int>(::GetLastError()), std::system_category()});
        }
#endif
        initialized_ = true;
        return {};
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
    SignalSubscription* subscriptions_ = nullptr;
    bool initialized_ = false;
#if !defined(_WIN32)
    int pipe_[2] = {-1, -1};
    static inline std::atomic<int> write_fd_{-1};
    muxio::detail::NativeThread thread_{};
#endif
};

class SignalAwaiter {
public:
    explicit SignalAwaiter(std::shared_ptr<SignalSubscription> subscription) noexcept
        : hub_(SignalHub::instance()), subscription_(std::move(subscription)) {
        waiter_.subscription = subscription_.get();
        cancellation_.ctx = this;
        cancellation_.fn = [](muxio::detail::CancellationNode* node) noexcept {
            auto* self = static_cast<SignalAwaiter*>(node->ctx);
            const Waker wake = self->waker_;
            self->cancelled_ = true;
            self->hub_.disarm(self->waiter_);
            wake.wake();
        };
    }

    SignalAwaiter(const SignalAwaiter&) = delete;
    SignalAwaiter& operator=(const SignalAwaiter&) = delete;

    ~SignalAwaiter() {
        (void)cancellation_.disarm();
        hub_.disarm(waiter_);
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
        switch (hub_.arm(waiter_)) {
        case SignalHub::ArmResult::ready:
            return false;
        case SignalHub::ArmResult::suspended:
            return true;
        case SignalHub::ArmResult::busy:
            busy_ = true;
            return false;
        case SignalHub::ArmResult::closed:
            closed_ = true;
            return false;
        }
        return false;
    }

    [[nodiscard]] auto await_resume() noexcept -> expected<int, error_code> {
        (void)cancellation_.disarm();
        hub_.disarm(waiter_);
        if (closed_) {
            return fail(std::errc::bad_file_descriptor);
        }
        if (busy_) {
            return fail(std::errc::operation_in_progress);
        }
        if (cancelled_ || (control_ != nullptr && control_->cancellation_pending())) {
            return fail(std::errc::operation_canceled);
        }
        return subscription_->signum;
    }

private:
    SignalHub& hub_;
    std::shared_ptr<SignalSubscription> subscription_;
    SignalWaiter waiter_{};
    muxio::detail::TaskControl* control_ = nullptr;
    Waker waker_{};
    muxio::detail::CancellationNode cancellation_{};
    bool cancelled_ = false;
    bool busy_ = false;
    bool closed_ = false;
};

} // namespace detail

/// A per-signal subscription. Delivery is process-wide broadcast, but each
/// stream owns its own latched slot: one stream's unconsumed occurrence cannot
/// be consumed by another stream. A stream supports one outstanding `next()` at
/// a time; multiple occurrences are coalesced per stream, matching signal
/// semantics.
class SignalStream {
public:
    SignalStream() noexcept = default;

    explicit SignalStream(std::shared_ptr<detail::SignalSubscription> subscription) noexcept
        : subscription_(std::move(subscription)) {}

    SignalStream(SignalStream&& other) noexcept
        : subscription_(std::move(other.subscription_)) {}
    SignalStream& operator=(SignalStream&& other) noexcept {
        if (this != &other) {
            subscription_ = std::move(other.subscription_);
        }
        return *this;
    }
    SignalStream(const SignalStream&) = delete;
    SignalStream& operator=(const SignalStream&) = delete;

    ~SignalStream() = default;

    [[nodiscard]] static auto subscribe(int signum)
        -> expected<SignalStream, error_code> {
        auto& hub = detail::SignalHub::instance();
        auto subscription = std::shared_ptr<detail::SignalSubscription>(
            new detail::SignalSubscription{},
            [&hub](detail::SignalSubscription* value) {
                hub.detach(*value);
                delete value;
            });
        subscription->signum = signum;
        if (auto attached = hub.attach(*subscription); !attached) {
            return fail(attached.error());
        }
        return SignalStream{std::move(subscription)};
    }

    [[nodiscard]] bool valid() const noexcept {
        return subscription_ != nullptr && subscription_->signum > 0;
    }
    [[nodiscard]] int signum() const noexcept {
        return subscription_ != nullptr ? subscription_->signum : -1;
    }

    [[nodiscard]] auto next() -> task<expected<int, error_code>> {
        if (!valid()) {
            co_return fail(std::errc::bad_file_descriptor);
        }
        co_return co_await detail::SignalAwaiter{subscription_};
    }

    /// Stop delivering to this stream. An already-awaited `next()` keeps its
    /// subscription alive until it completes or is cancelled.
    void close() noexcept { subscription_.reset(); }

private:
    std::shared_ptr<detail::SignalSubscription> subscription_{};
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
