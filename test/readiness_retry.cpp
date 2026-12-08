#include <muxio/muxio.hpp>

#include <atomic>
#include <cstdio>
#include <utility>

#if defined(MUXIO_IO_EPOLL) || defined(MUXIO_IO_KQUEUE)
#include <fcntl.h>
#include <sys/socket.h>
#include <unistd.h>

namespace mx = muxio;
namespace io = mx::io::detail;
namespace net = mx::io::net;

namespace {

struct RetryState {
    net::Socket socket;
    net::Socket peer;
    io::SocketOperation operation = io::SocketOperation::read;
    std::atomic<int> attempts{0};
    std::atomic<bool> release{false};
    int latched_retries = 0;
    mx::error_code error{};

    bool open() {
        int pair[2];
        if (::socketpair(AF_UNIX, SOCK_STREAM, 0, pair) != 0) return false;
        socket = net::Socket{pair[0]};
        peer = net::Socket{pair[1]};
        for (int fd : pair) {
            const int flags = ::fcntl(fd, F_GETFL, 0);
            if (flags < 0 || ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) return false;
        }
#if defined(__linux__) && defined(MUXIO_IO_KQUEUE)
        // libkqueue 2.3.1 cannot register both filters on one descriptor (see
        // kqueue_driver.cpp). This test injects notifications, so exercise the
        // state machine without claiming native dual-filter integration.
        state().registration.registered.store(true, std::memory_order_release);
#endif
        if (operation == io::SocketOperation::write) {
            char bytes[4096]{};
            while (io::write_socket(pair[0], bytes, sizeof(bytes))) {}
        }
        return true;
    }

    io::SocketState& state() {
        return *static_cast<io::SocketState*>(socket.state().get());
    }

    bool read_direction() const { return operation != io::SocketOperation::write; }

    void notify() {
#if defined(MUXIO_IO_EPOLL)
        state().registration.notify(read_direction() ? EPOLLIN : EPOLLOUT);
#else
        state().registration.notify(read_direction(), !read_direction());
#endif
    }

    bool armed() {
        auto& registration = state().registration;
        registration.lock();
        const bool result = read_direction() ? registration.read_armed : registration.write_armed;
        registration.unlock();
        return result;
    }
};

mx::task<mx::expected<std::size_t, mx::error_code>> attempt(RetryState& state) {
    auto operation = io::SocketAwaitable{
        state.socket.state(), state.operation,
        [&state](mx::pal::NativeSocket) noexcept -> mx::expected<std::size_t, mx::error_code> {
            const int count = state.attempts.fetch_add(1, std::memory_order_relaxed) + 1;
            if (count <= state.latched_retries) {
                state.notify();
                return mx::fail(std::errc::resource_unavailable_try_again);
            }
            if (!state.release.load(std::memory_order_acquire)) {
                return mx::fail(std::errc::operation_would_block);
            }
            if (state.error) return mx::fail(state.error);
            return std::size_t{42};
        }};
    co_return co_await operation;
}

mx::task<bool> wait_armed(mx::JoinHandle<mx::expected<std::size_t, mx::error_code>>& child,
                          RetryState& state, int minimum_attempts) {
    for (int turn = 0; turn < 4096 && !child.done(); ++turn) {
        const auto flags = child.handle().promise().control().state.load(std::memory_order_acquire);
        if ((flags & mx::detail::TaskControl::running_bit) == 0 &&
            state.attempts.load(std::memory_order_relaxed) >= minimum_attempts && state.armed()) {
            co_return true;
        }
        if (!co_await mx::yield_now()) break;
    }
    co_return false;
}

mx::task<bool> spurious_readiness(io::SocketOperation operation) {
    RetryState state;
    state.operation = operation;
    if (!state.open()) co_return false;
    auto admitted = mx::spawn(attempt(state));
    if (!admitted) co_return false;
    auto child = std::move(*admitted);
    bool ok = co_await wait_armed(child, state, 1);
#if MUXIO_DIAGNOSTICS
    ok = ok && mx::t_runtime->metrics_snapshot().pending_readiness_io == 1;
    bool found = false;
    const auto kind = operation == io::SocketOperation::accept ? mx::diagnostics::WaitKind::accept :
        operation == io::SocketOperation::write ? mx::diagnostics::WaitKind::write :
                                                mx::diagnostics::WaitKind::read;
    for (const auto& task : mx::diagnostics::live_tasks()) {
        found = found || (task.wait_kind == kind && task.resource ==
                         static_cast<std::uintptr_t>(state.socket.native_handle()));
    }
    ok = ok && found;
#endif
    for (int edge = 0; ok && edge < 8; ++edge) {
        const int next = state.attempts.load(std::memory_order_relaxed) + 1;
        state.notify();
        ok = co_await wait_armed(child, state, next);
    }
    state.release.store(true, std::memory_order_release);
    if (ok) state.notify();
    else child.cancel();
    const auto result = co_await child;
    co_return ok && result && *result == 42 &&
              mx::t_runtime->metrics_snapshot().pending_readiness_io == 0;
}

mx::task<bool> error_after_wake() {
    RetryState state;
    if (!state.open()) co_return false;
    state.error = std::make_error_code(std::errc::too_many_files_open);
    auto admitted = mx::spawn(attempt(state));
    if (!admitted) co_return false;
    auto child = std::move(*admitted);
    const bool armed = co_await wait_armed(child, state, 1);
    state.release.store(true, std::memory_order_release);
    if (armed) state.notify();
    else child.cancel();
    const auto result = co_await child;
    co_return armed && !result && result.error() == state.error && state.attempts == 2;
}

mx::task<bool> cancel_after_spurious_wake() {
    RetryState state;
    if (!state.open()) co_return false;
    auto admitted = mx::spawn(attempt(state));
    if (!admitted) co_return false;
    auto child = std::move(*admitted);
    bool ok = co_await wait_armed(child, state, 1);
    if (ok) {
        state.notify();
        ok = co_await wait_armed(child, state, 2);
    }
    const int attempts = state.attempts.load(std::memory_order_relaxed);
    child.cancel();
    const auto result = co_await child;
    co_return ok && !result && result.error() == std::errc::operation_canceled &&
              state.attempts == attempts && !state.armed();
}

mx::task<bool> close_after_spurious_wake() {
    RetryState state;
    if (!state.open()) co_return false;
    auto admitted = mx::spawn(attempt(state));
    if (!admitted) co_return false;
    auto child = std::move(*admitted);
    const bool ok = co_await wait_armed(child, state, 1);
    if (ok) {
        state.notify();
        if (!co_await wait_armed(child, state, 2)) {
            child.cancel();
            (void)co_await child;
            co_return false;
        }
    }
    const int attempts = state.attempts.load(std::memory_order_relaxed);
    state.state().close();
    if (!ok) child.cancel();
    const auto result = co_await child;
    co_return ok && !result && result.error() == std::errc::bad_file_descriptor && state.attempts == attempts;
}

mx::task<bool> duplicate_direction() {
    RetryState state;
    if (!state.open()) co_return false;
    auto admitted = mx::spawn(attempt(state));
    if (!admitted) co_return false;
    auto child = std::move(*admitted);
    const bool armed = co_await wait_armed(child, state, 1);
    const auto duplicate = co_await attempt(state);
    const int attempts = state.attempts.load(std::memory_order_relaxed);
    const bool preserved = state.armed();
    child.cancel();
    const auto cancelled = co_await child;
    state.release.store(true, std::memory_order_release);
    const auto reused = co_await attempt(state);
    // Admission must reject the duplicate before touching the descriptor, and
    // its destructor must not disarm the first operation's waiter.
    co_return armed && !duplicate && duplicate.error() == std::errc::operation_in_progress &&
              attempts == 1 && preserved && !cancelled &&
              cancelled.error() == std::errc::operation_canceled && reused && *reused == 42;
}

mx::task<bool> latched_edges_yield() {
    RetryState state;
    if (!state.open()) co_return false;
    state.latched_retries = 512;
    state.release.store(true, std::memory_order_release);
    auto admitted = mx::spawn(attempt(state));
    if (!admitted) co_return false;
    auto child = std::move(*admitted);
    // On LocalRuntime the child runs until its first real cooperative yield.
    auto yielded = co_await mx::yield_now();
    const int observed = state.attempts.load(std::memory_order_relaxed);
    if (!yielded) child.cancel();
    const auto result = co_await child;
    co_return yielded && observed > 0 && observed < 513 && result && *result == 42;
}

mx::task<bool> completed_result_survives_cancellation(bool accepted_fd) {
    RetryState state;
    if (!state.open()) co_return false;
    state.release.store(true, std::memory_order_release);
    mx::detail::TaskControl* control = nullptr;
    auto operation = io::SocketAwaitable{
        state.socket.state(), accepted_fd ? io::SocketOperation::accept : io::SocketOperation::read,
        [&state, &control, accepted_fd](mx::pal::NativeSocket fd) noexcept
            -> mx::expected<std::size_t, mx::error_code> {
            // Force a fair re-entry after the irreversible syscall succeeds.
            while (mx::detail::poll_budget_consume()) {}
            mx::expected<std::size_t, mx::error_code> result;
            if (accepted_fd) {
                const int owned = ::dup(fd);
                if (owned < 0) return mx::fail(mx::pal::last_error());
                result = static_cast<std::size_t>(owned);
            } else {
                char byte = 0;
                result = io::read_socket(fd, &byte, 1);
            }
            control->cancel();
            return result;
        }};
    if (!accepted_fd && !io::write_socket(state.peer.native_handle(), "x", 1)) co_return false;
    struct CaptureControl {
        mx::detail::TaskControl*& out;
        bool await_ready() const noexcept { return false; }
        bool await_suspend(mx::task<bool>::Handle h) const noexcept {
            out = &h.promise().control();
            return false;
        }
        void await_resume() const noexcept {}
    };
    co_await CaptureControl{control};
    const auto result = co_await operation;
    if (!result) co_return false;
    if (accepted_fd) {
        const int fd = static_cast<int>(*result);
        const bool valid = ::fcntl(fd, F_GETFD) >= 0;
        ::close(fd);
        co_return valid;
    }
    co_return *result == 1;
}

template <mx::Scheduler S>
int run_cases(mx::Runtime<S>& runtime) {
    int failures = 0;
    const auto check = [&failures](const char* name, const mx::expected<bool, mx::error_code>& result) {
        if (!result || !*result) {
            std::printf("FAIL readiness retry: %s\n", name);
            ++failures;
        }
    };
    for (const auto operation : {io::SocketOperation::read, io::SocketOperation::write,
                                 io::SocketOperation::accept}) {
        check("spurious readiness", runtime.block_on(spurious_readiness(operation)));
    }
    check("terminal error", runtime.block_on(error_after_wake()));
    check("cancellation", runtime.block_on(cancel_after_spurious_wake()));
    check("close", runtime.block_on(close_after_spurious_wake()));
    check("duplicate direction", runtime.block_on(duplicate_direction()));
    check("read success versus cancellation", runtime.block_on(completed_result_survives_cancellation(false)));
    check("accepted fd versus cancellation", runtime.block_on(completed_result_survives_cancellation(true)));
    if (runtime.metrics().pending_readiness_io != 0) {
        std::puts("FAIL readiness retry: outstanding I/O after drain");
        ++failures;
    }
    return failures;
}

} // namespace
#endif

int main() {
#if defined(MUXIO_IO_EPOLL) || defined(MUXIO_IO_KQUEUE)
    int failures = 0;
    mx::LocalRuntime local;
    failures += run_cases(local);
    const auto fairness = local.block_on(latched_edges_yield());
    if (!fairness || !*fairness) {
        std::puts("FAIL readiness retry: latched edge fairness");
        ++failures;
    }
    for (std::size_t workers : {1U, 4U}) {
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = workers}};
        failures += run_cases(runtime);
    }
    if (failures != 0) return 1;
    std::puts("ALL READINESS RETRY TESTS PASSED");
#else
    std::puts("SKIP: completion backend has no readiness retry state machine");
#endif
    return 0;
}
