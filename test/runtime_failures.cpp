#include <muxio/muxio.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <memory>
#include <thread>
#include <utility>

#if !defined(_WIN32)
#  include <fcntl.h>
#  include <sys/socket.h>
#  include <unistd.h>
#endif

namespace mx = muxio;
using namespace std::chrono_literals;

static int failures = 0;
#define CHECK(condition)                                                       \
    do {                                                                       \
        if (!(condition)) {                                                    \
            std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__,        \
                         #condition);                                          \
            ++failures;                                                        \
        }                                                                      \
    } while (false)

static mx::task<int> answer() { co_return 42; }
static mx::task<void> nothing() { co_return {}; }

static_assert(std::same_as<decltype(mx::block_on(answer())),
                           mx::expected<int, mx::error_code>>);
static_assert(std::same_as<decltype(mx::block_on(nothing())),
                           mx::status<mx::error_code>>);
static_assert(std::same_as<decltype(mx::spawn(answer())),
                           mx::expected<mx::JoinHandle<int>, mx::error_code>>);
static_assert(std::same_as<decltype(mx::detach(nothing())),
                           mx::status<mx::error_code>>);

struct FrameToken {
    std::atomic<int>* destroyed;
    explicit FrameToken(std::atomic<int>& count) noexcept : destroyed(&count) {}
    FrameToken(FrameToken&& other) noexcept
        : destroyed(std::exchange(other.destroyed, nullptr)) {}
    FrameToken(const FrameToken&) = delete;
    ~FrameToken() { if (destroyed != nullptr) ++*destroyed; }
};

static mx::task<void> owned_task(FrameToken token, std::atomic<int>& polled) {
    (void)token;
    ++polled;
    co_return {};
}

static void test_rejected_admission() {
    std::atomic<int> destroyed{0};
    std::atomic<int> polled{0};
    auto submitted = mx::spawn(owned_task(FrameToken{destroyed}, polled));
    CHECK(!submitted && submitted.error() == std::errc::operation_not_permitted);
    CHECK(destroyed == 1 && polled == 0);
    auto detached = mx::detach(owned_task(FrameToken{destroyed}, polled));
    CHECK(!detached && detached.error() == std::errc::operation_not_permitted);
    CHECK(destroyed == 2 && polled == 0);
    auto invalid = mx::spawn(mx::task<int>{});
    CHECK(!invalid && invalid.error() == std::errc::invalid_argument);

    mx::LocalRuntime runtime;
    auto root = runtime.block_on(mx::task<int>{});
    CHECK(!root && root.error() == std::errc::invalid_argument);
    CHECK(runtime.metrics().active_tasks == 0);
    auto ok = runtime.block_on(answer());
    CHECK(ok && *ok == 42);
    CHECK(runtime.block_on(nothing()));
}

static void test_startup_rollback() {
    for (std::ptrdiff_t failed_peer = 0; failed_peer != 3; ++failed_peer) {
        mx::detail::fail_native_thread_start_after(failed_peer);
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 4}};
        // Construction does not consume the OS-thread fault injection.
        CHECK(mx::detail::native_thread_start_failure_countdown == failed_peer);
        auto failed = runtime.block_on(answer());
        CHECK(!failed && failed.error() == std::errc::resource_unavailable_try_again);
        CHECK(runtime.metrics().active_tasks == 0);
        CHECK(runtime.start());
        for (int run = 0; run != 4; ++run) {
            auto ok = runtime.block_on(answer());
            CHECK(ok && *ok == 42);
        }
    }
    // Three scheduler peers start; creating the reactor fails next.
    mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 4}};
    mx::detail::fail_native_thread_start_after(3);
    auto failed = runtime.start();
    CHECK(!failed && failed.error() == std::errc::resource_unavailable_try_again);
    CHECK(runtime.metrics().active_tasks == 0);
    CHECK(runtime.start());
    auto ok = runtime.block_on(answer());
    CHECK(ok && *ok == 42);
}

static mx::task<mx::status<mx::error_code>> blocked_root(
    mx::sync::Event& release, std::atomic<bool>& entered) {
    entered.store(true, std::memory_order_release);
    co_return co_await release.wait();
}

static void test_concurrent_entry() {
    mx::LocalRuntime runtime;
    mx::sync::Event release;
    std::atomic<bool> entered{false};
    bool first_ok = false;
    std::thread runner{[&] {
        first_ok = runtime.block_on(blocked_root(release, entered)).has_value();
    }};
    while (!entered.load(std::memory_order_acquire)) std::this_thread::yield();
    auto concurrent = runtime.block_on(answer());
    CHECK(!concurrent && concurrent.error() == std::errc::operation_in_progress);
    auto start = runtime.start();
    CHECK(!start && start.error() == std::errc::operation_in_progress);
    release.set();
    runner.join();
    CHECK(first_ok);
    auto reused = runtime.block_on(answer());
    CHECK(reused && *reused == 42);
}

static mx::task<mx::expected<bool, mx::error_code>> blocking_rejection() {
    std::atomic<int> invoked{0};
    mx::detail::fail_native_thread_start_after(0);
    auto failed = co_await mx::spawn_blocking([&invoked] { ++invoked; return 7; });
    if (failed || failed.error() != std::errc::resource_unavailable_try_again || invoked != 0) {
        co_return false;
    }
    auto retry = co_await mx::spawn_blocking([] { return std::make_unique<int>(9); });
    if (!retry || **retry != 9) co_return false;
    co_return true;
}

static mx::task<mx::status<mx::error_code>> await_rejected_blocking(
    mx::BlockingJoinHandle<mx::expected<int, mx::error_code>> handle) {
    auto result = co_await std::move(handle);
    if (result || result.error() != std::errc::operation_not_permitted) {
        co_return mx::fail(std::errc::invalid_argument);
    }
    co_return {};
}

static void test_blocking_failure() {
    mx::LocalRuntime runtime;
    auto rejected = mx::spawn_blocking([] { return 1; });
    CHECK(rejected.valid());
    CHECK(runtime.block_on(await_rejected_blocking(std::move(rejected))));
    auto result = runtime.block_on(blocking_rejection());
    CHECK(result && *result);
    CHECK(runtime.blocking_pool().queued_jobs() == 0);
    // completed_ is incremented by the worker after job->run() publishes the
    // wake; the resumed coroutine may reach this check first. Wait boundedly.
    for (int i = 0; i < 1000 && runtime.blocking_pool().completed_jobs() != 1; ++i) {
        std::this_thread::yield();
    }
    CHECK(runtime.blocking_pool().completed_jobs() == 1);
}

static mx::task<mx::status<mx::error_code>> fault_detached_waiter(
    mx::sync::Event& event, FrameToken token, std::atomic<bool>& armed,
    std::atomic<int>& exited) {
    (void)token;
    armed.store(true, std::memory_order_release);
    auto result = co_await event.wait();
    ++exited;
    co_return result;
}

static mx::task<int> fault_completed_root(
    mx::sync::Event& event, std::atomic<int>& destroyed,
    std::atomic<int>& exited) {
    std::atomic<bool> armed{false};
    auto submitted = mx::detach(fault_detached_waiter(
        event, FrameToken{destroyed}, armed, exited));
    if (!submitted) co_return -1;
    while (!armed.load(std::memory_order_acquire)) (void)co_await mx::yield_now();
    mx::t_runtime->events().fail_next_poll(std::errc::io_error);
    co_return 42;
}

template <mx::Scheduler S>
static void test_completed_root_fault(mx::Runtime<S>& runtime) {
    mx::sync::Event event;
    std::atomic<int> destroyed{0};
    std::atomic<int> exited{0};
    auto result = runtime.block_on(fault_completed_root(event, destroyed, exited));
    CHECK(!result && result.error() == std::errc::io_error);
    CHECK(destroyed == 1 && exited == 1);
    CHECK(runtime.metrics().active_tasks == 0);
}

static mx::task<mx::status<mx::error_code>> fault_blocking_child(
    std::atomic<bool>& started, std::atomic<bool>& release,
    std::atomic<bool>& finished, FrameToken token) {
    (void)token;
    auto result = co_await mx::spawn_blocking([&started, &release, &finished] {
        started.store(true, std::memory_order_release);
        while (!release.load(std::memory_order_acquire)) std::this_thread::yield();
        finished.store(true, std::memory_order_release);
        return 7;
    });
    if (!result) co_return mx::fail(result.error());
    co_return {};
}

static mx::task<int> fault_blocking_root(std::atomic<int>& destroyed) {
    std::atomic<bool> started{false};
    std::atomic<bool> release{false};
    std::atomic<bool> finished{false};
    auto child = mx::spawn(fault_blocking_child(started, release, finished,
                                               FrameToken{destroyed}));
    if (!child) co_return -1;
    while (!started.load(std::memory_order_acquire)) (void)co_await mx::yield_now();
    mx::t_runtime->events().fail_next_poll(std::errc::io_error);
    release.store(true, std::memory_order_release);
    while (!mx::t_runtime->events().io_error()) (void)co_await mx::yield_now();
    (void)co_await std::move(*child);
    // Cancellation abandons the blocking wait; captured root locals still need
    // the actual blocking function's completion before leaving this scope.
    while (!finished.load(std::memory_order_acquire)) (void)co_await mx::yield_now();
    co_return 42;
}

static void test_blocking_fault_race() {
    for (int repetition = 0; repetition != 32; ++repetition) {
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 4}};
        std::atomic<int> destroyed{0};
        auto result = runtime.block_on(fault_blocking_root(destroyed));
        CHECK(!result && result.error() == std::errc::io_error);
        CHECK(destroyed == 1);
        CHECK(runtime.metrics().active_tasks == 0);
    }
}

static mx::task<mx::status<mx::error_code>> fault_waiter(
    mx::sync::Event& event, FrameToken token, std::atomic<int>& exited) {
    (void)token;
    auto result = co_await event.wait();
    ++exited;
    co_return result;
}

static mx::task<mx::status<mx::error_code>> shielded_timer(
    FrameToken token, std::atomic<int>& exited) {
    (void)token;
    auto shield = co_await mx::cancellation_shield();
    (void)shield;
    auto result = co_await mx::sleep_for(1h);
    ++exited;
    co_return result;
}

static mx::task<int> fault_root(std::atomic<int>& destroyed, std::atomic<int>& exited,
                                bool& verified) {
    mx::sync::Event event;
    auto waiting = mx::spawn(fault_waiter(event, FrameToken{destroyed}, exited));
    if (!waiting) co_return -1;
    auto sleeping = mx::spawn(shielded_timer(FrameToken{destroyed}, exited));
    if (!sleeping) {
        waiting->cancel();
        (void)co_await std::move(*waiting);
        co_return -2;
    }
    (void)co_await mx::yield_now();
    mx::t_runtime->events().fail_next_poll(std::errc::io_error);
    (void)co_await std::move(*waiting);
    (void)co_await std::move(*sleeping);
    // Re-enter built-in waits under a shield after poison. Neither a new timer
    // nor an internal combinator fork may become stranded behind the fault.
    {
        auto shield = co_await mx::cancellation_shield();
        (void)shield;
        auto timer = co_await mx::sleep_for(1h);
        if (timer || timer.error() != std::errc::io_error) co_return -3;
        auto values = co_await mx::when_all(answer(), answer());
        if (std::get<0>(values) != 42 || std::get<1>(values) != 42) co_return -4;
        auto rejected = mx::spawn(answer());
        if (rejected || rejected.error() != std::errc::operation_canceled) co_return -5;
        bool invoked = false;
        auto blocking = co_await mx::spawn_blocking([&invoked] { invoked = true; });
        if (blocking || blocking.error() != std::errc::operation_canceled || invoked) {
            co_return -6;
        }
    }
    verified = true;
    // Runtime failure must not disappear when the root handles cancellation.
    co_return 42;
}

struct ReadState {
    std::atomic<bool> armed{false};
    std::atomic<int> exited{0};
};

template <mx::Awaiter A>
struct ObserveRead {
    A& operation;
    std::atomic<bool>& armed;
    bool await_ready() noexcept { return operation.await_ready(); }
    bool await_suspend(mx::task<mx::status<mx::error_code>>::Handle handle) noexcept {
        auto* signal = &armed;
        const bool suspend = operation.await_suspend(handle);
        signal->store(true, std::memory_order_release);
        return suspend;
    }
    auto await_resume() noexcept { return operation.await_resume(); }
};

static mx::task<mx::status<mx::error_code>> shielded_read(
    mx::io::net::TcpStream& stream, FrameToken token, ReadState& state) {
    (void)token;
    auto shield = co_await mx::cancellation_shield();
    (void)shield;
    char byte = 0;
    auto operation = stream.read(&byte, 1);
    auto read = co_await ObserveRead{operation, state.armed};
    if (read) co_return mx::fail(std::errc::invalid_argument);
    // A second operation on the same already-registered descriptor must not
    // rearm after poison, even though task cancellation is still shielded.
    auto again = co_await stream.read(&byte, 1);
    if (again) co_return mx::fail(std::errc::invalid_argument);
#if defined(MUXIO_IO_REGISTRATIONS)
    int fresh_pair[2];
    if (::socketpair(AF_UNIX, SOCK_STREAM, 0, fresh_pair) != 0) {
        co_return mx::fail(std::errc::io_error);
    }
    mx::io::net::Socket fresh{fresh_pair[0]};
    mx::io::net::Socket fresh_peer{fresh_pair[1]};
    auto readable = co_await mx::io::detail::submit_readable(fresh);
    if (readable || readable.error() != std::errc::io_error) {
        co_return mx::fail(std::errc::invalid_argument);
    }
    auto new_read = co_await mx::io::detail::submit_read(fresh, &byte, 1);
    if (new_read || new_read.error() != std::errc::io_error) {
        co_return mx::fail(std::errc::invalid_argument);
    }
#endif
    ++state.exited;
    co_return {};
}

static mx::task<mx::status<mx::error_code>> io_fault_root(
    std::atomic<int>& destroyed, ReadState& state) {
#if defined(_WIN32)
    auto listener = mx::io::net::TcpListener::bind(0);
    if (!listener) co_return mx::fail(listener.error());
    auto connected = co_await mx::io::net::connect(listener->local_endpoint());
    if (!connected) co_return mx::fail(connected.error());
    auto accepted = co_await listener->accept();
    if (!accepted) co_return mx::fail(accepted.error());
    auto stream = std::move(*connected);
    auto peer = std::move(*accepted);
#else
    int sockets[2];
    if (::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) != 0) {
        co_return mx::fail(mx::error_code{errno, std::generic_category()});
    }
    (void)::fcntl(sockets[0], F_SETFL, ::fcntl(sockets[0], F_GETFL, 0) | O_NONBLOCK);
    (void)::fcntl(sockets[1], F_SETFL, ::fcntl(sockets[1], F_GETFL, 0) | O_NONBLOCK);
    mx::io::net::TcpStream stream{mx::io::net::Socket{sockets[0]}};
    mx::io::net::Socket peer{sockets[1]};
#endif
    auto child = mx::spawn(shielded_read(stream, FrameToken{destroyed}, state));
    if (!child) co_return mx::fail(child.error());
    while (!state.armed.load(std::memory_order_acquire)) {
        (void)co_await mx::yield_now();
    }
    mx::t_runtime->events().fail_next_poll(std::errc::io_error);
    auto result = co_await std::move(*child);
    co_return result;
}

template <mx::Scheduler S>
static void test_io_fault(mx::Runtime<S>& runtime) {
    std::atomic<int> destroyed{0};
    ReadState state;
    auto result = runtime.block_on(io_fault_root(destroyed, state));
    CHECK(!result && result.error() == std::errc::io_error);
    CHECK(destroyed == 1 && state.exited == 1);
    CHECK(runtime.metrics().active_tasks == 0);
    CHECK(runtime.metrics().ready_runnables == 0);
}

#if defined(MUXIO_IO_URING)
static mx::task<mx::status<mx::error_code>> shielded_file_read(
    int fd, ReadState& state, FrameToken token) {
    (void)token;
    auto shield = co_await mx::cancellation_shield();
    (void)shield;
    char byte = 0;
    mx::io::detail::UringFileOperation operation;
    operation.configure_io(mx::io::detail::UringFileOperation::Kind::read,
                           fd, static_cast<std::uint64_t>(-1), &byte, 1);
    auto result = co_await ObserveRead{operation, state.armed};
    if (result) co_return mx::fail(std::errc::invalid_argument);
    ++state.exited;
    co_return {};
}

static mx::task<mx::status<mx::error_code>> file_fault_root(
    int fd, ReadState& state, std::atomic<int>& destroyed) {
    auto child = mx::spawn(shielded_file_read(fd, state, FrameToken{destroyed}));
    if (!child) co_return mx::fail(child.error());
    while (!state.armed.load(std::memory_order_acquire)) (void)co_await mx::yield_now();
    mx::t_runtime->events().fail_next_poll(std::errc::io_error);
    co_return co_await std::move(*child);
}

static void test_file_fault() {
    for (int repetition = 0; repetition != 8; ++repetition) {
        int pipe[2];
        const int opened = ::pipe(pipe);
        CHECK(opened == 0);
        if (opened != 0) return;
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 4}};
        ReadState state;
        std::atomic<int> destroyed{0};
        auto result = runtime.block_on(file_fault_root(pipe[0], state, destroyed));
        CHECK(!result && result.error() == std::errc::io_error);
        CHECK(state.exited == 1 && destroyed == 1);
        ::close(pipe[0]);
        ::close(pipe[1]);
    }
}
#endif

template <mx::Scheduler S>
static void test_backend_fault(mx::Runtime<S>& runtime) {
    std::atomic<int> destroyed{0};
    std::atomic<int> exited{0};
    bool verified = false;
    auto result = runtime.block_on(fault_root(destroyed, exited, verified));
    CHECK(!result && result.error() == std::errc::io_error);
    CHECK(verified);
    CHECK(destroyed == 2 && exited == 2);
    CHECK(runtime.metrics().active_tasks == 0);
    CHECK(runtime.metrics().ready_runnables == 0);
    auto poisoned = runtime.block_on(answer());
    CHECK(!poisoned && poisoned.error() == std::errc::io_error);
    auto start = runtime.start();
    CHECK(!start && start.error() == std::errc::io_error);
}

int main() {
    test_rejected_admission();
    test_startup_rollback();
    test_concurrent_entry();
    test_blocking_failure();
    test_blocking_fault_race();
    {
        mx::LocalRuntime runtime;
        test_backend_fault(runtime);
    }
    {
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 4}};
        test_backend_fault(runtime);
    }
    {
        mx::LocalRuntime runtime;
        test_completed_root_fault(runtime);
    }
    {
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 4}};
        test_completed_root_fault(runtime);
    }
    {
        mx::LocalRuntime runtime;
        test_io_fault(runtime);
    }
    {
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 4}};
        test_io_fault(runtime);
    }
    // Fault cancellation and kernel completion race with the final owning
    // handle/frame. ASan exercises callback retirement rather than only values.
    for (int repetition = 0; repetition != 32; ++repetition) {
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 4}};
        test_io_fault(runtime);
    }
#if defined(MUXIO_IO_URING)
    test_file_fault();
#endif
    std::printf("RUNTIME FAILURE TESTS: %d failure(s)\n", failures);
    return failures == 0 ? 0 : 1;
}
