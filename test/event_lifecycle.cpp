#include <muxio/muxio.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <system_error>
#include <utility>

#if defined(__linux__)
#  include <sys/socket.h>
#  include <unistd.h>
#endif

using namespace std::chrono_literals;
namespace mx = muxio;

static int failures = 0;

#define CHECK(condition)                                                        \
    do {                                                                        \
        if (!(condition)) {                                                     \
            std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__,          \
                         #condition);                                           \
            ++failures;                                                         \
        }                                                                       \
    } while (false)

static void count_wake(void* context) noexcept {
    static_cast<std::atomic<int>*>(context)->fetch_add(1, std::memory_order_relaxed);
}

// Deliberately submit outside ReactorScope and remove before any inline poll.
// The command link must be retired even when its node is about to leave scope.
static void test_inline_timer_retirement() {
    mx::EventLoop events;
    const auto started = events.start(false);
    CHECK(started);
    if (!started) {
        return;
    }
    std::atomic<int> wakes{0};
    for (int iteration = 0; iteration < 64; ++iteration) {
        {
            mx::TimerEntry entry;
            entry.deadline_ns = mx::Clock::now_ns();
            entry.waker = mx::Waker{&wakes, &count_wake};
            events.add_timer(&entry);
            CHECK(entry.index != mx::TimerQueue::npos);
            events.remove_timer(&entry);
            CHECK(entry.index == mx::TimerQueue::npos);
            events.remove_timer(&entry); // Destructor cleanup is idempotent.
        }
        CHECK(events.poll_inline());
        CHECK(wakes.load(std::memory_order_relaxed) == 0);
    }
}

#if defined(MUXIO_IO_EPOLL)
static void test_inline_io_retirement() {
    int sockets[2] = {-1, -1};
    const int connected = ::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, sockets);
    CHECK(connected == 0);
    if (connected != 0) {
        return;
    }
    mx::EventLoop events;
    const auto started = events.start(false);
    CHECK(started);
    if (started) {
        std::atomic<int> wakes{0};
        for (int iteration = 0; iteration < 64; ++iteration) {
            {
                mx::IoRegistration registration;
                registration.read_waker = mx::Waker{&wakes, &count_wake};
                CHECK(events.register_io(&registration, sockets[0]));
                CHECK(registration.registered);
                events.remove_io(&registration);
                CHECK(registration.command_done_.load(std::memory_order_acquire));
                CHECK(!registration.registered);
                CHECK(!registration.error());
                events.remove_io(&registration);
            }
            // Make a stale registration observable on the next epoll batch.
            CHECK(::write(sockets[1], "x", 1) == 1);
            CHECK(events.poll_inline());
            CHECK(wakes.load(std::memory_order_relaxed) == 0);
        }
    }
    ::close(sockets[0]);
    ::close(sockets[1]);
}
#endif

#if defined(MUXIO_IO_EPOLL)
struct SocketCancellationState {
    std::atomic<bool> armed{false};
    std::atomic<int> attempts{0};
    char byte = 0;
};

template <mx::Awaiter Awaitable>
struct ObservedSocket {
    Awaitable& operation;
    std::atomic<bool>& armed;
    [[nodiscard]] bool await_ready() noexcept { return operation.await_ready(); }
    bool await_suspend(mx::task<mx::expected<std::size_t, mx::error_code>>::Handle h) noexcept {
        auto* signal = &armed;
        const bool suspend = operation.await_suspend(h);
        signal->store(true, std::memory_order_release);
        return suspend;
    }
    mx::expected<std::size_t, mx::error_code> await_resume() noexcept { return operation.await_resume(); }
};

static mx::task<mx::expected<std::size_t, mx::error_code>> observed_socket_read(mx::io::net::Socket& socket,
                                                               SocketCancellationState& state) {
    auto operation = mx::io::detail::SocketAwaitable{
        socket.state(), mx::io::detail::SocketOperation::read,
        [&state](mx::pal::NativeSocket fd) noexcept -> mx::expected<std::size_t, mx::error_code> {
            state.attempts.fetch_add(1, std::memory_order_relaxed);
            return mx::io::detail::read_socket(fd, &state.byte, 1);
        }};
    ObservedSocket observed{operation, state.armed};
    auto result = co_await observed;
    auto&& _muxio_try_126 = result;
    if (!_muxio_try_126) co_return mx::fail(std::move(_muxio_try_126).error());
    co_return *result;
}

static mx::task<mx::expected<std::size_t, mx::error_code>> successful_write_wins(mx::io::net::Socket& socket,
                                                                mx::detail::TaskControl*& control) {
    auto operation = mx::io::detail::SocketAwaitable{
        socket.state(), mx::io::detail::SocketOperation::write,
        [&control](mx::pal::NativeSocket fd) noexcept -> mx::expected<std::size_t, mx::error_code> {
            auto written = mx::io::detail::write_socket(fd, "y", 1);
            if (written) {
                control->cancel();
            }
            return written;
        }};
    auto result = co_await operation;
    auto&& _muxio_try_142 = result;
    if (!_muxio_try_142) co_return mx::fail(std::move(_muxio_try_142).error());
    co_return *result;
}

static mx::task<mx::expected<bool, mx::error_code>> ready_socket_checkpoint(std::atomic<int>& attempts) {
    auto point = co_await mx::cancellation_point();
    if (!point) {
        co_return true;
    }
    auto operation = mx::io::detail::SocketAwaitable{
        std::shared_ptr<mx::io::detail::SocketStateBase>{},
        mx::io::detail::SocketOperation::read,
        [&attempts](mx::pal::NativeSocket) noexcept -> mx::expected<std::size_t, mx::error_code> {
            attempts.fetch_add(1, std::memory_order_relaxed);
            return std::size_t{1};
        }};
    auto result = co_await operation;
    co_return !result && result.error() == std::make_error_code(std::errc::operation_canceled);
}

// LocalRuntime makes cancel-before-start and readiness-before-resume exact,
// rather than asserting one winner in a nondeterministic syscall race.
static mx::task<mx::expected<bool, mx::error_code>> socket_cancellation_checkpoints() {
    std::atomic<int> attempts{0};
    auto ready_admission = mx::spawn(ready_socket_checkpoint(attempts));
    if (!ready_admission) co_return mx::fail(ready_admission.error());
    auto ready = std::move(*ready_admission);
    ready.cancel();
    auto skipped = co_await ready;
    if (!skipped || !*skipped || attempts.load(std::memory_order_relaxed) != 0) {
        co_return false;
    }

    int sockets[2] = {-1, -1};
    if (::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, sockets) != 0) {
        co_return false;
    }
    mx::io::net::Socket reader{sockets[0]};
    mx::io::net::Socket writer{sockets[1]};
    SocketCancellationState state;
    auto child_admission = mx::spawn(observed_socket_read(reader, state));
    if (!child_admission) co_return mx::fail(child_admission.error());
    auto child = std::move(*child_admission);
    while (!state.armed.load(std::memory_order_acquire)) {
        auto&& _muxio_try_185 = co_await mx::yield_now();
        if (!_muxio_try_185) co_return mx::fail(std::move(_muxio_try_185).error());
    }
    const auto sent = ::write(writer.native_handle(), "x", 1);
    child.cancel();
    auto cancelled = co_await child;
    char byte = 0;
    const auto remaining = ::read(reader.native_handle(), &byte, 1);
    if (sent != 1 || cancelled ||
        cancelled.error() != std::make_error_code(std::errc::operation_canceled) ||
        state.attempts.load(std::memory_order_relaxed) != 1 ||
        state.byte != 0 || remaining != 1 || byte != 'x') {
        co_return false;
    }

    mx::detail::TaskControl* control = nullptr;
    auto writing_admission = mx::spawn(successful_write_wins(writer, control));
    if (!writing_admission) co_return mx::fail(writing_admission.error());
    auto writing = std::move(*writing_admission);
    control = &writing.handle().promise().control();
    auto written = co_await writing;
    byte = 0;
    if (!written || *written != 1 || ::read(reader.native_handle(), &byte, 1) != 1 || byte != 'y') {
        co_return false;
    }

    auto listener = mx::io::net::TcpListener::bind(0);
    auto&& _muxio_try_213 = listener;
    if (!_muxio_try_213) co_return mx::fail(std::move(_muxio_try_213).error());
    auto connecting_admission = mx::spawn(mx::io::net::connect(listener->local_endpoint()));
    if (!connecting_admission) co_return mx::fail(connecting_admission.error());
    auto connecting = std::move(*connecting_admission);
    connecting.cancel();
    auto connected = co_await connecting;
    if (connected || connected.error() != std::make_error_code(std::errc::operation_canceled)) {
        co_return false;
    }
    auto unexpected = mx::io::detail::accept_socket(listener->native_handle());
    if (unexpected) {
        ::close(*unexpected);
        co_return false;
    }
    co_return unexpected.error() == std::errc::operation_would_block ||
              unexpected.error() == std::errc::resource_unavailable_try_again;
}
#endif

// A parameter token observes destruction even when explicit abort wins before
// the child's first resume. Coroutine-body guards cannot observe that case.
class FrameToken {
public:
    explicit FrameToken(std::atomic<int>& destroyed) noexcept : destroyed_(&destroyed) {}
    FrameToken(FrameToken&& other) noexcept
        : destroyed_(std::exchange(other.destroyed_, nullptr)) {}
    FrameToken(const FrameToken&) = delete;
    FrameToken& operator=(const FrameToken&) = delete;
    ~FrameToken() {
        if (destroyed_ != nullptr) {
            destroyed_->fetch_add(1, std::memory_order_release);
        }
    }

private:
    std::atomic<int>* destroyed_;
};

struct SleepState {
    std::atomic<bool> armed{false};
    std::atomic<bool> resumed{false};
    std::atomic<int> destroyed{0};
};

struct ObservedSleep {
    mx::SleepAwaitable& sleep;
    std::atomic<bool>& armed;

    [[nodiscard]] bool await_ready() const noexcept { return false; }
    bool await_suspend(mx::task<mx::status<mx::error_code>>::Handle handle) noexcept {
        auto* signal = &armed;
        const bool suspended = sleep.await_suspend(handle);
        // Publish only after add_timer has completed its queue publication.
        signal->store(true, std::memory_order_release);
        return suspended;
    }
    mx::status<mx::error_code> await_resume() noexcept { return sleep.await_resume(); }
};

static mx::task<mx::status<mx::error_code>> sleeping_child(FrameToken token, SleepState& state) {
    (void)token;
    auto sleep = mx::sleep_for(1h);
    ObservedSleep observed{sleep, state.armed};
    auto&& _muxio_try_278 = co_await observed;
    if (!_muxio_try_278) co_return mx::fail(std::move(_muxio_try_278).error());
    state.resumed.store(true, std::memory_order_release);
    co_return {};
}

static mx::task<mx::expected<bool, mx::error_code>> cancel_sleeping_children() {
    for (int iteration = 0; iteration < 16; ++iteration) {
        SleepState state;
        auto child_admission = mx::spawn(sleeping_child(FrameToken{state.destroyed}, state));
        if (!child_admission) co_return mx::fail(child_admission.error());
        auto child = std::move(*child_admission);
        while (!state.armed.load(std::memory_order_acquire)) {
            auto&& _muxio_try_292 = co_await mx::yield_now();
            if (!_muxio_try_292) co_return mx::fail(std::move(_muxio_try_292).error());
        }
        child.cancel();
        auto result = co_await child;
        if (result || result.error() != std::make_error_code(std::errc::operation_canceled) ||
            state.resumed.load(std::memory_order_acquire) ||
            state.destroyed.load(std::memory_order_acquire) != 1) {
            co_return false;
        }
        // Force a later reactor pass after the cancelled frame was reclaimed.
        auto&& _muxio_try_302 = co_await mx::sleep_for(0ns);
        if (!_muxio_try_302) co_return mx::fail(std::move(_muxio_try_302).error());
    }
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> drop_sleeping_children() {
    for (int iteration = 0; iteration < 16; ++iteration) {
        SleepState state;
        {
            auto child_admission = mx::spawn(sleeping_child(FrameToken{state.destroyed}, state));
            if (!child_admission) co_return mx::fail(child_admission.error());
            auto child = std::move(*child_admission);
            while (!state.armed.load(std::memory_order_acquire)) {
                auto&& _muxio_try_317 = co_await mx::yield_now();
                if (!_muxio_try_317) co_return mx::fail(std::move(_muxio_try_317).error());
            }
        }
        while (state.destroyed.load(std::memory_order_acquire) == 0) {
            auto&& _muxio_try_321 = co_await mx::yield_now();
            if (!_muxio_try_321) co_return mx::fail(std::move(_muxio_try_321).error());
        }
        if (state.resumed.load(std::memory_order_acquire) ||
            state.destroyed.load(std::memory_order_acquire) != 1) {
            co_return false;
        }
        auto&& _muxio_try_327 = co_await mx::sleep_for(0ns);
        if (!_muxio_try_327) co_return mx::fail(std::move(_muxio_try_327).error());
    }
    co_return true;
}

static mx::task<int> immediate_answer() { co_return 42; }

static mx::task<mx::expected<bool, mx::error_code>> timeout_completion_and_expiration() {
    for (int iteration = 0; iteration < 16; ++iteration) {
        // Fast completion removes the long-lived timeout timer, possibly before
        // the background reactor has consumed its add command.
        auto completed = co_await mx::timeout(1h, immediate_answer());
        if (!completed || *completed != 42) {
            co_return false;
        }
        SleepState state;
        auto expired = co_await mx::timeout(
            0ns, sleeping_child(FrameToken{state.destroyed}, state));
        if (expired || expired.error() != std::make_error_code(std::errc::timed_out) ||
            state.resumed.load(std::memory_order_acquire) ||
            state.destroyed.load(std::memory_order_acquire) != 1) {
            co_return false;
        }
        auto&& _muxio_try_350 = co_await mx::sleep_for(0ns);
        if (!_muxio_try_350) co_return mx::fail(std::move(_muxio_try_350).error());
    }
    co_return true;
}

static mx::task<mx::status<mx::error_code>> timeout_parent(FrameToken token, SleepState& child_state,
                                           std::atomic<bool>& resumed) {
    (void)token;
    auto result = co_await mx::timeout(
        1h, sleeping_child(FrameToken{child_state.destroyed}, child_state));
    resumed.store(true, std::memory_order_release);
    auto&& _muxio_try_361 = result;
    if (!_muxio_try_361) co_return mx::fail(std::move(_muxio_try_361).error());
    co_return {};
}

static mx::task<mx::expected<bool, mx::error_code>> cancel_timeout_parents() {
    for (int iteration = 0; iteration < 16; ++iteration) {
        SleepState child_state;
        std::atomic<int> parent_destroyed{0};
        std::atomic<bool> parent_resumed{false};
        auto parent_admission = mx::spawn(timeout_parent(
            FrameToken{parent_destroyed}, child_state, parent_resumed));
        if (!parent_admission) co_return mx::fail(parent_admission.error());
        auto parent = std::move(*parent_admission);
        while (!child_state.armed.load(std::memory_order_acquire)) {
            auto&& _muxio_try_377 = co_await mx::yield_now();
            if (!_muxio_try_377) co_return mx::fail(std::move(_muxio_try_377).error());
        }
        parent.cancel();
        auto result = co_await parent;
        // Cooperative parent cancellation waits for actual timeout-child exit;
        // no additional polling may be needed to keep child_state alive.
        if (result || result.error() != std::make_error_code(std::errc::operation_canceled) ||
            !parent_resumed.load(std::memory_order_acquire) ||
            child_state.resumed.load(std::memory_order_acquire) ||
            parent_destroyed.load(std::memory_order_acquire) != 1 ||
            child_state.destroyed.load(std::memory_order_acquire) != 1) {
            co_return false;
        }
        auto&& _muxio_try_390 = co_await mx::sleep_for(0ns);
        if (!_muxio_try_390) co_return mx::fail(std::move(_muxio_try_390).error());
    }
    co_return true;
}

static mx::task<mx::expected<int, mx::error_code>> short_sleep() {
    auto&& _muxio_try_396 = co_await mx::sleep_for(1ms);
    if (!_muxio_try_396) co_return mx::fail(std::move(_muxio_try_396).error());
    co_return 42;
}

template <mx::Scheduler Scheduler>
static void test_runtime_reuse(mx::Runtime<Scheduler>& runtime) {
    for (int repetition = 0; repetition < 4; ++repetition) {
        auto slept = runtime.block_on(short_sleep());
        CHECK(slept && *slept == 42);
        auto cancelled = runtime.block_on(cancel_sleeping_children());
        CHECK(cancelled && *cancelled);
        auto dropped = runtime.block_on(drop_sleeping_children());
        CHECK(dropped && *dropped);
        auto timed = runtime.block_on(timeout_completion_and_expiration());
        CHECK(timed && *timed);
        auto parents = runtime.block_on(cancel_timeout_parents());
        CHECK(parents && *parents);
        auto answer = runtime.block_on(immediate_answer());
        CHECK(answer && *answer == 42);
    }
}

int main() {
    test_inline_timer_retirement();
#if defined(MUXIO_IO_EPOLL)
    test_inline_io_retirement();
#endif
    {
        mx::LocalRuntime runtime;
#if defined(MUXIO_IO_EPOLL)
        auto sockets = runtime.block_on(socket_cancellation_checkpoints());
        CHECK(sockets && *sockets);
#endif
        test_runtime_reuse(runtime);
    }
    for (std::size_t workers : {1U, 4U}) {
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = workers}};
        test_runtime_reuse(runtime);
        // Recreate the reactor and immediately submit timers, covering notify
        // racing the first wait as well as sequential block_on reuse.
        for (int repetition = 0; repetition < 16; ++repetition) {
            mx::DefaultRuntime fresh{mx::WorkStealingOptions{.worker_threads = workers}};
            auto result = fresh.block_on(short_sleep());
            CHECK(result && *result == 42);
        }
    }
    if (failures == 0) {
        std::printf("ALL EVENT LIFECYCLE TESTS PASSED\n");
        return 0;
    }
    std::printf("FAILED (%d)\n", failures);
    return 1;
}
