#include <muxio/muxio.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <string_view>

#if defined(__linux__) && defined(MUXIO_IO_URING)
#include <coroutine>
#include <dirent.h>
#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

namespace mx = muxio;
namespace uring = mx::io::uring;

static std::atomic<int> failures{0};
#define CHECK(value)                                                          \
    do {                                                                      \
        if (!(value)) {                                                       \
            std::fprintf(stderr, "FAIL %d: %s\n", __LINE__, #value);            \
            ++failures;                                                       \
        }                                                                     \
    } while (false)

static void test_retained_submissions(int error) {
    uring::Ring ring;
    CHECK(ring.open(2));
    for (unsigned i = 1; i <= 2; ++i) {
        auto* sqe = ring.next_sqe();
        CHECK(sqe != nullptr);
        sqe->opcode = IORING_OP_NOP;
        sqe->user_data = i;
        ring.commit_sqe();
    }
    uring::detail::fail_uring_enter(error);
    const auto failed = ring.flush();
    CHECK(!failed && failed.error().value() == error);
    CHECK(ring.queued() == 2);
    CHECK(ring.flush());
    CHECK(ring.queued() == 0);
    unsigned count = 0;
    auto deliver = [&](std::uint64_t data, int result) noexcept {
        CHECK(data == 1 || data == 2);
        CHECK(result == 0);
        ++count;
    };
    while (count != 2) CHECK(ring.wait(1000, deliver));
}

static void test_submission_pressure(bool reactor) {
    uring::UringDriver driver;
    CHECK(driver.open());
    std::array<uring::Request, 4096> requests;
    std::atomic<bool> stop{false};
    std::thread worker;
    if (reactor) {
        worker = std::thread([&] { while (!stop.load()) CHECK(driver.wait(50)); });
    }
    for (unsigned i = 0; i != requests.size(); ++i) {
        if ((i % 128) == 0) {
            uring::detail::fail_uring_enter((i & 128) ? EAGAIN : EBUSY, 3);
        }
        CHECK(driver.submit_nop(&requests[i]));
    }
    for (auto& request : requests) {
        while (!request.done.load(std::memory_order_acquire)) {
            if (reactor) std::this_thread::yield();
            else CHECK(driver.wait(1000));
        }
        CHECK(request.result == 0);
    }
    stop.store(true);
    driver.notify();
    if (worker.joinable()) worker.join();
}

static void test_cancel_pressure(int error, bool reactor) {
    uring::UringDriver driver;
    CHECK(driver.open());
    int fds[2];
    CHECK(::pipe2(fds, O_CLOEXEC | O_NONBLOCK) == 0);
    std::array<uring::Request, 1024> requests;
    std::atomic<bool> stop{false};
    std::thread worker;
    if (reactor) {
        worker = std::thread([&] { while (!stop.load()) CHECK(driver.wait(50)); });
    }
    for (auto& request : requests) {
        CHECK(driver.submit(&request, [&](io_uring_sqe& sqe) noexcept {
            sqe.opcode = IORING_OP_POLL_ADD;
            sqe.fd = fds[0];
            sqe.poll32_events = POLLIN;
        }));
    }
    uring::detail::fail_uring_enter(error, 8);
    driver.fail_all(std::make_error_code(std::errc::io_error));
    uring::Request rejected;
    const auto result = driver.submit_nop(&rejected);
    CHECK(!result && result.error() == std::errc::io_error);
    for (auto& request : requests) {
        while (!request.done.load(std::memory_order_acquire)) {
            if (reactor) std::this_thread::yield();
            else CHECK(driver.wait(1000));
        }
        CHECK(request.result == -ECANCELED);
        CHECK(request.cancel_queued);
    }
    stop.store(true);
    driver.notify();
    if (worker.joinable()) worker.join();
    ::close(fds[0]);
    ::close(fds[1]);
}

// A manually driven coroutine promise permits deterministic cancellation after
// the real accept CQE and dropping a deferred synchronous success. The waker
// counts notifications; it never resumes inline or simulates a kernel result.
struct AcceptProbe {
    struct promise_type {
        mx::RuntimeContext* runtime_;
        mx::detail::TaskControl control_{};
        unsigned wakes = 0;
        explicit promise_type(mx::RuntimeContext* context) noexcept : runtime_(context) {}
        auto get_return_object() noexcept -> AcceptProbe {
            return {std::coroutine_handle<promise_type>::from_promise(*this)};
        }
        auto initial_suspend() noexcept { return std::suspend_always{}; }
        auto final_suspend() noexcept { return std::suspend_always{}; }
        void return_value(mx::status<mx::error_code>) noexcept {}
        [[noreturn]] void unhandled_exception() noexcept { std::terminate(); }
        auto runtime() noexcept { return runtime_; }
        auto control() noexcept -> mx::detail::TaskControl& { return control_; }
        auto cancellation_root() noexcept -> mx::detail::CancellationState& { return control_; }
        auto waker() noexcept -> mx::Waker {
            return {this, [](void* pointer) noexcept {
                ++static_cast<promise_type*>(pointer)->wakes;
            }};
        }
    };
    std::coroutine_handle<promise_type> handle;
    ~AcceptProbe() { handle.destroy(); }
};

static auto accept_probe(mx::RuntimeContext* context) -> AcceptProbe {
    (void)context;
    co_return mx::status<mx::error_code>{};
}

static bool poll_probe(mx::EventLoop& loop, AcceptProbe& probe) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{5};
    while (probe.handle.promise().wakes == 0 && std::chrono::steady_clock::now() < deadline) {
        const auto result = loop.poll_inline();
        CHECK(result);
        if (!result) return false;
        std::this_thread::yield();
    }
    CHECK(probe.handle.promise().wakes == 1);
    return probe.handle.promise().wakes == 1;
}

static void test_successful_bytes_cancel() {
    mx::EventLoop loop;
    const auto started = loop.start(false);
    CHECK(started);
    if (!started) return;
    mx::RuntimeContext context;
    context.bind(nullptr, [](void*, mx::Runnable*) noexcept {}, &loop);
    int fds[2] = {-1, -1};
    const bool paired = ::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, fds) == 0;
    CHECK(paired);
    if (!paired) return;
    mx::io::net::Socket socket{fds[0]};
    {
        auto probe = accept_probe(&context);
        char byte = 0;
        mx::io::detail::UringReadWriteOp operation{socket.state(), true, &byte, 1};
        CHECK(operation.await_suspend(probe.handle));
        // No data existed at the syscall probe: only a real read CQE can wake.
        CHECK(probe.handle.promise().wakes == 0);
        CHECK(::write(fds[1], "r", 1) == 1);
        if (poll_probe(loop, probe)) {
            probe.handle.promise().control_.terminal.store(true, std::memory_order_release);
            CHECK(probe.handle.promise().control_.cancellation_pending());
            const auto result = operation.await_resume();
            CHECK(result && *result == 1 && byte == 'r');
            CHECK(::read(fds[0], &byte, 1) == -1 && errno == EAGAIN);
        }
    }
    {
        // Force write through a real SQE as well. A small socketpair send
        // buffer and a final one-byte fill prevent a synchronous short write.
        const int small = 8192;
        CHECK(::setsockopt(fds[0], SOL_SOCKET, SO_SNDBUF, &small, sizeof(small)) == 0);
        char filler[4096]{};
        std::size_t filled = 0;
        bool full = false;
        for (int attempt = 0; attempt != 65536; ++attempt) {
            const auto count = ::write(fds[0], filler, sizeof(filler));
            if (count < 0) { full = errno == EAGAIN; break; }
            filled += static_cast<std::size_t>(count);
        }
        CHECK(full);
        full = false;
        for (int attempt = 0; attempt != 65536; ++attempt) {
            const auto count = ::write(fds[0], filler, 1);
            if (count < 0) { full = errno == EAGAIN; break; }
            filled += static_cast<std::size_t>(count);
        }
        CHECK(full && filled > 0);
        auto probe = accept_probe(&context);
        char marker = 'w';
        mx::io::detail::UringReadWriteOp operation{socket.state(), false, &marker, 1};
        CHECK(operation.await_suspend(probe.handle));
        CHECK(probe.handle.promise().wakes == 0);
        std::size_t drained = 0;
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{5};
        while (drained != filled && std::chrono::steady_clock::now() < deadline) {
            const auto count = ::read(fds[1], filler, std::min(sizeof(filler), filled - drained));
            if (count > 0) drained += static_cast<std::size_t>(count);
            else {
                CHECK(count == -1 && errno == EAGAIN);
                CHECK(loop.poll_inline());
            }
        }
        CHECK(drained == filled);
        if (poll_probe(loop, probe)) {
            probe.handle.promise().control_.terminal.store(true, std::memory_order_release);
            CHECK(probe.handle.promise().control_.cancellation_pending());
            const auto result = operation.await_resume();
            CHECK(result && *result == 1);
            char byte = 0;
            CHECK(::read(fds[1], &byte, 1) == 1 && byte == 'w');
            CHECK(::read(fds[1], &byte, 1) == -1 && errno == EAGAIN);
        }
    }
    ::close(fds[1]);
}

static int fd_count() {
    DIR* directory = ::opendir("/proc/self/fd");
    if (directory == nullptr) return -1;
    int count = 0;
    while (const dirent* entry = ::readdir(directory)) {
        if (entry->d_name[0] != '.') ++count;
    }
    ::closedir(directory);
    return count;
}

static void test_unclaimed_accepts() {
    mx::EventLoop loop;
    CHECK(loop.start(false));
    mx::RuntimeContext context;
    context.bind(nullptr, [](void*, mx::Runnable*) noexcept {}, &loop);
    const int native = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    CHECK(native >= 0);
    mx::io::net::Socket listener{native};
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    CHECK(::bind(native, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) == 0);
    CHECK(::listen(native, 8) == 0);
    socklen_t length = sizeof(address);
    CHECK(::getsockname(native, reinterpret_cast<sockaddr*>(&address), &length) == 0);
    const int before = fd_count();
    CHECK(before >= 0);
    for (int repetition = 0; repetition != 32; ++repetition) {
        for (int mode = 0; mode != 3; ++mode) {
            const int client = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
            CHECK(client >= 0);
            auto probe = accept_probe(&context);
            int accepted = -1;
            {
                mx::io::detail::UringAcceptOp operation{listener.state()};
                if (mode == 2) {
                    // Put an accepted connection in the syscall fast path and
                    // force budget deferral, then drop it without await_resume.
                    CHECK(::connect(client, reinterpret_cast<const sockaddr*>(&address),
                                    sizeof(address)) == 0);
                    mx::detail::PollBudget budget;
                    budget.remaining = 0;
                    mx::detail::PollBudgetScope scope{budget};
                    CHECK(operation.await_suspend(probe.handle));
                } else {
                    CHECK(operation.await_suspend(probe.handle));
                    CHECK(::connect(client, reinterpret_cast<const sockaddr*>(&address),
                                    sizeof(address)) == 0);
                    while (probe.handle.promise().wakes == 0) CHECK(loop.poll_inline());
                    CHECK(fd_count() == before + 2); // client + successful accept
                    if (mode == 0) {
                        // A successful CQE already owns the accepted fd. A
                        // cancellation requested before await_resume must not
                        // discard that irreversible result.
                        probe.handle.promise().control_.terminal.store(true);
                        const auto result = operation.await_resume();
                        CHECK(result);
                        if (result) accepted = static_cast<int>(*result);
                    }
                    // mode 1 drops a successful kernel accept without resuming.
                }
            }
            if (accepted >= 0) {
                // The claimed fd must survive destruction of the operation.
                CHECK(::fcntl(accepted, F_GETFD, 0) >= 0);
                CHECK(::write(client, "a", 1) == 1);
                pollfd ready{accepted, POLLIN, 0};
                CHECK(::poll(&ready, 1, 5000) == 1);
                char byte = 0;
                CHECK(::read(accepted, &byte, 1) == 1 && byte == 'a');
                ::close(accepted);
            }
            ::close(client);
            CHECK(fd_count() == before);
        }
    }
}

static void run_success_cancel_cases() {
    test_successful_bytes_cancel();
    test_unclaimed_accepts();
}

int main(int argc, char** argv) {
    const bool focused = argc == 2 && std::string_view{argv[1]} == "--case=success_before_cancel";
    if (argc != 1 && !focused) {
        std::fprintf(stderr, "Usage: %s [--case=success_before_cancel]\n", argv[0]);
        return 2;
    }
    if (!uring::Ring::supported()) {
        std::puts("SKIP completion_failures: io_uring unavailable");
        return std::getenv("MUXIO_REQUIRE_URING") != nullptr ? 1 : 0;
    }
    if (!focused) {
        test_retained_submissions(EAGAIN);
        test_retained_submissions(EBUSY);
        test_submission_pressure(false);
        test_submission_pressure(true);
        test_cancel_pressure(EAGAIN, false);
        test_cancel_pressure(EBUSY, false);
        test_cancel_pressure(EAGAIN, true);
        test_cancel_pressure(EBUSY, true);
    }
    run_success_cancel_cases();
    std::printf("COMPLETION FAILURE TESTS: %d failure(s)\n", failures.load());
    return failures == 0 ? 0 : 1;
}
#else
int main() {
    std::puts("SKIP completion_failures: requires Linux io_uring");
    return 0;
}
#endif
