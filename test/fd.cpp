#include "handle_test.hpp"
#include <muxio/detail/frame_pool.hpp>
#include <muxio/io/fd.hpp>

#include <array>
#include <concepts>
#include <cstdio>
#include <memory>
#include <string_view>
#include <type_traits>

namespace mx = muxio;
using mx::io::Fd;
using handle_test::Handle;
using handle_test::Kind;
using handle_test::Observation;
using handle_test::Observed;
using handle_test::pending;
using handle_test::stays_pending;
using Result = mx::expected<std::size_t, mx::error_code>;

namespace {
#define REQUIRE(condition)                                                     \
    do {                                                                       \
        if (!(condition)) {                                                    \
            std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__,        \
                         #condition);                                          \
            co_return false;                                                   \
        }                                                                      \
    } while (false)

static_assert(!std::is_copy_constructible_v<Fd>);
static_assert(!std::is_copy_assignable_v<Fd>);
static_assert(std::is_nothrow_constructible_v<Fd, Handle, Kind>);
static_assert(std::is_nothrow_move_constructible_v<Fd>);
static_assert(std::is_nothrow_move_assignable_v<Fd>);
static_assert(std::same_as<decltype(std::declval<const Fd&>().native_handle()), Handle>);

// The native Windows fixture is explicitly an overlapped byte-stream pipe, not
// an arbitrary HANDLE. It has no existing IOCP or skip-notification settings.
struct StreamPair {
#if defined(_WIN32)
    handle_test::NativePipe pair;
    bool open() noexcept { return pair.open(); }
    Handle take(int index) noexcept { return pair.take(index); }
#else
    handle_test::Pair pair;
    bool open() noexcept { return pair.sockets(); }
    Handle take(int index) noexcept { return std::exchange(pair.fd[index], mx::pal::invalid_handle); }
#endif
};

mx::task<Result> observed_read(Fd& fd, void* bytes, std::size_t size, Observation& observation) {
    auto operation = fd.read(bytes, size);
    static_assert(std::same_as<decltype(operation.await_resume()), Result>);
    co_return co_await Observed{operation, observation};
}

template <mx::Awaiter A>
mx::task<Result> await_stored(A& operation, Observation& observation) {
    co_return co_await Observed{operation, observation};
}

mx::task<bool> invalid_and_unsupported() {
    REQUIRE(handle_test::handle_contract());
    Fd empty;
    REQUIRE(!empty.valid() && !mx::pal::valid_handle(empty.native_handle()));
    char byte = 0;
    auto result = co_await empty.read(&byte, 1);
    REQUIRE(!result && result.error() == std::errc::bad_file_descriptor);
    result = co_await empty.write(&byte, 1);
    REQUIRE(!result && result.error() == std::errc::bad_file_descriptor);
    empty.close();
    empty.reset();
    for (const auto invalid : {mx::pal::invalid_handle
#if defined(_WIN32)
                              , static_cast<Handle>(nullptr), INVALID_HANDLE_VALUE
#endif
    }) {
        Fd fd{invalid};
        REQUIRE(!fd.valid());
        result = co_await fd.read(&byte, 1);
        REQUIRE(!result && result.error() == std::errc::bad_file_descriptor);
    }
#if defined(_WIN32)
    const HANDLE event = ::CreateEventW(nullptr, FALSE, TRUE, nullptr);
    REQUIRE(mx::pal::valid_handle(event));
    {
        Fd fd{event};
        REQUIRE(fd.valid() && fd.kind() == Kind::native && fd.native_handle() == event);
        result = co_await fd.read(&byte, 1);
        REQUIRE(!result && result.error() == std::errc::operation_not_supported);
        result = co_await fd.write(&byte, 1);
        REQUIRE(!result && result.error() == std::errc::operation_not_supported);
        const auto readiness = co_await fd.readable();
        REQUIRE(!readiness && readiness.error() == std::errc::operation_not_supported);
        REQUIRE(::WaitForSingleObject(event, 0) == WAIT_OBJECT_0);
        REQUIRE(::SetEvent(event));
        fd.reset(); // Unsupported operations do not weaken ownership.
    }
    DWORD flags = 0;
    REQUIRE(!::GetHandleInformation(event, &flags) && ::GetLastError() == ERROR_INVALID_HANDLE);
    // Disk HANDLEs must not silently acquire regular-file/offset semantics.
    wchar_t directory[MAX_PATH]{};
    REQUIRE(::GetTempPathW(MAX_PATH, directory) != 0);
    wchar_t path[MAX_PATH]{};
    static std::atomic<unsigned> serial{0};
    std::swprintf(path, MAX_PATH, L"%lsmuxio-fd-%lu-%u.tmp", directory,
                  ::GetCurrentProcessId(), serial.fetch_add(1));
    const HANDLE disk = ::CreateFileW(path, GENERIC_READ | GENERIC_WRITE, 0, nullptr,
        CREATE_NEW, FILE_ATTRIBUTE_TEMPORARY | FILE_FLAG_DELETE_ON_CLOSE | FILE_FLAG_OVERLAPPED, nullptr);
    REQUIRE(mx::pal::valid_handle(disk));
    Fd unsupported{disk};
    result = co_await unsupported.read(&byte, 1);
    REQUIRE(!result && result.error() == std::errc::operation_not_supported);
    result = co_await unsupported.write(&byte, 1);
    REQUIRE(!result && result.error() == std::errc::operation_not_supported);
#endif
    co_return true;
}

mx::task<bool> native_stream_bytes() {
    StreamPair pair;
    REQUIRE(pair.open());
    Fd first{pair.take(0)};
    Fd second{pair.take(1)};
    REQUIRE(first.valid() && second.valid() && first.kind() == Kind::native);
    // Repeated transfers in both directions catch file offsets accidentally
    // advanced on byte-stream HANDLEs (all native pipe requests use offset 0).
    for (int iteration = 0; iteration != 16; ++iteration) {
        char bytes[3]{};
        Observation observation;
        auto admission = mx::spawn(observed_read(first, bytes, 3, observation));
        REQUIRE(admission);
        auto child = std::move(*admission);
        const bool armed = co_await pending(child, observation);
        const bool quiet = armed && co_await stays_pending(child);
        // On local/one-worker runtimes this coroutine must still run while
        // the peer's native read is pending: synchronous ReadFile would hang.
        const auto written = co_await second.write_all("abc", 3);
        if (!armed || !quiet || !written) child.cancel();
        const auto read = co_await child;
        REQUIRE(armed && quiet && written && *written == 3 && read && *read > 0 && *read <= 3);
        std::size_t total = *read;
        if (total != 3) {
            const auto rest = co_await first.read_exactly(bytes + total, 3 - total);
            REQUIRE(rest && *rest == 3 - total);
        }
        REQUIRE(std::string_view(bytes, 3) == "abc");
        const auto reverse = co_await first.write_all("xy", 2);
        REQUIRE(reverse && *reverse == 2);
        const auto reply = co_await second.read_exactly(bytes, 2);
        REQUIRE(reply && *reply == 2 && std::string_view(bytes, 2) == "xy");
    }
    first.close();
    second.reset();
    REQUIRE(!first.valid() && !second.valid());
    co_return true;
}

mx::task<bool> cancel_buffer_lifetime() {
    StreamPair pair;
    REQUIRE(pair.open());
    Fd reader{pair.take(0)};
    Fd writer{pair.take(1)};
    for (int iteration = 0; iteration != 16; ++iteration) {
        // Destroy/free the supplied storage immediately after joining. ASan
        // catches a kernel/callback retaining it beyond cancellation retirement.
        auto bytes = std::make_unique<std::array<char, 4096>>();
        Observation observation;
        auto admission = mx::spawn(observed_read(reader, bytes->data(), bytes->size(), observation));
        REQUIRE(admission);
        auto child = std::move(*admission);
        const bool armed = co_await pending(child, observation);
        child.cancel();
        const auto cancelled = co_await child;
        REQUIRE(armed && !cancelled && cancelled.error() == std::errc::operation_canceled);
        bytes.reset();
        mx::detail::FramePool::release_thread_cache();
        // Cancellation abandons only this read, not its owning descriptor. A
        // later byte belongs to the next read, never the cancelled operation.
        const auto sent = co_await writer.write_all("c", 1);
        REQUIRE(sent && *sent == 1);
        char byte = 0;
        const auto next = co_await reader.read(&byte, 1);
        REQUIRE(next && *next == 1 && byte == 'c');
    }
    co_return true;
}

mx::task<bool> close_pending_replacement() {
    StreamPair old_pair;
    REQUIRE(old_pair.open());
    Fd reader{old_pair.take(0)};
    Fd writer{old_pair.take(1)};
    const Handle old_handle = reader.native_handle();
    char old_byte = 0;
    Observation old_observation;
    auto admission = mx::spawn(observed_read(reader, &old_byte, 1, old_observation));
    REQUIRE(admission);
    auto old_child = std::move(*admission);
    const bool armed = co_await pending(old_child, old_observation);
    reader.reset();
    const bool invalidated = !reader.valid();

    // Reset, not awaiting the child, is the descriptor close/retirement fence.
    // Construct replacement handles BEFORE joining the old waiter. Windows has
    // no dup2; the allocator can reuse a just-freed HANDLE immediately here.
    StreamPair fresh_pair;
    const bool opened = fresh_pair.open();
    Fd fresh_reader{fresh_pair.take(0)};
    Fd fresh_writer{fresh_pair.take(1)};
#if defined(_WIN32)
    std::printf("NOTE native close reuse old=%llu replacement=%llu\n",
        static_cast<unsigned long long>(mx::pal::handle_bits(old_handle)),
        static_cast<unsigned long long>(mx::pal::handle_bits(fresh_reader.native_handle())));
#else
    (void)old_handle;
#endif
    Observation next_observation;
    char new_byte = 0;
    auto next_admission = mx::spawn(observed_read(fresh_reader, &new_byte, 1, next_observation));
    if (!next_admission) {
        old_child.cancel();
        (void)co_await old_child;
        co_return false;
    }
    auto next = std::move(*next_admission);
    const bool next_armed = co_await pending(next, next_observation);
    if (!armed) old_child.cancel();
    const auto cancelled = co_await old_child;
    const bool quiet = next_armed && co_await stays_pending(next);
    const auto sent = co_await fresh_writer.write_all("n", 1);
    if (!quiet || !sent) next.cancel();
    const auto read = co_await next;
    REQUIRE(armed && invalidated && opened && !cancelled);
    REQUIRE(cancelled.error() == std::errc::operation_canceled ||
            cancelled.error() == std::errc::bad_file_descriptor);
    REQUIRE(old_byte == 0 && next_armed && quiet && sent && *sent == 1);
    REQUIRE(read && *read == 1 && new_byte == 'n');
    co_return true;
}

mx::task<bool> foreign_thread_close() {
    for (const bool reset : {false, true}) {
        StreamPair old_pair;
        REQUIRE(old_pair.open());
        Fd reader{old_pair.take(0)};
        Fd writer{old_pair.take(1)};
        const Handle old_handle = reader.native_handle();
        char old_byte = 0;
        Observation observation;
        // Obtain the operation before allowing the controller to touch reader.
        // Only the stored awaiter overlaps close/reset; public object access,
        // moves and destruction are synchronized by the controller join.
        auto operation = reader.read(&old_byte, 1);
        auto admitted = mx::spawn(await_stored(operation, observation));
        REQUIRE(admitted);
        auto old_child = std::move(*admitted);
        const bool armed = co_await pending(old_child, observation);
        if (!armed) {
            old_child.cancel();
            (void)co_await old_child;
            co_return false;
        }
        std::atomic<bool> finished{false};
        std::thread closer{[&] {
            if (reset) reader.reset();
            else reader.close();
            finished.store(true, std::memory_order_release);
        }};
        while (!finished.load(std::memory_order_acquire)) (void)co_await mx::yield_now();
        closer.join();
        const bool invalidated = !reader.valid();

        // The close fence must permit native reuse even before the old waiter
        // is joined. Force the same integer on POSIX; HANDLE reuse is OS-chosen.
        StreamPair fresh_pair;
        if (!fresh_pair.open()) {
            old_child.cancel();
            (void)co_await old_child;
            co_return false;
        }
        Handle fresh_handle = fresh_pair.take(0);
        bool reused = true;
#if !defined(_WIN32)
        if (fresh_handle != old_handle) {
            reused = ::dup2(fresh_handle, old_handle) == old_handle;
            if (reused) ::close(std::exchange(fresh_handle, old_handle));
        }
#else
        (void)old_handle;
#endif
        Fd fresh_reader{fresh_handle};
        Fd fresh_writer{fresh_pair.take(1)};
        char byte = 0;
        Observation next_observation;
        auto next_admitted = mx::spawn(observed_read(fresh_reader, &byte, 1, next_observation));
        if (!next_admitted) {
            old_child.cancel();
            (void)co_await old_child;
            co_return false;
        }
        auto next = std::move(*next_admitted);
        const bool next_armed = co_await pending(next, next_observation);
        const auto cancelled = co_await old_child;
        const bool quiet = next_armed && co_await stays_pending(next);
        const auto sent = co_await fresh_writer.write_all("f", 1);
        if (!quiet || !sent) next.cancel();
        const auto result = co_await next;
        REQUIRE(invalidated && reused && !cancelled && old_byte == 0);
        REQUIRE(cancelled.error() == std::errc::operation_canceled ||
                cancelled.error() == std::errc::bad_file_descriptor);
        REQUIRE(next_armed && quiet && sent && *sent == 1 && result && *result == 1 && byte == 'f');
    }
    co_return true;
}

mx::task<bool> move_ownership() {
    StreamPair first_pair;
    StreamPair second_pair;
    REQUIRE(first_pair.open() && second_pair.open());
    Fd first{first_pair.take(0)};
    Fd peer{first_pair.take(1)};
    const Handle raw = first.native_handle();
    Fd moved{std::move(first)};
    REQUIRE(!first.valid() && moved.valid() && moved.native_handle() == raw && moved.kind() == Kind::native);
    char byte = 0;
    Observation observation;
    auto admission = mx::spawn(observed_read(moved, &byte, 1, observation));
    REQUIRE(admission);
    auto child = std::move(*admission);
    const bool armed = co_await pending(child, observation);
    Fd source{second_pair.take(0)};
    Fd second_peer{second_pair.take(1)};
    const Handle new_raw = source.native_handle();
    moved = std::move(source); // Closes old destination and retires its read.
    if (!armed) child.cancel();
    const auto cancelled = co_await child;
    REQUIRE(armed && !cancelled && !source.valid() && moved.native_handle() == new_raw);
    REQUIRE(cancelled.error() == std::errc::operation_canceled ||
            cancelled.error() == std::errc::bad_file_descriptor);
    const auto sent = co_await second_peer.write_all("m", 1);
    REQUIRE(sent && *sent == 1);
    const auto read = co_await moved.read(&byte, 1);
    REQUIRE(read && *read == 1 && byte == 'm');
    moved.reset();
    moved.reset();
    REQUIRE(!moved.valid());
    co_return true;
}

mx::task<bool> socket_io_and_close() {
    handle_test::Pair pair;
    REQUIRE(pair.sockets());
    const Handle raw = std::exchange(pair.fd[0], mx::pal::invalid_handle);
    const Handle peer_raw = std::exchange(pair.fd[1], mx::pal::invalid_handle);
    Fd socket{raw, Kind::socket};
    Fd peer{peer_raw, Kind::socket};
    REQUIRE(socket.kind() == Kind::socket && socket.native_handle() == raw);
    const auto sent = co_await peer.write_all("socket", 6);
    REQUIRE(sent && *sent == 6);
    const auto readiness = co_await socket.readable();
    REQUIRE(readiness);
    char bytes[6]{};
    const auto read = co_await socket.read_exactly(bytes, 6);
    REQUIRE(read && *read == 6 && std::string_view(bytes, 6) == "socket");
    peer.close();
    const auto eof = co_await socket.read(bytes, 1);
    REQUIRE(eof && *eof == 0);
    // closesocket (not CloseHandle) must invalidate the Winsock object itself.
#if defined(_WIN32)
    int type = 0;
    int length = sizeof(type);
    REQUIRE(::getsockopt(mx::pal::to_socket(peer_raw), SOL_SOCKET, SO_TYPE,
                         reinterpret_cast<char*>(&type), &length) == SOCKET_ERROR);
    REQUIRE(::WSAGetLastError() == WSAENOTSOCK);
#else
    REQUIRE(::fcntl(peer_raw, F_GETFD, 0) == -1 && errno == EBADF);
#endif
    socket.reset();
    REQUIRE(!socket.valid());
    co_return true;
}

mx::task<bool> native_pipe_directions() {
#if defined(_WIN32)
    co_return co_await native_stream_bytes();
#else
    handle_test::Pair pair;
    REQUIRE(pair.pipe());
    Fd reader{std::exchange(pair.fd[0], mx::pal::invalid_handle)};
    Fd writer{std::exchange(pair.fd[1], mx::pal::invalid_handle)};
    const auto sent = co_await writer.write_all("pipe", 4);
    REQUIRE(sent && *sent == 4);
    char bytes[4]{};
    const auto read = co_await reader.read_exactly(bytes, 4);
    REQUIRE(read && *read == 4 && std::string_view(bytes, 4) == "pipe");
    writer.close();
    const auto eof = co_await reader.read(bytes, 1);
    REQUIRE(eof && *eof == 0);
    co_return true;
#endif
}

template <mx::Awaiter A>
mx::task<bool> join_stored(A& operation, Observation& observation, bool cancel) {
    auto admission = mx::spawn(await_stored(operation, observation));
    REQUIRE(admission);
    auto child = std::move(*admission);
    bool armed = true;
    if (cancel) {
        armed = co_await pending(child, observation);
        child.cancel();
    }
    const auto result = co_await child;
    if (cancel) co_return armed && !result && result.error() == std::errc::operation_canceled;
    co_return result && *result == 1;
}

template <mx::Scheduler S>
auto make_runtime(std::size_t workers) {
    if constexpr (std::same_as<S, mx::LocalScheduler>) return mx::Runtime<S>{};
    else return mx::Runtime<S>{mx::WorkStealingOptions{.worker_threads = workers}};
}

template <mx::Scheduler S>
bool stored_awaiter_lifetime(std::size_t workers) {
    for (const bool cancel : {false, true}) {
        StreamPair pair;
        if (!pair.open()) return false;
        Fd reader{pair.take(0)};
        Fd writer{pair.take(1)};
        char byte = 0;
        // Stored operations deliberately outlive both the child TaskControl
        // and Runtime. Test success and cancellation cleanup independently.
        auto operation = reader.read(&byte, 1);
        auto never_started = reader.read(&byte, 1);
        Fd empty;
        auto invalid_never_started = empty.read(&byte, 1);
        (void)never_started;
        (void)invalid_never_started;
        bool completed = false;
        Observation observation;
        {
            auto runtime = make_runtime<S>(workers);
            if (!cancel) {
                const auto sent = runtime.block_on(writer.write_all("s", 1));
                if (!sent || *sent != 1) return false;
            }
            const auto result = runtime.block_on(join_stored(operation, observation, cancel));
            const auto metrics = runtime.metrics();
            completed = result && *result && metrics.active_tasks == 0 && metrics.pending_readiness_io == 0;
        }
        mx::detail::FramePool::release_thread_cache();
        if (!completed || byte != (cancel ? 0 : 's')) return false;
    }
    return true;
}

struct TestCase {
    std::string_view name;
    mx::task<bool> (*run)() = nullptr;
};
constexpr std::array cases{
    TestCase{"invalid_and_unsupported", &invalid_and_unsupported},
    TestCase{"native_stream_bytes", &native_stream_bytes},
    TestCase{"cancel_buffer_lifetime", &cancel_buffer_lifetime},
    TestCase{"close_pending_replacement", &close_pending_replacement},
    TestCase{"foreign_thread_close", &foreign_thread_close},
    TestCase{"move_ownership", &move_ownership},
    TestCase{"socket_io_and_close", &socket_io_and_close},
    TestCase{"native_pipe_directions", &native_pipe_directions},
    TestCase{"stored_awaiter_lifetime"},
};

template <mx::Scheduler S>
bool run_case(std::size_t workers, std::string_view scheduler, const TestCase& test) {
    std::fprintf(stderr, "BEGIN fd scheduler=%.*s case=%.*s\n",
        static_cast<int>(scheduler.size()), scheduler.data(), static_cast<int>(test.name.size()), test.name.data());
    bool passed = false;
    if (test.name == "stored_awaiter_lifetime") {
        passed = stored_awaiter_lifetime<S>(workers);
    } else {
        auto runtime = make_runtime<S>(workers);
        const auto result = runtime.block_on(test.run());
        const auto metrics = runtime.metrics();
        passed = result && *result && metrics.active_tasks == 0 && metrics.pending_readiness_io == 0;
        if (!result) std::fprintf(stderr, "ERROR %s:%d %s\n", result.error().category().name(),
            result.error().value(), result.error().message().c_str());
    }
    std::printf("RESULT fd scheduler=%.*s case=%.*s status=%s\n",
        static_cast<int>(scheduler.size()), scheduler.data(), static_cast<int>(test.name.size()), test.name.data(),
        passed ? "PASS" : "FAIL");
    return passed;
}

void usage(const char* program) {
    std::fprintf(stderr, "Usage: %s [--scheduler=local|1|4|all] [--case=name|all]\n", program);
    for (const auto& test : cases) std::fprintf(stderr, "  %.*s\n", static_cast<int>(test.name.size()), test.name.data());
}
} // namespace

int main(int argc, char** argv) {
    std::string_view selected_scheduler = "all";
    std::string_view selected_case = "all";
    for (int i = 1; i != argc; ++i) {
        const std::string_view argument{argv[i]};
        if (argument.starts_with("--scheduler=")) selected_scheduler = argument.substr(12);
        else if (argument.starts_with("--case=")) selected_case = argument.substr(7);
        else if (argument == "--help") { usage(argv[0]); return 0; }
        else { usage(argv[0]); return 2; }
    }
    bool known = selected_case == "all";
    for (const auto& test : cases) known = known || selected_case == test.name;
    if (!known || (selected_scheduler != "all" && selected_scheduler != "local" &&
                   selected_scheduler != "1" && selected_scheduler != "4")) {
        usage(argv[0]);
        return 2;
    }
    int failures = 0;
    for (const auto scheduler : {std::string_view{"local"}, std::string_view{"1"}, std::string_view{"4"}}) {
        if (selected_scheduler != "all" && selected_scheduler != scheduler) continue;
        for (const auto& test : cases) {
            if (selected_case != "all" && selected_case != test.name) continue;
            const bool passed = scheduler == "local"
                ? run_case<mx::LocalScheduler>(0, scheduler, test)
                : run_case<mx::WorkStealingScheduler>(scheduler == "1" ? 1 : 4, scheduler, test);
            failures += !passed;
        }
    }
    std::printf("FD TESTS: %d failure(s)\n", failures);
    return failures == 0 ? 0 : 1;
}
