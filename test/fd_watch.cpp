#include <cstdio>
#include "handle_test.hpp"

#include <muxio/detail/frame_pool.hpp>
#include <muxio/io/fd_watch.hpp>
#include <muxio/io/fd.hpp>
#include <muxio/muxio.hpp>

#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <concepts>
#include <cstdint>
#include <optional>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>


namespace mx = muxio;
using mx::io::FdWatch;
using mx::io::Interest;
using mx::io::ReadyEvents;
using WatchResult = mx::expected<ReadyEvents, mx::error_code>;
using WatchTask = mx::task<WatchResult>;
using namespace std::chrono_literals;

namespace {

#define REQUIRE(condition)                                                     \
    do {                                                                       \
        if (!(condition)) {                                                    \
            std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__,        \
                         #condition);                                          \
            co_return false;                                                   \
        }                                                                      \
    } while (false)

constexpr Interest both = Interest::readable | Interest::writable;
constexpr auto arm_timeout = 5s;

static_assert(!std::is_copy_constructible_v<FdWatch>);
static_assert(!std::is_copy_assignable_v<FdWatch>);
static_assert(std::is_nothrow_default_constructible_v<FdWatch>);
static_assert(std::is_nothrow_constructible_v<FdWatch, mx::pal::NativeHandle, Interest>);
static_assert(std::is_nothrow_move_constructible_v<FdWatch>);
static_assert(std::is_nothrow_move_assignable_v<FdWatch>);
static_assert(noexcept(std::declval<FdWatch&>().reset()));

bool has(ReadyEvents mask, ReadyEvents bit) noexcept {
    return (mask & bit) != static_cast<ReadyEvents>(0);
}

bool read_only(const WatchResult& result) noexcept {
    return result && has(*result, ReadyEvents::readable) &&
           !has(*result, ReadyEvents::writable);
}

bool write_only(const WatchResult& result) noexcept {
    return result && has(*result, ReadyEvents::writable) &&
           !has(*result, ReadyEvents::readable);
}

using handle_test::Pair;
using handle_test::Handle;
using handle_test::Kind;
using handle_test::Observation;
using handle_test::Observed;
using handle_test::pending;
using handle_test::stays_pending;
using handle_test::thread_wait_flag;
using handle_test::would_block;

bool fill_send_buffer(Handle fd) noexcept {
    char bytes[4096]{};
    for (int attempt = 0; attempt != 16384; ++attempt) {
        if (handle_test::write(fd, bytes, sizeof(bytes)) < 0) return would_block();
    }
    return false;
}

bool drain_to_eagain(Handle fd) noexcept {
    char bytes[4096]{};
    for (int attempt = 0; attempt != 16384; ++attempt) {
        const auto count = handle_test::read(fd, bytes, sizeof(bytes));
        if (count < 0) return would_block();
        if (count == 0) return false;
    }
    return false;
}

WatchTask wait_once(FdWatch& watch, Interest interest, Observation* observation = nullptr) {
    auto operation = watch.wait(interest);
    static_assert(std::same_as<decltype(operation.await_resume()), WatchResult>);
    if (observation != nullptr) {
        co_return co_await Observed{operation, *observation};
    }
    co_return co_await operation;
}

mx::task<bool> socket_subscription_preserved() {
#if defined(_WIN32)
    Pair pair;
    REQUIRE(pair.sockets());
    const auto socket = mx::pal::to_socket(pair.fd[0]);
    handle_test::NativeGuard event{::WSACreateEvent()};
    REQUIRE(mx::pal::valid_handle(event.handle));
    REQUIRE(::WSAEventSelect(socket, event.handle, FD_READ | FD_CLOSE) == 0);
    FdWatch watch{pair.fd[0], both, Kind::socket};
    Observation observation;
    auto admitted = mx::spawn(wait_once(watch, Interest::readable, &observation));
    REQUIRE(admitted);
    auto child = std::move(*admitted);
    const bool armed = co_await pending(child, observation);
    const bool sent = armed && handle_test::write(pair.fd[1], "e", 1) == 1;
    if (!sent) child.cancel();
    const auto result = co_await child;
    watch.reset();
    REQUIRE(armed && sent && read_only(result));
    // An independent subscription still receives its event; readiness did not
    // install WSAEventSelect, drain WSAEnumNetworkEvents, or steal the socket.
    REQUIRE(::WaitForSingleObject(event.handle, 0) == WAIT_OBJECT_0);
    WSANETWORKEVENTS events{};
    REQUIRE(::WSAEnumNetworkEvents(socket, event.handle, &events) == 0);
    REQUIRE((events.lNetworkEvents & FD_READ) != 0 && events.iErrorCode[FD_READ_BIT] == 0);
    REQUIRE(::WSAEventSelect(socket, event.handle, 0) == 0);
    u_long blocking = 0;
    REQUIRE(::ioctlsocket(socket, FIONBIO, &blocking) == 0);
    char byte = 0;
    REQUIRE(handle_test::read(pair.fd[0], &byte, 1) == 1 && byte == 'e');
    // If watch associated this socket with its IOCP, association with a fresh
    // port now fails. No overlapped work is issued on this cold probe.
    handle_test::NativeGuard port{::CreateIoCompletionPort(INVALID_HANDLE_VALUE, nullptr, 0, 0)};
    REQUIRE(mx::pal::valid_handle(port.handle));
    REQUIRE(::CreateIoCompletionPort(pair.fd[0], port.handle, 123, 0) == port.handle);
#endif
    co_return true;
}

mx::task<bool> ownership_flags() {
    // A readiness observer must not silently make a blocking fd nonblocking.
    for (const bool nonblocking : {false, true}) {
        Pair pair;
        REQUIRE(pair.sockets(nonblocking));
        REQUIRE(handle_test::write(pair.fd[1], "o", 1) == 1);
        {
            FdWatch watch{pair.fd[0], both, Pair::kind};
            REQUIRE(watch.valid() && watch.native_handle() == pair.fd[0]);
            REQUIRE(pair.unchanged());
            REQUIRE(read_only(co_await wait_once(watch, Interest::readable)));
            REQUIRE(pair.unchanged());
            watch.reset();
            watch.reset();
            REQUIRE(!watch.valid() && pair.unchanged());
        }
        {
            FdWatch watch{pair.fd[0], both, Pair::kind};
            REQUIRE(write_only(co_await wait_once(watch, Interest::writable)));
        }
        REQUIRE(pair.unchanged());
        char byte = 0;
        REQUIRE(handle_test::peekless_read(pair.fd[0], &byte, 1) == 1 && byte == 'o');
        pair.close_first();
        // No hidden owning duplicate may keep this socket endpoint alive.
        FdWatch peer{pair.fd[1], Interest::readable, Pair::kind};
        const auto eof = co_await wait_once(peer, Interest::readable);
        // WSAPoll may report only POLLHUP at EOF. Either terminal/read hint
        // permits the caller's recv; writable must remain mask-isolated.
        const bool eof_hint = eof && (has(*eof, ReadyEvents::readable) || has(*eof, ReadyEvents::hangup)) &&
                              !has(*eof, ReadyEvents::writable);
        const auto received = handle_test::peekless_read(pair.fd[1], &byte, 1);
        if (!eof_hint || received != 0) {
            std::fprintf(stderr, "EOF nonblocking=%d mask=%u watch_error=%d recv=%lld native_error=%d\n",
                nonblocking, eof ? static_cast<unsigned>(*eof) : 0u, eof ? 0 : eof.error().value(),
                static_cast<long long>(received),
#if defined(_WIN32)
                received < 0 ? ::WSAGetLastError() : 0
#else
                received < 0 ? errno : 0
#endif
            );
        }
        REQUIRE(eof_hint && received == 0);
#if defined(_WIN32)
        // SO_RCVTIMEO leaves a timed-out connection indeterminate (Winsock's
        // documented contract), so mode probing has a separate disposable pair
        // and is its final I/O. Never use that connection for the EOF oracle.
        Pair mode_pair;
        REQUIRE(mode_pair.sockets(nonblocking));
        REQUIRE(handle_test::write(mode_pair.fd[1], "m", 1) == 1);
        {
            FdWatch mode_watch{mode_pair.fd[0], both, Pair::kind};
            REQUIRE(read_only(co_await wait_once(mode_watch, Interest::readable)));
            REQUIRE(write_only(co_await wait_once(mode_watch, Interest::writable)));
        }
        REQUIRE(handle_test::read(mode_pair.fd[0], &byte, 1) == 1 && byte == 'm');
        // Windows cannot query FIONBIO. On a controller (never a scheduler
        // worker), an empty blocking recv must time out, not return WOULD_BLOCK.
        std::atomic<bool> finished{false};
        int mode_error = 0;
        std::thread probe{[&] {
            const DWORD timeout_ms = 50;
            const auto socket = mx::pal::to_socket(mode_pair.fd[0]);
            if (::setsockopt(socket, SOL_SOCKET, SO_RCVTIMEO,
                             reinterpret_cast<const char*>(&timeout_ms), sizeof(timeout_ms)) == 0) {
                char unused = 0;
                if (::recv(socket, &unused, 1, 0) == SOCKET_ERROR) mode_error = ::WSAGetLastError();
            }
            finished.store(true, std::memory_order_release);
        }};
        while (!finished.load(std::memory_order_acquire)) (void)co_await mx::yield_now();
        probe.join();
        mode_pair.close_first(); // Required after timeout; no further I/O.
        REQUIRE(mode_error == (nonblocking ? WSAEWOULDBLOCK : WSAETIMEDOUT));
#endif
    }
    REQUIRE(co_await socket_subscription_preserved());
    co_return true;
}

mx::task<bool> writable_without_new_edge() {
    Pair pair;
    REQUIRE(pair.sockets());
    FdWatch watch{pair.fd[0], both, Pair::kind};
    for (int repeat = 0; repeat != 128; ++repeat) {
        REQUIRE(write_only(co_await wait_once(watch, Interest::writable)));
    }
    REQUIRE(pair.unchanged());
    co_return true;
}

mx::task<bool> readable_level_and_rearm() {
    Pair pair;
    REQUIRE(pair.sockets());
    FdWatch watch{pair.fd[0], both, Pair::kind};
    REQUIRE(handle_test::write(pair.fd[1], "abc", 3) == 3);
    for (int repeat = 0; repeat != 16; ++repeat) {
        REQUIRE(read_only(co_await wait_once(watch, Interest::readable)));
    }
    char byte = 0;
    REQUIRE(handle_test::read(pair.fd[0], &byte, 1) == 1 && byte == 'a');
    REQUIRE(read_only(co_await wait_once(watch, Interest::readable)));
    char remaining[2]{};
    REQUIRE(handle_test::read(pair.fd[0], remaining, 2) == 2 && remaining[0] == 'b' && remaining[1] == 'c');
    REQUIRE(handle_test::read(pair.fd[0], &byte, 1) == -1 && would_block());

    Observation observation;
    auto admitted = mx::spawn(wait_once(watch, Interest::readable, &observation));
    REQUIRE(admitted);
    auto child = std::move(*admitted);
    const bool armed = co_await pending(child, observation);
    const bool quiet = armed && co_await stays_pending(child);
    const bool sent = quiet && handle_test::write(pair.fd[1], "d", 1) == 1;
    if (!sent) child.cancel();
    const auto result = co_await child;
    REQUIRE(armed && quiet && sent && read_only(result));
    REQUIRE(handle_test::read(pair.fd[0], &byte, 1) == 1 && byte == 'd');
    REQUIRE(pair.unchanged());
    co_return true;
}

mx::task<bool> mask_isolation_and_any() {
    Pair pair;
    REQUIRE(pair.sockets());
    FdWatch watch{pair.fd[0], both, Pair::kind};
    // Read OR write is ANY, not ALL: no readable data exists yet.
    REQUIRE(write_only(co_await wait_once(watch, both)));
    Observation observation;
    auto admitted = mx::spawn(wait_once(watch, Interest::readable, &observation));
    REQUIRE(admitted);
    auto child = std::move(*admitted);
    const bool armed = co_await pending(child, observation);
    const bool quiet = armed && co_await stays_pending(child);
    const bool sent = quiet && handle_test::write(pair.fd[1], "x", 1) == 1;
    if (!sent) child.cancel();
    const auto result = co_await child;
    REQUIRE(armed && quiet && sent && read_only(result));
    const auto combined = co_await wait_once(watch, both);
    REQUIRE(combined && has(*combined, ReadyEvents::readable) && has(*combined, ReadyEvents::writable));
    REQUIRE(write_only(co_await wait_once(watch, Interest::writable)));
    char byte = 0;
    REQUIRE(handle_test::read(pair.fd[0], &byte, 1) == 1 && byte == 'x');

    // Saturate this endpoint's send buffer so the other ANY winner is tested.
    REQUIRE(fill_send_buffer(pair.fd[0]));
    Observation combined_observation;
    auto combined_admission = mx::spawn(wait_once(watch, both, &combined_observation));
    REQUIRE(combined_admission);
    auto combined_child = std::move(*combined_admission);
    const bool combined_armed = co_await pending(combined_child, combined_observation);
    bool single_wait = true;
#if MUXIO_DIAGNOSTICS && (defined(MUXIO_IO_EPOLL) || defined(MUXIO_IO_KQUEUE))
    single_wait = mx::t_runtime->metrics_snapshot().pending_readiness_io == 1;
#endif
    const bool combined_sent = combined_armed && handle_test::write(pair.fd[1], "y", 1) == 1;
    if (!combined_sent) combined_child.cancel();
    const auto read_winner = co_await combined_child;
    REQUIRE(combined_armed && single_wait && combined_sent && read_only(read_winner));
    REQUIRE(handle_test::read(pair.fd[0], &byte, 1) == 1 && byte == 'y');
    REQUIRE(pair.unchanged());
    co_return true;
}

mx::task<bool> pipe_directions() {
#if defined(_WIN32)
    // Native HANDLEs have no socket readiness contract. An auto-reset event
    // catches an implementation that waits on (and consumes) the signal.
    handle_test::NativeGuard event{::CreateEventW(nullptr, FALSE, TRUE, nullptr)};
    REQUIRE(mx::pal::valid_handle(event.handle));
    {
        FdWatch watch{event.handle, both};
        REQUIRE(watch.valid() && watch.kind() == Kind::native);
        for (const auto interest : {Interest::readable, Interest::writable, both}) {
            const auto result = co_await wait_once(watch, interest);
            REQUIRE(!result && result.error() == std::errc::operation_not_supported);
        }
        watch.reset();
        REQUIRE(!watch.valid());
    }
    REQUIRE(::WaitForSingleObject(event.handle, 0) == WAIT_OBJECT_0);
    REQUIRE(::WaitForSingleObject(event.handle, 0) == WAIT_TIMEOUT);
    REQUIRE(::SetEvent(event.handle)); // Still open after reset/destruction.
    REQUIRE(::WaitForSingleObject(event.handle, 0) == WAIT_OBJECT_0);
    handle_test::NativePipe pipe;
    REQUIRE(pipe.open());
    FdWatch native_pipe{pipe.ends[0], both};
    const auto unsupported = co_await wait_once(native_pipe, Interest::readable);
    REQUIRE(!unsupported && unsupported.error() == std::errc::operation_not_supported);
    native_pipe.reset();
#else
    Pair pair;
    REQUIRE(pair.pipe());
    FdWatch reader{pair.fd[0], Interest::readable, Pair::kind};
    FdWatch writer{pair.fd[1], Interest::writable, Pair::kind};
    REQUIRE(write_only(co_await wait_once(writer, Interest::writable)));
    const auto wrong_read = co_await wait_once(reader, Interest::writable);
    const auto wrong_write = co_await wait_once(writer, Interest::readable);
    REQUIRE(!wrong_read && wrong_read.error() == std::errc::invalid_argument);
    REQUIRE(!wrong_write && wrong_write.error() == std::errc::invalid_argument);
    Observation observation;
    auto admitted = mx::spawn(wait_once(reader, Interest::readable, &observation));
    REQUIRE(admitted);
    auto child = std::move(*admitted);
    const bool armed = co_await pending(child, observation);
    const bool sent = armed && handle_test::write(pair.fd[1], "p", 1) == 1;
    if (!sent) child.cancel();
    const auto result = co_await child;
    REQUIRE(armed && sent && read_only(result));
    char byte = 0;
    REQUIRE(handle_test::read(pair.fd[0], &byte, 1) == 1 && byte == 'p');
    reader.reset();
    REQUIRE(pair.unchanged());
    pair.close_first();
    // POLLERR on a pipe writer is observable without issuing a write/SIGPIPE.
    // Terminal hints must survive filtering to the requested direction.
    const auto broken = co_await wait_once(writer, Interest::writable);
    REQUIRE(broken && has(*broken, ReadyEvents::error) && !has(*broken, ReadyEvents::readable));
    writer.reset();
    REQUIRE(::fcntl(pair.fd[1], F_GETFD, 0) == pair.descriptor_flags[1]);
    REQUIRE(handle_test::get_status_flags(pair.fd[1]) == pair.status_flags[1]);
#endif
    co_return true;
}

mx::task<bool> invalid_masks() {
    REQUIRE(handle_test::handle_contract());
    FdWatch empty;
    REQUIRE(!empty.valid());
    const auto invalid_fd = co_await wait_once(empty, Interest::readable);
    REQUIRE(!invalid_fd && invalid_fd.error() == std::errc::bad_file_descriptor);
    Pair pair;
    REQUIRE(pair.sockets());
    FdWatch read_watch{pair.fd[0], Interest::readable, Pair::kind};
    for (const auto invalid : {mx::pal::invalid_handle
#if defined(_WIN32)
                              , INVALID_HANDLE_VALUE
#endif
    }) {
        FdWatch watch{invalid, both, Pair::kind};
        REQUIRE(!watch.valid());
        const auto result = co_await wait_once(watch, Interest::readable);
        REQUIRE(!result && result.error() == std::errc::bad_file_descriptor);
    }
#if defined(_WIN32)
    FdWatch null_native{nullptr, both};
    REQUIRE(!null_native.valid());
    const auto null_result = co_await wait_once(null_native, Interest::readable);
    REQUIRE(!null_result && null_result.error() == std::errc::bad_file_descriptor);
#endif
    FdWatch invalid_kind{pair.fd[1], both, static_cast<Kind>(0x7f)};
    const auto kind_result = co_await wait_once(invalid_kind, Interest::readable);
    REQUIRE(!kind_result && kind_result.error() == std::errc::invalid_argument);
    REQUIRE(read_watch.kind() == Pair::kind);
    const auto zero = static_cast<Interest>(0);
    const auto unknown = static_cast<Interest>(0x80);
    for (const auto mask : {zero, unknown, Interest::readable | unknown, Interest::writable, both}) {
        const auto result = co_await wait_once(read_watch, mask);
        REQUIRE(!result && result.error() == std::errc::invalid_argument);
    }
    for (const auto allowed : {zero, unknown, Interest::readable | unknown}) {
        FdWatch invalid{pair.fd[1], allowed, Pair::kind};
        const auto result = co_await wait_once(invalid, Interest::readable);
        REQUIRE(!result && result.error() == std::errc::invalid_argument);
    }
    FdWatch write_watch{pair.fd[1], Interest::writable, Pair::kind};
    for (const auto mask : {zero, unknown, Interest::writable | unknown, Interest::readable, both}) {
        const auto result = co_await wait_once(write_watch, mask);
        REQUIRE(!result && result.error() == std::errc::invalid_argument);
    }
    REQUIRE(write_only(co_await wait_once(write_watch, Interest::writable)));
    REQUIRE(handle_test::write(pair.fd[1], "v", 1) == 1);
    REQUIRE(read_only(co_await wait_once(read_watch, Interest::readable)));
    char byte = 0;
    REQUIRE(handle_test::read(pair.fd[0], &byte, 1) == 1 && byte == 'v');
    REQUIRE(pair.unchanged());
    co_return true;
}

mx::task<bool> move_cleanup() {
    Pair old_pair;
    Pair new_pair;
    REQUIRE(old_pair.sockets() && new_pair.sockets());
    FdWatch original{old_pair.fd[0], both, Pair::kind};
    REQUIRE(write_only(co_await wait_once(original, Interest::writable)));
    FdWatch destination{std::move(original)};
    REQUIRE(!original.valid() && destination.valid() && destination.native_handle() == old_pair.fd[0]);
    const auto moved_from = co_await wait_once(original, Interest::readable);
    REQUIRE(!moved_from && moved_from.error() == std::errc::bad_file_descriptor);
    Observation observation;
    auto admitted = mx::spawn(wait_once(destination, Interest::readable, &observation));
    REQUIRE(admitted);
    auto child = std::move(*admitted);
    const bool armed = co_await pending(child, observation);
    FdWatch source{new_pair.fd[0], both, Pair::kind};
    destination = std::move(source); // Cancels and retires the old destination's pending wait.
    if (!armed) child.cancel();
    const auto cancelled = co_await child;
    REQUIRE(armed && !cancelled && cancelled.error() == std::errc::operation_canceled);
    REQUIRE(!source.valid() && destination.valid() && destination.native_handle() == new_pair.fd[0]);
    const auto assigned_from = co_await wait_once(source, Interest::readable);
    REQUIRE(!assigned_from && assigned_from.error() == std::errc::bad_file_descriptor);
    REQUIRE(handle_test::write(new_pair.fd[1], "m", 1) == 1);
    REQUIRE(read_only(co_await wait_once(destination, Interest::readable)));
    char byte = 0;
    REQUIRE(handle_test::read(new_pair.fd[0], &byte, 1) == 1 && byte == 'm');
    REQUIRE(old_pair.unchanged() && new_pair.unchanged());
    co_return true;
}

mx::task<bool> duplicate_wait() {
    Pair pair;
    REQUIRE(pair.sockets());
    FdWatch watch{pair.fd[0], both, Pair::kind};
    Observation observation;
    auto admitted = mx::spawn(wait_once(watch, Interest::readable, &observation));
    REQUIRE(admitted);
    auto first = std::move(*admitted);
    const bool armed = co_await pending(first, observation);
    // Even a different direction conflicts with the one logical wait.
    const auto duplicate = co_await wait_once(watch, Interest::writable);
    const bool preserved = !first.done();
    const bool sent = armed && handle_test::write(pair.fd[1], "u", 1) == 1;
    if (!sent) first.cancel();
    const auto result = co_await first;
    REQUIRE(armed && !duplicate && duplicate.error() == std::errc::operation_in_progress);
    REQUIRE(preserved && sent && read_only(result));
    char byte = 0;
    REQUIRE(handle_test::read(pair.fd[0], &byte, 1) == 1 && byte == 'u');
    REQUIRE(write_only(co_await wait_once(watch, Interest::writable)));
    REQUIRE(pair.unchanged());
    co_return true;
}

mx::task<bool> cancellation_reuse() {
    Pair pair;
    REQUIRE(pair.sockets());
    FdWatch watch{pair.fd[0], both, Pair::kind};
    for (int repeat = 0; repeat != 16; ++repeat) {
        Observation observation;
        auto admitted = mx::spawn(wait_once(watch, Interest::readable, &observation));
        REQUIRE(admitted);
        auto child = std::move(*admitted);
        const bool armed = co_await pending(child, observation);
        child.cancel();
        const auto result = co_await child;
        REQUIRE(armed && !result && result.error() == std::errc::operation_canceled);
        REQUIRE(watch.valid() && pair.unchanged());
        REQUIRE(handle_test::write(pair.fd[1], "c", 1) == 1);
        REQUIRE(read_only(co_await wait_once(watch, Interest::readable)));
        char byte = 0;
        REQUIRE(handle_test::read(pair.fd[0], &byte, 1) == 1 && byte == 'c');
        REQUIRE(handle_test::read(pair.fd[0], &byte, 1) == -1 && would_block());
    }
    co_return true;
}

WatchTask race_then_unrelated(FdWatch& watch, Interest interest, Observation& readiness,
                              Observation& unrelated, mx::sync::Event& release, std::atomic<int>& phase) {
    const auto result = co_await wait_once(watch, interest, &readiness);
    phase.store(1, std::memory_order_release);
    // Cancellation is deliberately shielded only for the unrelated wait. A
    // stale readiness wake must not resume it before its own event is set.
    auto shield = co_await mx::cancellation_shield();
    (void)shield;
    auto operation = release.wait();
    const auto released = co_await Observed{operation, unrelated};
    phase.store(released ? 2 : -1, std::memory_order_release);
    co_return result;
}

mx::task<bool> readiness_cancel_race() {
    Pair pair;
    REQUIRE(pair.sockets());
    FdWatch watch{pair.fd[0], both, Pair::kind};
    for (int repeat = 0; repeat != 32; ++repeat) {
        Observation readiness;
        Observation unrelated;
        mx::sync::Event release;
        std::atomic<int> phase{0};
        auto admitted = mx::spawn(race_then_unrelated(
            watch, Interest::readable, readiness, unrelated, release, phase));
        REQUIRE(admitted);
        auto child = std::move(*admitted);
        const bool armed = co_await pending(child, readiness);
        const bool sent = armed && handle_test::write(pair.fd[1], "r", 1) == 1;
        child.cancel();
        if (!sent) watch.reset();
        const bool next_armed = co_await pending(child, unrelated);
        const bool quiet = next_armed && co_await stays_pending(child);
        const bool untouched = phase.load(std::memory_order_acquire) == 1;
        release.set();
        const auto result = co_await child;
        if (!(armed && sent && next_armed && quiet && untouched && phase == 2)) {
            std::fprintf(stderr, "cancel-race repeat=%d armed=%d sent=%d next=%d observed=%d quiet=%d untouched=%d phase=%d mask=%u error=%d\n",
                repeat, armed, sent, next_armed, unrelated.suspended.load(), quiet, untouched, phase.load(),
                result ? static_cast<unsigned>(*result) : 0u, result ? 0 : result.error().value());
        }
        REQUIRE(armed && sent && next_armed && quiet && untouched && phase == 2);
        REQUIRE(read_only(result) || (!result && result.error() == std::errc::operation_canceled));
        char byte = 0;
        REQUIRE(handle_test::read(pair.fd[0], &byte, 1) == 1 && byte == 'r');
        REQUIRE(pair.unchanged());
    }
    co_return true;
}

mx::task<bool> combined_second_wake() {
    Pair pair;
    REQUIRE(pair.sockets());
    FdWatch watch{pair.fd[0], both, Pair::kind};
    for (int repeat = 0; repeat != 8; ++repeat) {
        REQUIRE(fill_send_buffer(pair.fd[0]));
        Observation readiness;
        Observation unrelated;
        mx::sync::Event release;
        std::atomic<int> phase{0};
        auto admitted = mx::spawn(race_then_unrelated(watch, both, readiness, unrelated, release, phase));
        REQUIRE(admitted);
        auto child = std::move(*admitted);
        const bool armed = co_await pending(child, readiness);
        const bool sent = armed && handle_test::write(pair.fd[1], "2", 1) == 1;
        if (!sent) child.cancel();
        const bool event_armed = co_await pending(child, unrelated);
        // Read wins while write is still blocked. Only after the unrelated
        // Event is armed do we create the second direction's readiness edge.
        const bool drained = drain_to_eagain(pair.fd[1]);
        // A zero-delay timer is a reactor-turn barrier, not an arming sleep:
        // process the now-writable fd batch before accepting quiescent evidence.
        const auto reactor_turn = co_await mx::sleep_for(0ns);
        const bool quiet = event_armed && reactor_turn && co_await stays_pending(child);
        const bool untouched = phase.load(std::memory_order_acquire) == 1;
        release.set();
        const auto result = co_await child;
        if (!(armed && sent && event_armed && drained && quiet && untouched && phase == 2)) {
            std::fprintf(stderr, "combined-wake repeat=%d armed=%d sent=%d event=%d observed=%d drained=%d reactor=%d quiet=%d untouched=%d phase=%d mask=%u error=%d\n",
                repeat, armed, sent, event_armed, unrelated.suspended.load(), drained, static_cast<bool>(reactor_turn),
                quiet, untouched, phase.load(), result ? static_cast<unsigned>(*result) : 0u,
                result ? 0 : result.error().value());
        }
        REQUIRE(armed && sent && event_armed && drained && quiet && untouched && phase == 2);
        REQUIRE(read_only(result));
        char byte = 0;
        REQUIRE(handle_test::read(pair.fd[0], &byte, 1) == 1 && byte == '2');
        REQUIRE(pair.unchanged());
    }
    co_return true;
}

mx::task<bool> retire_fd_reuse(bool destroy_watch) {
    Pair old_pair;
    Pair fresh_pair;
    REQUIRE(old_pair.sockets());
#if !defined(_WIN32)
    REQUIRE(fresh_pair.sockets());
#endif
    const Handle reused_number = old_pair.fd[0];
    std::optional<FdWatch> old_watch{std::in_place, reused_number, both, Pair::kind};
    Observation old_observation;
    auto admitted = mx::spawn(wait_once(*old_watch, Interest::readable, &old_observation));
    REQUIRE(admitted);
    auto old_child = std::move(*admitted);
    const bool armed = co_await pending(old_child, old_observation);
    if (!armed) {
        old_child.cancel();
        (void)co_await old_child;
        co_return false;
    }
    if (destroy_watch) old_watch.reset();
    else old_watch->reset();
    const bool retired = (destroy_watch ? !old_watch.has_value() : !old_watch->valid()) && old_pair.unchanged();
    const bool stale_byte = handle_test::write(old_pair.fd[1], "s", 1) == 1;
    old_pair.close_first();
#if defined(_WIN32)
    // Winsock cannot dup2 into a chosen SOCKET value. Retire and close before
    // opening the replacement; do not pretend numeric reuse is deterministic.
    const bool reused = fresh_pair.sockets();
    std::puts("NOTE Windows replacement socket: exact dup2 numeric reuse is POSIX-only");
#else
    const bool reused = ::dup2(fresh_pair.fd[0], reused_number) == reused_number;
    if (reused) ::close(std::exchange(fresh_pair.fd[0], reused_number));
#endif
    // reset/destruction, not joining the old task, is the native fd retirement
    // fence. There is deliberately no coroutine suspension before dup2.
    const bool setup = retired && stale_byte && reused && fresh_pair.snapshot(true);
    if (!setup) {
        old_child.cancel();
        (void)co_await old_child;
        co_return false;
    }

    FdWatch fresh_watch{fresh_pair.fd[0], both, Pair::kind};
    Observation fresh_observation;
    auto next_admitted = mx::spawn(wait_once(fresh_watch, Interest::readable, &fresh_observation));
    if (!next_admitted) {
        old_child.cancel();
        (void)co_await old_child;
        co_return false;
    }
    auto next = std::move(*next_admitted);
    const bool next_armed = co_await pending(next, fresh_observation);
    const auto cancelled = co_await old_child; // Only join after the replacement is registered.
    const bool quiet = next_armed && co_await stays_pending(next);
    const bool sent = quiet && handle_test::write(fresh_pair.fd[1], "n", 1) == 1;
    if (!sent) next.cancel();
    const auto result = co_await next;
    REQUIRE(armed && !cancelled && cancelled.error() == std::errc::operation_canceled);
    REQUIRE(next_armed && quiet && sent && read_only(result));
    char byte = 0;
    REQUIRE(handle_test::read(fresh_pair.fd[0], &byte, 1) == 1 && byte == 'n');
    auto prepared = fresh_watch.wait(Interest::readable);
    fresh_watch.reset();
    const auto prepared_result = co_await prepared;
    REQUIRE(!prepared_result && prepared_result.error() == std::errc::operation_canceled);
    const auto after_reset = co_await wait_once(fresh_watch, Interest::readable);
    REQUIRE(!after_reset && after_reset.error() == std::errc::bad_file_descriptor);
    REQUIRE(fresh_pair.unchanged());
    co_return true;
}

mx::task<bool> reset_fd_reuse() { co_return co_await retire_fd_reuse(false); }
mx::task<bool> destruction_fd_reuse() { co_return co_await retire_fd_reuse(true); }

mx::task<bool> foreign_thread_reset() {
    Pair pair;
    REQUIRE(pair.sockets());
    FdWatch watch{pair.fd[0], both, Pair::kind};
    Observation observation;
    auto admitted = mx::spawn(wait_once(watch, Interest::readable, &observation));
    REQUIRE(admitted);
    auto child = std::move(*admitted);
    const bool armed = co_await pending(child, observation);
    if (!armed) {
        child.cancel();
        (void)co_await child;
        co_return false;
    }
    std::atomic<bool> finished{false};
    // Only reset overlaps the pending await. Object destruction, moves and
    // valid/native_handle access are externally synchronized by joining.
    std::thread resetter{[&watch, &finished] {
        watch.reset();
        finished.store(true, std::memory_order_release);
    }};
    const auto result = co_await child;
    const auto deadline = std::chrono::steady_clock::now() + arm_timeout;
    while (!finished.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < deadline) {
        (void)co_await mx::yield_now();
    }
    resetter.join();
    REQUIRE(!result && result.error() == std::errc::operation_canceled);
    REQUIRE(!watch.valid() && pair.unchanged());
    REQUIRE(handle_test::write(pair.fd[1], "f", 1) == 1);
    char byte = 0;
    REQUIRE(handle_test::read(pair.fd[0], &byte, 1) == 1 && byte == 'f');
    co_return true;
}

template <mx::Awaiter A>
struct StartupObserved {
    A& operation;
    std::atomic<bool>& entered;

    bool await_ready() noexcept { return operation.await_ready(); }
    template <mx::PromiseWithWaker P>
    bool await_suspend(std::coroutine_handle<P> handle) noexcept {
        entered.store(true, std::memory_order_release);
        return operation.await_suspend(handle);
    }
    auto await_resume() noexcept { return operation.await_resume(); }
};

template <mx::Awaiter A>
WatchTask await_prepared(A& operation, std::atomic<bool>& entered) {
    co_return co_await StartupObserved{operation, entered};
}

mx::task<bool> prepared_start_reset_race() {
    Pair pair;
    REQUIRE(pair.sockets());
    for (int repeat = 0; repeat != 16; ++repeat) {
        FdWatch watch{pair.fd[0], both, Pair::kind};
        // Capture state before starting the resetter. The task only accesses
        // this prepared awaiter; watch.wait() never races watch.reset().
        auto prepared = watch.wait(Interest::readable);
        std::atomic<bool> entered{false};
        std::atomic<bool> saw_start{false};
        std::thread resetter{[&] {
            saw_start.store(thread_wait_flag(entered), std::memory_order_release);
            watch.reset(); // May overlap registration/request publication.
        }};
        auto admitted = mx::spawn(await_prepared(prepared, entered));
        if (!admitted) {
            entered.store(true, std::memory_order_release);
            resetter.join();
            co_return false;
        }
        auto child = std::move(*admitted);
        const auto result = co_await child;
        resetter.join(); // Synchronizes all subsequent Watch member access/lifetime.
        REQUIRE(saw_start && !result && result.error() == std::errc::operation_canceled);
        REQUIRE(!watch.valid() && pair.unchanged());
        FdWatch replacement{pair.fd[0], both, Pair::kind};
        REQUIRE(handle_test::write(pair.fd[1], "p", 1) == 1);
        REQUIRE(read_only(co_await wait_once(replacement, Interest::readable)));
        char byte = 0;
        REQUIRE(handle_test::read(pair.fd[0], &byte, 1) == 1 && byte == 'p');
    }
    co_return true;
}

mx::task<bool> duplicate_watch_registration() {
    Pair pair;
    REQUIRE(pair.sockets());
    FdWatch first_watch{pair.fd[0], Interest::readable, Pair::kind};
    Observation observation;
    auto admitted = mx::spawn(wait_once(first_watch, Interest::readable, &observation));
    REQUIRE(admitted);
    auto first = std::move(*admitted);
    const bool armed = co_await pending(first, observation);
    WatchResult duplicate;
    {
        FdWatch second_watch{pair.fd[0], Interest::readable, Pair::kind};
        duplicate = co_await wait_once(second_watch, Interest::readable);
        // Teardown of a rejected kqueue filter must not EV_DELETE the first.
        second_watch.reset();
    }
    const bool preserved = !first.done();
    const bool sent = armed && handle_test::write(pair.fd[1], "k", 1) == 1;
    if (!sent) first.cancel();
    const auto result = co_await first;
    REQUIRE(armed && !duplicate && duplicate.error() == std::errc::operation_in_progress);
    REQUIRE(preserved && sent && read_only(result));
    char byte = 0;
    REQUIRE(handle_test::read(pair.fd[0], &byte, 1) == 1 && byte == 'k');
    REQUIRE(pair.unchanged());
    // The descriptor is already writable: registration admission must precede
    // a successful zero-time readiness probe, even with no in-flight waiter.
    FdWatch ready_first{pair.fd[1], both, Pair::kind};
    REQUIRE(write_only(co_await wait_once(ready_first, Interest::writable)));
    {
        FdWatch ready_duplicate{pair.fd[1], both, Pair::kind};
        const auto rejected = co_await wait_once(ready_duplicate, Interest::writable);
        REQUIRE(!rejected && rejected.error() == std::errc::operation_in_progress);
    }
    REQUIRE(write_only(co_await wait_once(ready_first, Interest::writable)));
    REQUIRE(pair.unchanged());
    co_return true;
}

mx::task<bool> many_socket_waits() {
    // Grow the active snapshot beyond both Winsock's default FD_SETSIZE (64)
    // and the initial poller allocation while earlier waits remain armed.
    constexpr std::size_t count = 96;
    std::array<Pair, count> pairs;
    std::array<std::optional<FdWatch>, count> watches;
    std::array<Observation, count> observations;
    std::array<std::optional<mx::JoinHandle<WatchResult>>, count> children;
    bool setup = true;
    for (std::size_t i = 0; i != count; ++i) {
        if (!pairs[i].sockets()) { setup = false; break; }
        watches[i].emplace(pairs[i].fd[0], both, Pair::kind);
        auto admitted = mx::spawn(wait_once(*watches[i], Interest::readable, &observations[i]));
        if (!admitted) { setup = false; break; }
        children[i].emplace(std::move(*admitted));
        if (!co_await pending(*children[i], observations[i])) { setup = false; break; }
    }
    if (!setup) {
        for (auto& child : children) if (child) child->cancel();
        for (auto& child : children) if (child) (void)co_await *child;
        co_return false;
    }
    std::atomic<bool> reset_finished{false};
    std::thread resetter{[&] {
        for (std::size_t i = 0; i < count; i += 3) watches[i]->reset();
        reset_finished.store(true, std::memory_order_release);
    }};
    bool sent = true;
    for (std::size_t i = 1; i < count; i += 3) children[i]->cancel();
    for (std::size_t i = 2; i < count; i += 3) {
        if (handle_test::write(pairs[i].fd[1], "m", 1) != 1) {
            sent = false;
            children[i]->cancel();
        }
    }
    bool results = true;
    for (std::size_t i = 0; i != count; ++i) {
        const auto result = co_await *children[i];
        if (i % 3 == 2) results = results && read_only(result);
        else results = results && !result && result.error() == std::errc::operation_canceled;
    }
    while (!reset_finished.load(std::memory_order_acquire)) (void)co_await mx::yield_now();
    resetter.join();
    REQUIRE(sent && results);
    for (std::size_t i = 0; i != count; ++i) {
        watches[i]->reset();
        REQUIRE(pairs[i].unchanged());
        FdWatch replacement{pairs[i].fd[0], both, Pair::kind};
        REQUIRE(write_only(co_await wait_once(replacement, Interest::writable)));
        if (i % 3 == 2) {
            char byte = 0;
            REQUIRE(handle_test::read(pairs[i].fd[0], &byte, 1) == 1 && byte == 'm');
        }
    }
    co_return true;
}

using ReadResult = mx::expected<std::size_t, mx::error_code>;

template <mx::TaskValue Owner>
    requires (std::same_as<Owner, mx::io::Fd> || std::same_as<Owner, mx::io::net::TcpStream>)
Owner make_owner(Handle fd) {
    if constexpr (std::same_as<Owner, mx::io::Fd>) return Owner{fd, Pair::kind};
    else return Owner{mx::io::net::Socket{mx::pal::to_socket(fd)}};
}

template <mx::TaskValue Owner>
    requires (std::same_as<Owner, mx::io::Fd> || std::same_as<Owner, mx::io::net::TcpStream>)
mx::task<ReadResult> observed_owner_read(Owner& owner, char& byte, Observation& observation) {
    auto operation = owner.read(&byte, 1);
    co_return co_await Observed{operation, observation};
}

template <mx::TaskValue Owner>
    requires (std::same_as<Owner, mx::io::Fd> || std::same_as<Owner, mx::io::net::TcpStream>)
mx::task<bool> alias_registration() {
#if defined(MUXIO_IO_EPOLL) || defined(MUXIO_IO_KQUEUE)
    for (const bool owner_first : {true, false}) {
        Pair pair;
        REQUIRE(pair.sockets());
        const Handle raw = std::exchange(pair.fd[0], mx::pal::invalid_handle);
        auto owner = make_owner<Owner>(raw);
        FdWatch watch{raw, Interest::readable, Pair::kind};
        Observation observation;
        char consumed = 0;
        if (owner_first) {
            auto admitted = mx::spawn(observed_owner_read(owner, consumed, observation));
            REQUIRE(admitted);
            auto first = std::move(*admitted);
            const bool armed = co_await pending(first, observation);
            const auto duplicate = co_await wait_once(watch, Interest::readable);
            watch.reset(); // Must not delete the owner's original kqueue filter.
            const bool preserved = !first.done();
            const bool sent = armed && handle_test::write(pair.fd[1], "a", 1) == 1;
            if (!sent) first.cancel();
            const auto result = co_await first;
            REQUIRE(armed && !duplicate && duplicate.error() == std::errc::operation_in_progress);
            REQUIRE(preserved && sent && result && *result == 1 && consumed == 'a');
        } else {
            auto admitted = mx::spawn(wait_once(watch, Interest::readable, &observation));
            REQUIRE(admitted);
            auto first = std::move(*admitted);
            const bool armed = co_await pending(first, observation);
            const auto duplicate = co_await owner.read(&consumed, 1);
            const bool preserved = !first.done();
            const bool sent = armed && handle_test::write(pair.fd[1], "a", 1) == 1;
            if (!sent) first.cancel();
            const auto result = co_await first;
            REQUIRE(armed && !duplicate && duplicate.error() == std::errc::operation_in_progress);
            REQUIRE(preserved && sent && read_only(result) && consumed == 0);
            REQUIRE(handle_test::read(raw, &consumed, 1) == 1 && consumed == 'a');
        }
        watch.reset();
        REQUIRE(::fcntl(raw, F_GETFD, 0) == pair.descriptor_flags[0]);
        REQUIRE(handle_test::get_status_flags(raw) == pair.status_flags[0]);
        REQUIRE(::fcntl(pair.fd[1], F_GETFD, 0) == pair.descriptor_flags[1]);
        REQUIRE(handle_test::get_status_flags(pair.fd[1]) == pair.status_flags[1]);
    }
#else
    // Completion requests have no persistent descriptor registration to steal.
    std::puts("SKIP alias registration collision: completion backend");
#endif
    co_return true;
}

mx::task<bool> peer_shutdown_buffered() {
    Pair pair;
    REQUIRE(pair.sockets());
    FdWatch watch{pair.fd[0], both, Pair::kind};
    REQUIRE(handle_test::write(pair.fd[1], "hup", 3) == 3);
    REQUIRE(handle_test::shutdown(pair.fd[1]));
    const auto result = co_await wait_once(watch, Interest::readable);
    REQUIRE(read_only(result) && has(*result, ReadyEvents::hangup));
    const auto repeated = co_await wait_once(watch, Interest::readable);
    REQUIRE(read_only(repeated) && has(*repeated, ReadyEvents::hangup));
    char bytes[3]{};
    REQUIRE(handle_test::read(pair.fd[0], bytes, 3) == 3 && std::string_view(bytes, 3) == "hup");
    REQUIRE(handle_test::read(pair.fd[0], bytes, 1) == 0);
    const auto eof = co_await wait_once(watch, Interest::readable);
    REQUIRE(eof && (has(*eof, ReadyEvents::readable) || has(*eof, ReadyEvents::hangup)));
    REQUIRE(!has(*eof, ReadyEvents::writable) && pair.unchanged());
    co_return true;
}

mx::task<bool> cancel_before_start() {
    Pair pair;
    REQUIRE(pair.sockets());
    REQUIRE(handle_test::write(pair.fd[1], "b", 1) == 1);
    FdWatch watch{pair.fd[0], both, Pair::kind};
    auto admitted = mx::spawn(wait_once(watch, Interest::readable));
    REQUIRE(admitted);
    auto child = std::move(*admitted);
    // This case is registered only for LocalRuntime: no worker can start the
    // submitted task before this synchronous cancellation request.
    child.cancel();
    const auto result = co_await child;
    REQUIRE(!result && result.error() == std::errc::operation_canceled);
    REQUIRE(read_only(co_await wait_once(watch, Interest::readable)));
    char byte = 0;
    REQUIRE(handle_test::read(pair.fd[0], &byte, 1) == 1 && byte == 'b');
    REQUIRE(pair.unchanged());
    co_return true;
}

mx::task<bool> ready_loop(FdWatch& watch, std::atomic<int>& completed) {
    for (int iteration = 0; iteration != 4096; ++iteration) {
        if (!write_only(co_await watch.wait(Interest::writable))) co_return false;
        completed.fetch_add(1, std::memory_order_release);
    }
    co_return true;
}

mx::task<bool> ready_wait_fairness() {
    Pair pair;
    REQUIRE(pair.sockets());
    FdWatch watch{pair.fd[0], both, Pair::kind};
    std::atomic<int> completed{0};
    auto admitted = mx::spawn(ready_loop(watch, completed));
    REQUIRE(admitted);
    auto child = std::move(*admitted);
    const auto yielded = co_await mx::yield_now();
    const int observed = completed.load(std::memory_order_acquire);
    if (!yielded) child.cancel();
    const auto result = co_await child;
    // LocalRuntime proves ready waits actually budget-yield, rather than a
    // sibling making progress on a different OS worker.
    REQUIRE(yielded && observed > 0 && observed < 4096 && result && completed == 4096);
    REQUIRE(pair.unchanged());
    co_return true;
}

mx::task<bool> timeout_composition() {
    Pair pair;
    REQUIRE(pair.sockets());
    FdWatch watch{pair.fd[0], both, Pair::kind};
    const auto expired = co_await mx::timeout(1ms, wait_once(watch, Interest::readable));
    REQUIRE(!expired && expired.error() == std::errc::timed_out);
    REQUIRE(watch.valid() && pair.unchanged());
    REQUIRE(handle_test::write(pair.fd[1], "t", 1) == 1);
    const auto ready = co_await mx::timeout(1h, wait_once(watch, Interest::readable));
    REQUIRE(read_only(ready));
    char byte = 0;
    REQUIRE(handle_test::read(pair.fd[0], &byte, 1) == 1 && byte == 't');
    REQUIRE(handle_test::read(pair.fd[0], &byte, 1) == -1 && would_block());
    const auto expired_again = co_await mx::timeout(1ms, wait_once(watch, Interest::readable));
    REQUIRE(!expired_again && expired_again.error() == std::errc::timed_out);
    REQUIRE(pair.unchanged());
    co_return true;
}

#if MUXIO_TEST_FAULTS
WatchTask shielded_fault_wait(FdWatch& watch, Observation& observation, std::atomic<bool>& exited) {
    auto shield = co_await mx::cancellation_shield();
    (void)shield;
    const auto result = co_await wait_once(watch, Interest::readable, &observation);
    exited.store(!result && result.error() == std::errc::io_error, std::memory_order_release);
    co_return result;
}

mx::task<bool> fault_root(std::atomic<bool>& verified) {
    Pair pair;
    REQUIRE(pair.sockets());
    FdWatch watch{pair.fd[0], both, Pair::kind};
    Observation observation;
    auto admitted = mx::spawn(shielded_fault_wait(watch, observation, verified));
    REQUIRE(admitted);
    auto child = std::move(*admitted);
    if (!co_await pending(child, observation)) {
        watch.reset();
        child.cancel();
        (void)co_await child;
        co_return false;
    }
    mx::t_runtime->events().fail_next_poll(std::errc::io_error);
    const auto result = co_await child;
    verified.store(verified.load(std::memory_order_acquire) && !result &&
                   result.error() == std::errc::io_error && pair.unchanged(), std::memory_order_release);
    co_return true; // block_on must still report the reactor's original error.
}
#endif

using CaseFunction = mx::task<bool> (*)();
enum class Special {
    none, cross_runtime, runtime_teardown, runtime_address_reuse, runtime_reset_race,
    stored_awaiter_lifetime, poller_failure
};
struct TestCase {
    std::string_view name;
    CaseFunction run = nullptr;
    Special special = Special::none;
    bool local_only = false;
};

// Keep these stable names aligned with test/xmake.lua.
constexpr std::array cases{
    TestCase{"ownership_flags", &ownership_flags},
    TestCase{"writable_without_new_edge", &writable_without_new_edge},
    TestCase{"readable_level_and_rearm", &readable_level_and_rearm},
    TestCase{"mask_isolation_and_any", &mask_isolation_and_any},
    TestCase{"pipe_directions", &pipe_directions},
    TestCase{"invalid_masks", &invalid_masks},
    TestCase{"move_cleanup", &move_cleanup},
    TestCase{"duplicate_wait", &duplicate_wait},
    TestCase{"cancellation_reuse", &cancellation_reuse},
    TestCase{"readiness_cancel_race", &readiness_cancel_race},
    TestCase{"combined_second_wake", &combined_second_wake},
    TestCase{"reset_fd_reuse", &reset_fd_reuse},
    TestCase{"destruction_fd_reuse", &destruction_fd_reuse},
    TestCase{"foreign_thread_reset", &foreign_thread_reset},
    TestCase{"prepared_start_reset_race", &prepared_start_reset_race},
    TestCase{"duplicate_watch_registration", &duplicate_watch_registration},
    TestCase{"many_socket_waits", &many_socket_waits},
    TestCase{"fd_alias_registration", &alias_registration<mx::io::Fd>},
    TestCase{"socket_alias_registration", &alias_registration<mx::io::net::TcpStream>},
    TestCase{"peer_shutdown_buffered", &peer_shutdown_buffered},
    TestCase{"timeout_composition", &timeout_composition},
    TestCase{"cross_runtime", nullptr, Special::cross_runtime},
    TestCase{"runtime_teardown", nullptr, Special::runtime_teardown},
    TestCase{"runtime_address_reuse", nullptr, Special::runtime_address_reuse},
    TestCase{"runtime_reset_race", nullptr, Special::runtime_reset_race},
    TestCase{"stored_awaiter_lifetime", nullptr, Special::stored_awaiter_lifetime},
    TestCase{"poller_failure", nullptr, Special::poller_failure},
    TestCase{"cancel_before_start", &cancel_before_start, Special::none, true},
    TestCase{"ready_wait_fairness", &ready_wait_fairness, Special::none, true},
};

template <mx::Scheduler S>
mx::Runtime<S> make_runtime(std::size_t workers) {
    if constexpr (std::same_as<S, mx::LocalScheduler>) return mx::Runtime<S>{};
    else return mx::Runtime<S>{mx::WorkStealingOptions{.worker_threads = workers}};
}

template <mx::Scheduler S>
bool cross_runtime(std::size_t workers) {
    Pair pair;
    if (!pair.sockets()) return false;
    FdWatch watch{pair.fd[0], both, Pair::kind};
    // Both runtime identities stay alive: no accidental address-reuse test.
    auto first = make_runtime<S>(workers);
    auto second = make_runtime<S>(workers);
    const auto bound = first.block_on(wait_once(watch, Interest::writable));
    const auto refused = second.block_on(wait_once(watch, Interest::writable));
    const auto reused = first.block_on(wait_once(watch, Interest::writable));
    watch.reset();
    watch = FdWatch{pair.fd[0], both, Pair::kind};
    const auto rebound = second.block_on(wait_once(watch, Interest::writable));
    return write_only(bound) && !refused && refused.error() == std::errc::operation_not_permitted &&
           write_only(reused) && write_only(rebound) && pair.unchanged();
}

template <mx::Scheduler S>
bool runtime_teardown(std::size_t workers) {
    Pair pair;
    if (!pair.sockets() || handle_test::write(pair.fd[1], "l", 1) != 1) return false;
    for (const bool explicit_reset : {false, true}) {
        std::optional<FdWatch> watch{std::in_place, pair.fd[0], both, Pair::kind};
        {
            auto runtime = make_runtime<S>(workers);
            if (!write_only(runtime.block_on(wait_once(*watch, Interest::writable)))) return false;
        } // Runtime dies first; the idle non-owning watch outlives its reactor.
        if (!pair.unchanged()) return false;
        if (explicit_reset) (*watch).reset();
        watch.reset();
        if (!pair.unchanged()) return false;
    }
    char byte = 0;
    return handle_test::read(pair.fd[0], &byte, 1) == 1 && byte == 'l';
}

template <mx::Scheduler S>
bool runtime_reset_race(std::size_t workers) {
    Pair pair;
    if (!pair.sockets()) return false;
    for (int repeat = 0; repeat != 16; ++repeat) {
        FdWatch watch{pair.fd[0], both, Pair::kind};
        std::optional<mx::Runtime<S>> runtime;
        if constexpr (std::same_as<S, mx::LocalScheduler>) runtime.emplace();
        else runtime.emplace(mx::WorkStealingOptions{.worker_threads = workers});
        if (!write_only(runtime->block_on(wait_once(watch, Interest::writable)))) return false;
        if (runtime->metrics().active_tasks != 0 || runtime->metrics().pending_readiness_io != 0) return false;
        std::atomic<bool> ready{false};
        std::atomic<bool> go{false};
        std::atomic<bool> crossed{false};
        std::thread resetter{[&] {
            ready.store(true, std::memory_order_release);
            crossed.store(thread_wait_flag(go), std::memory_order_release);
            watch.reset();
        }};
        const bool at_gate = thread_wait_flag(ready);
        go.store(true, std::memory_order_release);
        runtime.reset(); // Races service teardown, not any Watch object member.
        resetter.join();
        if (!at_gate || !crossed || watch.valid() || !pair.unchanged()) return false;
        if (handle_test::write(pair.fd[1], "d", 1) != 1) return false;
        char byte = 0;
        if (handle_test::read(pair.fd[0], &byte, 1) != 1 || byte != 'd') return false;
    }
    return true;
}

template <mx::Awaiter A>
mx::task<bool> join_stored_awaiter(A& operation) {
    std::atomic<bool> entered{false};
    auto admitted = mx::spawn(await_prepared(operation, entered));
    REQUIRE(admitted);
    auto child = std::move(*admitted);
    const auto result = co_await child;
    co_return entered && read_only(result);
}

template <mx::Scheduler S>
bool stored_awaiter_lifetime(std::size_t workers) {
    Pair pair;
    if (!pair.sockets() || handle_test::write(pair.fd[1], "a", 1) != 1) return false;
    bool completed = false;
    {
        FdWatch watch{pair.fd[0], both, Pair::kind};
        // Direct prvalue initialization supports a non-movable awaiter. All
        // three stored operations intentionally outlive the Runtime below.
        auto operation = watch.wait(Interest::readable);
        auto never_started = watch.wait(Interest::readable);
        FdWatch empty;
        auto invalid_never_started = empty.wait(Interest::readable);
        (void)never_started;
        (void)invalid_never_started;
        {
            auto runtime = make_runtime<S>(workers);
            const auto result = runtime.block_on(join_stored_awaiter(operation));
            const auto metrics = runtime.metrics();
            completed = result && *result && metrics.active_tasks == 0 && metrics.pending_readiness_io == 0;
        }
        // Free cached coroutine frames, including the child's TaskControl,
        // before the completed awaiter's destructor repeats cleanup. This makes
        // a stale control/cancellation-owner access deterministic under ASan.
        mx::detail::FramePool::release_thread_cache();
    }
    if (!completed || !pair.unchanged()) return false;
    char byte = 0;
    return handle_test::read(pair.fd[0], &byte, 1) == 1 && byte == 'a';
}

template <mx::Scheduler S>
bool runtime_address_reuse(std::size_t workers) {
    Pair pair;
    if (!pair.sockets()) return false;
    FdWatch watch{pair.fd[0], both, Pair::kind};
    // optional::emplace reconstructs Runtime in exactly the same storage. The
    // old service identity must remain distinguishable from this new Runtime.
    std::optional<mx::Runtime<S>> slot;
    const auto construct = [&]() -> mx::Runtime<S>& {
        if constexpr (std::same_as<S, mx::LocalScheduler>) return slot.emplace();
        else return slot.emplace(mx::WorkStealingOptions{.worker_threads = workers});
    };
    auto& first = construct();
    const auto address = reinterpret_cast<std::uintptr_t>(&first);
    const auto bound = first.block_on(wait_once(watch, Interest::writable));
    slot.reset();
    if (!write_only(bound) || !pair.unchanged()) return false;
    auto& replacement = construct();
    const bool same_address = reinterpret_cast<std::uintptr_t>(&replacement) == address;
    const auto refused = replacement.block_on(wait_once(watch, Interest::writable));
    watch.reset();
    watch = FdWatch{pair.fd[0], both, Pair::kind};
    const auto fresh = replacement.block_on(wait_once(watch, Interest::writable));
    return same_address && !refused && refused.error() == std::errc::operation_not_permitted &&
           write_only(fresh) && pair.unchanged();
}

template <mx::Scheduler S>
bool run_case(std::size_t workers, std::string_view scheduler, const TestCase& test) {
    if (test.local_only && scheduler != "local") {
        std::printf("SKIP scheduler=%.*s case=%.*s: deterministic LocalRuntime ordering\n",
                    static_cast<int>(scheduler.size()), scheduler.data(),
                    static_cast<int>(test.name.size()), test.name.data());
        return true;
    }
    std::fprintf(stderr, "BEGIN fd_watch scheduler=%.*s case=%.*s\n",
                 static_cast<int>(scheduler.size()), scheduler.data(),
                 static_cast<int>(test.name.size()), test.name.data());
    bool passed = false;
    if (test.special == Special::cross_runtime) {
        passed = cross_runtime<S>(workers);
    } else if (test.special == Special::runtime_teardown) {
        passed = runtime_teardown<S>(workers);
    } else if (test.special == Special::runtime_address_reuse) {
        passed = runtime_address_reuse<S>(workers);
    } else if (test.special == Special::runtime_reset_race) {
        passed = runtime_reset_race<S>(workers);
    } else if (test.special == Special::stored_awaiter_lifetime) {
        passed = stored_awaiter_lifetime<S>(workers);
    } else if (test.special == Special::poller_failure) {
#if MUXIO_TEST_FAULTS
        auto runtime = make_runtime<S>(workers);
        std::atomic<bool> verified{false};
        const auto result = runtime.block_on(fault_root(verified));
        const auto metrics = runtime.metrics();
        passed = !result && result.error() == std::errc::io_error && verified &&
                 metrics.active_tasks == 0 && metrics.pending_readiness_io == 0;
#else
        std::puts("SKIP poller_failure: requires MUXIO_TEST_FAULTS=1");
        return true;
#endif
    } else {
        auto runtime = make_runtime<S>(workers);
        const auto result = runtime.block_on(test.run());
        const auto metrics = runtime.metrics();
        passed = result && *result && metrics.active_tasks == 0 && metrics.pending_readiness_io == 0;
        if (!result) {
            std::fprintf(stderr, "ERROR category=%s code=%d message=%s\n",
                         result.error().category().name(), result.error().value(),
                         result.error().message().c_str());
        }
    }
    std::printf("RESULT fd_watch scheduler=%.*s case=%.*s status=%s\n",
                static_cast<int>(scheduler.size()), scheduler.data(),
                static_cast<int>(test.name.size()), test.name.data(), passed ? "PASS" : "FAIL");
    std::fflush(stdout);
    return passed;
}

void usage(const char* program) {
    std::fprintf(stderr, "Usage: %s [--scheduler=local|1|4|all] [--case=name|all]\n", program);
    for (const auto& test : cases) {
        std::fprintf(stderr, "  %.*s%s\n", static_cast<int>(test.name.size()), test.name.data(),
                     test.local_only ? " (local only)" : "");
    }
}

} // namespace

int main(int argc, char** argv) {
    std::string_view selected_scheduler = "all";
    std::string_view selected_case = "all";
    for (int i = 1; i != argc; ++i) {
        const std::string_view argument{argv[i]};
        if (argument.starts_with("--scheduler=")) {
            selected_scheduler = argument.substr(std::string_view{"--scheduler="}.size());
        } else if (argument.starts_with("--case=")) {
            selected_case = argument.substr(std::string_view{"--case="}.size());
        } else if (argument == "--help") {
            usage(argv[0]);
            return 0;
        } else {
            usage(argv[0]);
            return 2;
        }
    }
    bool known_case = selected_case == "all";
    for (const auto& test : cases) known_case = known_case || selected_case == test.name;
    if (!known_case || (selected_scheduler != "all" && selected_scheduler != "local" &&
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
    std::printf("FD WATCH TESTS: %d failure(s)\n", failures);
    return failures == 0 ? 0 : 1;
}
