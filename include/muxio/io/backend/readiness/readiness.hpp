#pragma once

#include <cerrno>
#include <poll.h>

#include <muxio/core/error.hpp>
#include <muxio/io/backend/readiness.hpp>
#include <muxio/pal/handle.hpp>

namespace muxio::io::detail {
[[nodiscard]] inline short poll_interest(unsigned mask) noexcept {
    short result = static_cast<short>(((mask & 1) ? POLLIN : 0) | ((mask & 2) ? POLLOUT : 0));
#if defined(POLLRDHUP)
    if (mask & 1) result |= POLLRDHUP;
#endif
    return result;
}
[[nodiscard]] inline expected<ReadyEvents, error_code>
probe_watch(pal::NativeHandle native, unsigned mask) noexcept {
    pollfd descriptor{native, poll_interest(mask), 0};
    if (::poll(&descriptor, 1, 0) < 0)
        return fail(error_code{errno, std::generic_category()});
    const auto events = descriptor.revents;
    if (events & POLLNVAL) return fail(std::errc::bad_file_descriptor);
    unsigned result = 0;
    if ((mask & 1) && (events & (POLLIN | POLLPRI))) result |= 1;
    if ((mask & 2) && (events & POLLOUT)) result |= 2;
    if (events & POLLERR) result |= 4;
#if defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || \
    defined(__NetBSD__) || defined(__DragonFly__)
    // BSD/Darwin poll(2) semantics (kqueue-backed on Darwin; pipe_poll on
    // FreeBSD): a broken pipe or write-side EOF reports POLLHUP without POLLOUT,
    // whereas Linux reports POLLOUT|POLLERR. Map a write-side hangup that is
    // neither readable nor writable to the error hint so a write watch wakes to
    // attempt write(2) and observe EPIPE, without ever claiming the broken pipe
    // is writable. Half-closed peers that only shut down their send side still
    // report POLLOUT and are not marked error.
    if ((mask & 2) && (events & POLLHUP) &&
        !(events & (POLLIN | POLLOUT | POLLPRI))) {
        result |= 4;
    }
#endif
    if (events & POLLHUP) result |= 8;
#if defined(POLLRDHUP)
    if (events & POLLRDHUP) result |= 8;
#endif
    return static_cast<ReadyEvents>(result);
}
} // namespace muxio::io::detail
