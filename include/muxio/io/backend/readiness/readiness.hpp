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
    if (events & POLLHUP) result |= 8;
#if defined(POLLRDHUP)
    if (events & POLLRDHUP) result |= 8;
#endif
    return static_cast<ReadyEvents>(result);
}
} // namespace muxio::io::detail
