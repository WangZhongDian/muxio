#pragma once

#if defined(_WIN32)
#include <muxio/core/error.hpp>
#include <muxio/io/backend/readiness.hpp>
#include <muxio/pal/handle.hpp>

namespace muxio::io::detail {
[[nodiscard]] inline short poll_interest(unsigned mask) noexcept {
    return static_cast<short>(((mask & 1) ? POLLRDNORM : 0) | ((mask & 2) ? POLLWRNORM : 0));
}
[[nodiscard]] inline expected<ReadyEvents, error_code>
watch_events(short events, unsigned mask) noexcept {
    if (events & POLLNVAL) return fail(std::errc::bad_file_descriptor);
    unsigned result = 0;
    if ((mask & 1) && (events & (POLLRDNORM | POLLRDBAND))) result |= 1;
    if ((mask & 2) && (events & POLLWRNORM)) result |= 2;
    if (events & POLLERR) result |= 4;
    if (events & POLLHUP) result |= 8;
    return static_cast<ReadyEvents>(result);
}
[[nodiscard]] inline expected<ReadyEvents, error_code>
probe_watch(pal::NativeHandle native, unsigned mask) noexcept {
    WSAPOLLFD descriptor{pal::to_socket(native), poll_interest(mask), 0};
    if (::WSAPoll(&descriptor, 1, 0) == SOCKET_ERROR) return fail(pal::last_error());
    return watch_events(descriptor.revents, mask);
}
} // namespace muxio::io::detail
#endif
