#pragma once

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <expected>

#include <sys/socket.h>
#include <unistd.h>

#include <muxio/core/error.hpp>
#include <muxio/pal/socket.hpp>

namespace muxio::io::detail {

[[nodiscard]] inline auto last_error() noexcept -> error_code {
    return pal::last_error();
}

[[nodiscard]] inline auto make_nonblocking(pal::NativeSocket) noexcept -> status<error_code> {
    // POSIX TCP sockets are created with SOCK_NONBLOCK and SOCK_CLOEXEC.
    return {};
}

[[nodiscard]] inline auto accept_socket(pal::NativeSocket fd) noexcept
    -> expected<pal::NativeSocket, error_code> {
    for (;;) {
        const int client = ::accept4(fd, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (client >= 0) {
            return client;
        }
        if (errno != EINTR) {
            return fail(pal::last_error());
        }
    }
}

[[nodiscard]] inline auto read_socket(pal::NativeSocket fd, void* buffer,
                                      std::size_t size) noexcept
    -> expected<std::size_t, error_code> {
    for (;;) {
        const ssize_t n = ::read(fd, buffer, size);
        if (n >= 0) {
            return static_cast<std::size_t>(n);
        }
        if (errno != EINTR) {
            return fail(pal::last_error());
        }
    }
}

[[nodiscard]] inline auto write_socket(pal::NativeSocket fd, const void* buffer,
                                       std::size_t size) noexcept
    -> expected<std::size_t, error_code> {
    for (;;) {
        const ssize_t n = ::write(fd, buffer, size);
        if (n >= 0) {
            return static_cast<std::size_t>(n);
        }
        if (errno != EINTR) {
            return fail(pal::last_error());
        }
    }
}

} // namespace muxio::io::detail
