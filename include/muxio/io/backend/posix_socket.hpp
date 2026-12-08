#pragma once

// POSIX socket primitives are shared by the epoll, kqueue and io_uring
// backends. Keep the body inert when an editor parses this header on Windows.
#if !defined(_WIN32)

#include <cerrno>
#include <fcntl.h>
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

[[nodiscard]] inline auto accept_socket(pal::NativeSocket fd) noexcept
    -> expected<pal::NativeSocket, error_code> {
#if defined(__linux__)
    for (;;) {
        const int client = ::accept4(fd, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (client >= 0) {
            return client;
        }
        if (errno != EINTR) {
            return fail(pal::last_error());
        }
    }
#else
    int client;
    do {
        client = ::accept(fd, nullptr, nullptr);
    } while (client < 0 && errno == EINTR);
    if (client < 0) {
        return fail(pal::last_error());
    }
    const int flags = ::fcntl(client, F_GETFL, 0);
    if (flags < 0 || ::fcntl(client, F_SETFL, flags | O_NONBLOCK) < 0 ||
        ::fcntl(client, F_SETFD, FD_CLOEXEC) < 0) {
        const error_code error = pal::last_error();
        ::close(client);
        return fail(error);
    }
    return client;
#endif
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
#if defined(MSG_NOSIGNAL)
        // Prefer send() so a closed peer yields EPIPE instead of a process-wide
        // SIGPIPE. io::Fd also wraps pipes, where send() reports ENOTSOCK and
        // the plain write() below is the correct primitive.
        ssize_t n = ::send(fd, buffer, size, MSG_NOSIGNAL);
        if (n < 0 && errno == ENOTSOCK) {
            n = ::write(fd, buffer, size);
        }
#else
        const ssize_t n = ::write(fd, buffer, size);
#endif
        if (n >= 0) {
            return static_cast<std::size_t>(n);
        }
        if (errno != EINTR) {
            return fail(pal::last_error());
        }
    }
}

} // namespace muxio::io::detail

#endif // !defined(_WIN32)
