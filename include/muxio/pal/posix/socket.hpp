#pragma once

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <system_error>
#include <utility>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <muxio/core/error.hpp>
#include <muxio/io/net/endpoint.hpp>

namespace muxio::pal {

using NativeSocket = int;
inline constexpr NativeSocket invalid_socket = -1;

[[nodiscard]] inline auto last_error() noexcept -> error_code {
    return error_code{errno, std::generic_category()};
}

struct SocketAddress {
    sockaddr_in value{};
};

[[nodiscard]] inline auto to_native(io::net::Endpoint endpoint) noexcept -> SocketAddress {
    SocketAddress result{};
    result.value.sin_family = AF_INET;
    result.value.sin_port = htons(endpoint.port());
    const auto& bytes = endpoint.address();
    result.value.sin_addr.s_addr = static_cast<std::uint32_t>(bytes[0]) |
                                   (static_cast<std::uint32_t>(bytes[1]) << 8U) |
                                   (static_cast<std::uint32_t>(bytes[2]) << 16U) |
                                   (static_cast<std::uint32_t>(bytes[3]) << 24U);
    return result;
}

[[nodiscard]] inline auto from_native(const SocketAddress& address) noexcept
    -> io::net::Endpoint {
    const std::uint32_t value = address.value.sin_addr.s_addr;
    return io::net::Endpoint{{static_cast<std::uint8_t>(value),
                              static_cast<std::uint8_t>(value >> 8U),
                              static_cast<std::uint8_t>(value >> 16U),
                              static_cast<std::uint8_t>(value >> 24U)},
                             ntohs(address.value.sin_port)};
}

[[nodiscard]] inline auto tcp_socket() noexcept -> expected<NativeSocket, error_code> {
    const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    return fd >= 0 ? expected<NativeSocket, error_code>{fd} : fail(last_error());
}

inline void close_socket(NativeSocket fd) noexcept {
    if (fd != invalid_socket) {
        ::close(fd);
    }
}

[[nodiscard]] inline auto bind_socket(NativeSocket fd, io::net::Endpoint endpoint) noexcept
    -> status<error_code> {
    auto address = to_native(endpoint);
    return ::bind(fd, reinterpret_cast<sockaddr*>(&address.value), sizeof(address.value)) == 0
               ? status<error_code>{}
               : fail(last_error());
}

[[nodiscard]] inline auto listen_socket(NativeSocket fd, int backlog) noexcept -> status<error_code> {
    return ::listen(fd, backlog) == 0 ? status<error_code>{} : fail(last_error());
}

[[nodiscard]] inline auto local_endpoint(NativeSocket fd) noexcept
    -> expected<io::net::Endpoint, error_code> {
    SocketAddress address{};
    socklen_t length = sizeof(address.value);
    if (::getsockname(fd, reinterpret_cast<sockaddr*>(&address.value), &length) < 0) {
        return fail(last_error());
    }
    return from_native(address);
}

[[nodiscard]] inline auto set_reuse_address(NativeSocket fd) noexcept -> status<error_code> {
    int yes = 1;
    return ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes)) == 0
               ? status<error_code>{}
               : fail(last_error());
}

/// True means connected; false means the connection is in progress.
[[nodiscard]] inline auto start_connect(NativeSocket fd,
                                        io::net::Endpoint endpoint) noexcept
    -> expected<bool, error_code> {
    auto address = to_native(endpoint);
    int result;
    do {
        result = ::connect(fd, reinterpret_cast<sockaddr*>(&address.value),
                           sizeof(address.value));
    } while (result < 0 && errno == EINTR);
    if (result == 0) {
        return true;
    }
    if (errno == EINPROGRESS) {
        return false;
    }
    return fail(last_error());
}

[[nodiscard]] inline auto finish_connect(NativeSocket fd) noexcept -> status<error_code> {
    int error = 0;
    socklen_t size = sizeof(error);
    if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &size) < 0) {
        return fail(last_error());
    }
    return error == 0 ? status<error_code>{} : fail(error_code{error, std::generic_category()});
}

} // namespace muxio::pal
