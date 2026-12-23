#pragma once

// POSIX-only PAL. Keep the body inert when an editor parses this header on
// Windows.
#if !defined(_WIN32)

#include <array>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <expected>
#include <string>
#include <system_error>
#include <utility>

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <sys/un.h>
#include <unistd.h>

#include <muxio/core/error.hpp>
#include <muxio/io/net/endpoint.hpp>

namespace muxio::pal {

using NativeSocket = int;
inline constexpr NativeSocket invalid_socket = -1;

[[nodiscard]] inline auto last_error() noexcept -> error_code {
    return error_code{errno, std::generic_category()};
}

/// Opaque native address used by the nonblocking datagram helpers. The length
/// field is reset by every recvfrom attempt.
struct SocketAddress {
    sockaddr_storage storage{};
    socklen_t length = 0;

    [[nodiscard]] sockaddr* addr() noexcept {
        return reinterpret_cast<sockaddr*>(&storage);
    }
    [[nodiscard]] const sockaddr* addr() const noexcept {
        return reinterpret_cast<const sockaddr*>(&storage);
    }
};

[[nodiscard]] inline auto to_native(const io::net::Endpoint& endpoint) noexcept
    -> expected<SocketAddress, error_code> {
    SocketAddress result{};
    if (const auto* v4 = endpoint.as_ipv4(); v4 != nullptr) {
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_port = htons(v4->port());
        std::memcpy(&address.sin_addr, v4->address().data(), v4->address().size());
        std::memcpy(&result.storage, &address, sizeof(address));
        result.length = sizeof(address);
        return result;
    }
    if (const auto* v6 = endpoint.as_ipv6(); v6 != nullptr) {
        sockaddr_in6 address{};
        address.sin6_family = AF_INET6;
        address.sin6_port = htons(v6->port());
        address.sin6_scope_id = v6->scope_id();
        std::memcpy(&address.sin6_addr, v6->address().data(), v6->address().size());
        std::memcpy(&result.storage, &address, sizeof(address));
        result.length = sizeof(address);
        return result;
    }
    const auto* unix_endpoint = endpoint.as_unix();
    if (unix_endpoint == nullptr) {
        return fail(std::errc::address_family_not_supported);
    }
#if !defined(__linux__)
    if (unix_endpoint->is_abstract()) {
        return fail(std::errc::address_family_not_supported);
    }
#endif
    const socklen_t header =
        static_cast<socklen_t>(offsetof(sockaddr_un, sun_path));
    if (unix_endpoint->path().size() + (unix_endpoint->is_abstract() ? 1U : 1U) >
        sizeof(sockaddr_un::sun_path)) {
        return fail(std::errc::filename_too_long);
    }
    sockaddr_un address{};
    address.sun_family = AF_UNIX;
    if (unix_endpoint->is_abstract()) {
        // Linux abstract names start with a NUL byte and are not terminated.
        std::memcpy(address.sun_path + 1, unix_endpoint->path().data(),
                    unix_endpoint->path().size());
        result.length = static_cast<socklen_t>(header + 1 + unix_endpoint->path().size());
    } else {
        std::memcpy(address.sun_path, unix_endpoint->path().data(),
                    unix_endpoint->path().size());
        result.length = static_cast<socklen_t>(header + unix_endpoint->path().size() + 1);
    }
#if defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || \
    defined(__NetBSD__) || defined(__DragonFly__)
    address.sun_len = static_cast<std::uint8_t>(result.length);
#endif
    std::memcpy(&result.storage, &address, sizeof(address));
    return result;
}

[[nodiscard]] inline auto from_native(const sockaddr* address, socklen_t length) noexcept
    -> expected<io::net::Endpoint, error_code> {
    if (address == nullptr || length < sizeof(sa_family_t)) {
        return fail(std::errc::invalid_argument);
    }
    switch (address->sa_family) {
    case AF_INET: {
        if (length < sizeof(sockaddr_in)) {
            return fail(std::errc::invalid_argument);
        }
        const auto* v4 = reinterpret_cast<const sockaddr_in*>(address);
        std::array<std::uint8_t, 4> bytes{};
        std::memcpy(bytes.data(), &v4->sin_addr, bytes.size());
        return io::net::Endpoint{io::net::Ipv4Endpoint{bytes, ntohs(v4->sin_port)}};
    }
    case AF_INET6: {
        if (length < sizeof(sockaddr_in6)) {
            return fail(std::errc::invalid_argument);
        }
        const auto* v6 = reinterpret_cast<const sockaddr_in6*>(address);
        std::array<std::uint8_t, 16> bytes{};
        std::memcpy(bytes.data(), &v6->sin6_addr, bytes.size());
        return io::net::Endpoint{io::net::Ipv6Endpoint{
            bytes, ntohs(v6->sin6_port), v6->sin6_scope_id}};
    }
    case AF_UNIX: {
        const auto header = static_cast<std::size_t>(offsetof(sockaddr_un, sun_path));
        if (length <= header) {
            // An unbound Unix datagram peer has no name.
            return io::net::Endpoint{io::net::UnixEndpoint{}};
        }
        const std::size_t payload = static_cast<std::size_t>(length) - header;
        const auto* unix_address = reinterpret_cast<const sockaddr_un*>(address);
        if (payload > 0 && unix_address->sun_path[0] == '\0') {
            return io::net::Endpoint{io::net::UnixEndpoint{
                std::string{unix_address->sun_path + 1, payload - 1}, true}};
        }
        std::string_view path{unix_address->sun_path,
                              strnlen(unix_address->sun_path, payload)};
        return io::net::Endpoint{io::net::UnixEndpoint{std::string{path}, false}};
    }
    default:
        return fail(std::errc::address_family_not_supported);
    }
}

[[nodiscard]] inline auto from_native(const SocketAddress& address) noexcept
    -> expected<io::net::Endpoint, error_code> {
    return from_native(address.addr(), address.length);
}

[[nodiscard]] inline auto open_socket(int family, int type, int protocol = 0) noexcept
    -> expected<NativeSocket, error_code> {
#if defined(__linux__)
    const int fd = ::socket(family, type | SOCK_NONBLOCK | SOCK_CLOEXEC, protocol);
    if (fd < 0) {
        return fail(last_error());
    }
#else
    const int fd = ::socket(family, type, protocol);
    if (fd < 0) {
        return fail(last_error());
    }
    const int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0 || ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0 ||
        ::fcntl(fd, F_SETFD, FD_CLOEXEC) < 0) {
        const error_code error = last_error();
        ::close(fd);
        return fail(error);
    }
#endif
#if defined(SO_NOSIGPIPE)
    const int yes = 1;
    (void)::setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &yes, sizeof(yes));
#endif
    return fd;
}

[[nodiscard]] inline auto tcp_socket(int family) noexcept
    -> expected<NativeSocket, error_code> {
    return open_socket(family, SOCK_STREAM);
}

[[nodiscard]] inline auto udp_socket(int family) noexcept
    -> expected<NativeSocket, error_code> {
    return open_socket(family, SOCK_DGRAM);
}

inline void close_socket(NativeSocket fd) noexcept {
    if (fd != invalid_socket) {
        ::close(fd);
    }
}

[[nodiscard]] inline auto bind_socket(NativeSocket fd, const io::net::Endpoint& endpoint) noexcept
    -> status<error_code> {
    auto address = to_native(endpoint);
    if (!address) {
        return fail(address.error());
    }
    return ::bind(fd, address->addr(), address->length) == 0
               ? status<error_code>{}
               : fail(last_error());
}

[[nodiscard]] inline auto listen_socket(NativeSocket fd, int backlog) noexcept
    -> status<error_code> {
    return ::listen(fd, backlog) == 0 ? status<error_code>{} : fail(last_error());
}

[[nodiscard]] inline auto local_endpoint(NativeSocket fd) noexcept
    -> expected<io::net::Endpoint, error_code> {
    SocketAddress address{};
    address.length = sizeof(address.storage);
    if (::getsockname(fd, address.addr(), &address.length) < 0) {
        return fail(last_error());
    }
    return from_native(address);
}

[[nodiscard]] inline auto peer_endpoint(NativeSocket fd) noexcept
    -> expected<io::net::Endpoint, error_code> {
    SocketAddress address{};
    address.length = sizeof(address.storage);
    if (::getpeername(fd, address.addr(), &address.length) < 0) {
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

[[nodiscard]] inline auto set_reuse_port(NativeSocket fd) noexcept -> status<error_code> {
#if defined(SO_REUSEPORT)
    int yes = 1;
    return ::setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &yes, sizeof(yes)) == 0
               ? status<error_code>{}
               : fail(last_error());
#else
    return set_reuse_address(fd);
#endif
}

[[nodiscard]] inline auto set_ipv6_only(NativeSocket fd, bool enabled) noexcept
    -> status<error_code> {
    int value = enabled ? 1 : 0;
    return ::setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, &value, sizeof(value)) == 0
               ? status<error_code>{}
               : fail(last_error());
}

[[nodiscard]] inline auto set_nodelay(NativeSocket fd, bool enabled) noexcept
    -> status<error_code> {
    int value = enabled ? 1 : 0;
    return ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &value, sizeof(value)) == 0
               ? status<error_code>{}
               : fail(last_error());
}

[[nodiscard]] inline auto set_keepalive(NativeSocket fd, bool enabled) noexcept
    -> status<error_code> {
    int value = enabled ? 1 : 0;
    return ::setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &value, sizeof(value)) == 0
               ? status<error_code>{}
               : fail(last_error());
}

[[nodiscard]] inline auto set_keepalive(NativeSocket fd, std::chrono::seconds idle,
                                        std::chrono::seconds interval,
                                        int retries) noexcept -> status<error_code> {
    if (auto enabled = set_keepalive(fd, true); !enabled) {
        return enabled;
    }
#if defined(TCP_KEEPIDLE)
    const int idle_seconds = static_cast<int>(idle.count());
    if (::setsockopt(fd, IPPROTO_TCP, TCP_KEEPIDLE, &idle_seconds, sizeof(idle_seconds)) < 0) {
        return fail(last_error());
    }
#elif defined(TCP_KEEPALIVE)
    const int idle_seconds = static_cast<int>(idle.count());
    if (::setsockopt(fd, IPPROTO_TCP, TCP_KEEPALIVE, &idle_seconds, sizeof(idle_seconds)) < 0) {
        return fail(last_error());
    }
#endif
#if defined(TCP_KEEPINTVL)
    const int interval_seconds = static_cast<int>(interval.count());
    if (::setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL, &interval_seconds,
                     sizeof(interval_seconds)) < 0) {
        return fail(last_error());
    }
#endif
#if defined(TCP_KEEPCNT)
    if (::setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT, &retries, sizeof(retries)) < 0) {
        return fail(last_error());
    }
#endif
    return {};
}

[[nodiscard]] inline auto set_linger(NativeSocket fd, bool enabled, int seconds) noexcept
    -> status<error_code> {
    linger value{};
    value.l_onoff = enabled ? 1 : 0;
    value.l_linger = seconds;
    return ::setsockopt(fd, SOL_SOCKET, SO_LINGER, &value, sizeof(value)) == 0
               ? status<error_code>{}
               : fail(last_error());
}

[[nodiscard]] inline auto set_recv_buffer_size(NativeSocket fd, std::size_t bytes) noexcept
    -> status<error_code> {
    const int value = static_cast<int>(bytes);
    return ::setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &value, sizeof(value)) == 0
               ? status<error_code>{}
               : fail(last_error());
}

[[nodiscard]] inline auto set_send_buffer_size(NativeSocket fd, std::size_t bytes) noexcept
    -> status<error_code> {
    const int value = static_cast<int>(bytes);
    return ::setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &value, sizeof(value)) == 0
               ? status<error_code>{}
               : fail(last_error());
}

[[nodiscard]] inline auto set_broadcast(NativeSocket fd, bool enabled) noexcept
    -> status<error_code> {
    int value = enabled ? 1 : 0;
    return ::setsockopt(fd, SOL_SOCKET, SO_BROADCAST, &value, sizeof(value)) == 0
               ? status<error_code>{}
               : fail(last_error());
}

/// `how` is SHUT_RD, SHUT_WR or SHUT_RDWR.
[[nodiscard]] inline auto shutdown_socket(NativeSocket fd, int how) noexcept
    -> status<error_code> {
    if (::shutdown(fd, how) == 0) {
        return {};
    }
    const error_code error = last_error();
    // POSIX specifies ENOTCONN for shutdown(2) on an unconnected socket, and
    // Darwin/FreeBSD also return it after a peer close/disconnect or when the
    // target half is already shut down (unlike Linux's AF_UNIX shutdown).
    // Treat ENOTCONN as an idempotent half-close: the desired shutdown state
    // is already in effect. shutdown(2) itself already rejected bad fds
    // (EBADF) and non-sockets (ENOTSOCK) before reaching ENOTCONN.
    if (error == std::errc::not_connected) {
        return {};
    }
    return fail(error);
}

/// True means connected; false means the connection is in progress.
[[nodiscard]] inline auto start_connect(NativeSocket fd,
                                        const io::net::Endpoint& endpoint) noexcept
    -> expected<bool, error_code> {
    auto address = to_native(endpoint);
    if (!address) {
        return fail(address.error());
    }
    int result;
    do {
        result = ::connect(fd, address->addr(), address->length);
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

/// Synchronous connect for datagram sockets, where no handshake is pending.
[[nodiscard]] inline auto connect_socket(NativeSocket fd,
                                         const io::net::Endpoint& endpoint) noexcept
    -> status<error_code> {
    auto address = to_native(endpoint);
    if (!address) {
        return fail(address.error());
    }
    int result;
    do {
        result = ::connect(fd, address->addr(), address->length);
    } while (result < 0 && errno == EINTR);
    return result == 0 ? status<error_code>{} : fail(last_error());
}

[[nodiscard]] inline auto recv_from_socket(NativeSocket fd, void* buffer, std::size_t size,
                                           SocketAddress* peer) noexcept
    -> expected<std::size_t, error_code> {
    for (;;) {
        peer->length = sizeof(peer->storage);
        const ssize_t n = ::recvfrom(fd, buffer, size, 0, peer->addr(), &peer->length);
        if (n >= 0) {
            return static_cast<std::size_t>(n);
        }
        if (errno != EINTR) {
            return fail(last_error());
        }
    }
}

[[nodiscard]] inline auto send_to_socket(NativeSocket fd, const void* buffer, std::size_t size,
                                         const SocketAddress& peer) noexcept
    -> expected<std::size_t, error_code> {
    for (;;) {
#if defined(MSG_NOSIGNAL)
        constexpr int flags = MSG_NOSIGNAL;
#else
        constexpr int flags = 0;
#endif
        const ssize_t n = ::sendto(fd, buffer, size, flags, peer.addr(), peer.length);
        if (n >= 0) {
            return static_cast<std::size_t>(n);
        }
        if (errno != EINTR) {
            return fail(last_error());
        }
    }
}

[[nodiscard]] inline auto readv_socket(NativeSocket fd, const iovec* buffers, int count) noexcept
    -> expected<std::size_t, error_code> {
    for (;;) {
        const ssize_t n = ::readv(fd, buffers, count);
        if (n >= 0) {
            return static_cast<std::size_t>(n);
        }
        if (errno != EINTR) {
            return fail(last_error());
        }
    }
}

[[nodiscard]] inline auto writev_socket(NativeSocket fd, const iovec* buffers, int count) noexcept
    -> expected<std::size_t, error_code> {
    for (;;) {
#if defined(MSG_NOSIGNAL)
        // MSG_NOSIGNAL keeps a closed peer from raising SIGPIPE. Pipes wrapped
        // by io::Fd fall back to writev on ENOTSOCK.
        msghdr message{};
        message.msg_iov = const_cast<iovec*>(buffers);
        message.msg_iovlen = static_cast<decltype(message.msg_iovlen)>(count);
        ssize_t n = ::sendmsg(fd, &message, MSG_NOSIGNAL);
        if (n < 0 && errno == ENOTSOCK) {
            n = ::writev(fd, buffers, count);
        }
#else
        const ssize_t n = ::writev(fd, buffers, count);
#endif
        if (n >= 0) {
            return static_cast<std::size_t>(n);
        }
        if (errno != EINTR) {
            return fail(last_error());
        }
    }
}

} // namespace muxio::pal

#endif // !defined(_WIN32)
