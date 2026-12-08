#pragma once

// Windows-only PAL. Keep the body inert when an editor parses this header on
// another platform.
#if defined(_WIN32)

#ifndef WIN32_LEAN_AND_MEAN
#  define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#  define NOMINMAX
#endif
#if !defined(_WIN32_WINNT)
#  define _WIN32_WINNT 0x0601
#endif

#include <array>
#include <cerrno>
#include <climits>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <expected>
#include <optional>
#include <string>
#include <system_error>
#include <utility>

#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
#include <mswsock.h>
#include <mstcpip.h>

#include <muxio/core/error.hpp>
#include <muxio/io/net/endpoint.hpp>

namespace muxio::pal {

using NativeSocket = SOCKET;
inline constexpr NativeSocket invalid_socket = INVALID_SOCKET;

namespace detail {

/// Winsock uses its own 10000-series codes. Translate the portable set to
/// std::errc values so callers compare uniformly against `std::errc` on every
/// platform; unmapped codes keep a descriptive Winsock category.
[[nodiscard]] inline auto mapped_errc(int code) noexcept -> std::optional<std::errc> {
    using std::errc;
    switch (code) {
    case WSAEINTR:
        return errc::interrupted;
    case WSAEBADF:
        return errc::bad_file_descriptor;
    case WSAEACCES:
        return errc::permission_denied;
    case WSAEFAULT:
        return errc::bad_address;
    case WSAEINVAL:
        return errc::invalid_argument;
    case WSAEMFILE:
        return errc::too_many_files_open;
    case WSAEWOULDBLOCK:
        return errc::operation_would_block;
    case WSAEINPROGRESS:
    case WSAEALREADY:
        return errc::operation_in_progress;
    case WSAENOTSOCK:
        return errc::not_a_socket;
    case WSAEDESTADDRREQ:
        return errc::destination_address_required;
    case WSAEMSGSIZE:
        return errc::message_size;
    case WSAEPROTOTYPE:
    case WSAEPROTONOSUPPORT:
        return errc::protocol_not_supported;
    case WSAENOPROTOOPT:
    case WSAEOPNOTSUPP:
        return errc::operation_not_supported;
    case WSAESOCKTNOSUPPORT:
    case WSAEAFNOSUPPORT:
        return errc::address_family_not_supported;
    case WSAEADDRINUSE:
        return errc::address_in_use;
    case WSAEADDRNOTAVAIL:
        return errc::address_not_available;
    case WSAENETDOWN:
        return errc::network_down;
    case WSAENETUNREACH:
        return errc::network_unreachable;
    case WSAENETRESET:
    case WSAECONNRESET:
        return errc::connection_reset;
    case WSAENOBUFS:
        return errc::no_buffer_space;
    case WSAEISCONN:
        return errc::already_connected;
    case WSAENOTCONN:
        return errc::not_connected;
    case WSAETIMEDOUT:
        return errc::timed_out;
    case WSAECONNREFUSED:
        return errc::connection_refused;
    case WSAECONNABORTED:
        return errc::connection_aborted;
    case WSAENAMETOOLONG:
        return errc::filename_too_long;
    case WSAEHOSTUNREACH:
    case WSAEHOSTDOWN:
        return errc::host_unreachable;
    case WSA_OPERATION_ABORTED:
        return errc::operation_canceled;
    case WSA_IO_INCOMPLETE:
    case WSA_IO_PENDING:
        return errc::operation_in_progress;
    default:
        return std::nullopt;
    }
}

class WsaCategory final : public std::error_category {
public:
    [[nodiscard]] const char* name() const noexcept override { return "winsock"; }

    [[nodiscard]] auto message(int code) const -> std::string override {
        char* text = nullptr;
        const DWORD length = ::FormatMessageA(
            FORMAT_MESSAGE_ALLOCATE_BUFFER | FORMAT_MESSAGE_FROM_SYSTEM |
                FORMAT_MESSAGE_IGNORE_INSERTS,
            nullptr, static_cast<DWORD>(code),
            MAKELANGID(LANG_NEUTRAL, SUBLANG_DEFAULT),
            reinterpret_cast<char*>(&text), 0, nullptr);
        if (length == 0 || text == nullptr) {
            return "winsock error " + std::to_string(code);
        }
        std::string result{text, length};
        ::LocalFree(text);
        while (!result.empty() &&
               (result.back() == '\n' || result.back() == '\r' || result.back() == ' ')) {
            result.pop_back();
        }
        return result;
    }

    [[nodiscard]] auto default_error_condition(int code) const noexcept
        -> std::error_condition override {
        if (const auto mapped = mapped_errc(code); mapped.has_value()) {
            return std::error_condition{static_cast<int>(*mapped),
                                        std::generic_category()};
        }
        return std::error_condition{code, *this};
    }
};

inline auto wsa_category() noexcept -> const std::error_category& {
    static const WsaCategory category{};
    return category;
}

} // namespace detail

[[nodiscard]] inline auto wsa_error(int code) noexcept -> error_code {
    if (const auto mapped = detail::mapped_errc(code); mapped.has_value()) {
        return std::make_error_code(*mapped);
    }
    return error_code{code, detail::wsa_category()};
}

[[nodiscard]] inline auto last_error() noexcept -> error_code {
    return wsa_error(::WSAGetLastError());
}

/// Winsock startup is process-wide and idempotent. A failed startup is
/// reported by every socket constructor instead of aborting the process.
[[nodiscard]] inline auto ensure_winsock() noexcept -> status<error_code> {
    static const int result = [] {
        WSADATA data{};
        return ::WSAStartup(MAKEWORD(2, 2), &data);
    }();
    if (result != 0) {
        return fail(wsa_error(result));
    }
    return {};
}

struct SocketAddress {
    sockaddr_storage storage{};
    int length = 0;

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
        result.length = static_cast<int>(sizeof(address));
        return result;
    }
    if (const auto* v6 = endpoint.as_ipv6(); v6 != nullptr) {
        sockaddr_in6 address{};
        address.sin6_family = AF_INET6;
        address.sin6_port = htons(v6->port());
        address.sin6_scope_id = v6->scope_id();
        std::memcpy(&address.sin6_addr, v6->address().data(), v6->address().size());
        std::memcpy(&result.storage, &address, sizeof(address));
        result.length = static_cast<int>(sizeof(address));
        return result;
    }
    return fail(std::errc::address_family_not_supported);
}

[[nodiscard]] inline auto from_native(const sockaddr* address, int length) noexcept
    -> expected<io::net::Endpoint, error_code> {
    if (address == nullptr || length < static_cast<int>(sizeof(address->sa_family))) {
        return fail(std::errc::invalid_argument);
    }
    switch (address->sa_family) {
    case AF_INET: {
        if (length < static_cast<int>(sizeof(sockaddr_in))) {
            return fail(std::errc::invalid_argument);
        }
        const auto* v4 = reinterpret_cast<const sockaddr_in*>(address);
        std::array<std::uint8_t, 4> bytes{};
        std::memcpy(bytes.data(), &v4->sin_addr, bytes.size());
        return io::net::Endpoint{io::net::Ipv4Endpoint{bytes, ntohs(v4->sin_port)}};
    }
    case AF_INET6: {
        if (length < static_cast<int>(sizeof(sockaddr_in6))) {
            return fail(std::errc::invalid_argument);
        }
        const auto* v6 = reinterpret_cast<const sockaddr_in6*>(address);
        std::array<std::uint8_t, 16> bytes{};
        std::memcpy(bytes.data(), &v6->sin6_addr, bytes.size());
        return io::net::Endpoint{io::net::Ipv6Endpoint{
            bytes, ntohs(v6->sin6_port), v6->sin6_scope_id}};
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
    if (auto started = ensure_winsock(); !started) {
        return fail(started.error());
    }
    DWORD flags = WSA_FLAG_OVERLAPPED;
#if defined(WSA_FLAG_NO_HANDLE_INHERIT)
    flags |= WSA_FLAG_NO_HANDLE_INHERIT;
#endif
    const SOCKET fd = ::WSASocketW(family, type, protocol, nullptr, 0, flags);
    if (fd == INVALID_SOCKET) {
        return fail(last_error());
    }
    u_long nonblocking = 1;
    if (::ioctlsocket(fd, FIONBIO, &nonblocking) == SOCKET_ERROR) {
        const error_code error = last_error();
        ::closesocket(fd);
        return fail(error);
    }
    ::SetHandleInformation(reinterpret_cast<HANDLE>(fd), HANDLE_FLAG_INHERIT, 0);
    return fd;
}

[[nodiscard]] inline auto tcp_socket(int family) noexcept
    -> expected<NativeSocket, error_code> {
    return open_socket(family, SOCK_STREAM, IPPROTO_TCP);
}

[[nodiscard]] inline auto udp_socket(int family) noexcept
    -> expected<NativeSocket, error_code> {
    return open_socket(family, SOCK_DGRAM, IPPROTO_UDP);
}

inline void close_socket(NativeSocket fd) noexcept {
    if (fd != invalid_socket) {
        ::closesocket(fd);
    }
}

[[nodiscard]] inline auto bind_socket(NativeSocket fd,
                                      const io::net::Endpoint& endpoint) noexcept
    -> status<error_code> {
    auto address = to_native(endpoint);
    if (!address) {
        return fail(address.error());
    }
    return ::bind(fd, address->addr(), address->length) == 0 ? status<error_code>{}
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
    if (::getsockname(fd, address.addr(), &address.length) == SOCKET_ERROR) {
        return fail(last_error());
    }
    return from_native(address);
}

[[nodiscard]] inline auto peer_endpoint(NativeSocket fd) noexcept
    -> expected<io::net::Endpoint, error_code> {
    SocketAddress address{};
    address.length = sizeof(address.storage);
    if (::getpeername(fd, address.addr(), &address.length) == SOCKET_ERROR) {
        return fail(last_error());
    }
    return from_native(address);
}

[[nodiscard]] inline auto set_reuse_address(NativeSocket fd) noexcept -> status<error_code> {
    int yes = 1;
    return ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR,
                        reinterpret_cast<const char*>(&yes), sizeof(yes)) == 0
               ? status<error_code>{}
               : fail(last_error());
}

[[nodiscard]] inline auto set_reuse_port(NativeSocket fd) noexcept -> status<error_code> {
#if defined(SO_REUSEPORT)
    int yes = 1;
    return ::setsockopt(fd, SOL_SOCKET, SO_REUSEPORT,
                        reinterpret_cast<const char*>(&yes), sizeof(yes)) == 0
               ? status<error_code>{}
               : fail(last_error());
#else
    // Winsock has no load-balancing reuse-port option; address reuse is the
    // closest portable contract and keeps the option callable.
    return set_reuse_address(fd);
#endif
}

[[nodiscard]] inline auto set_ipv6_only(NativeSocket fd, bool enabled) noexcept
    -> status<error_code> {
    int value = enabled ? 1 : 0;
    return ::setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY,
                        reinterpret_cast<const char*>(&value), sizeof(value)) == 0
               ? status<error_code>{}
               : fail(last_error());
}

[[nodiscard]] inline auto set_nodelay(NativeSocket fd, bool enabled) noexcept
    -> status<error_code> {
    int value = enabled ? 1 : 0;
    return ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY,
                        reinterpret_cast<const char*>(&value), sizeof(value)) == 0
               ? status<error_code>{}
               : fail(last_error());
}

[[nodiscard]] inline auto set_keepalive(NativeSocket fd, bool enabled) noexcept
    -> status<error_code> {
    int value = enabled ? 1 : 0;
    return ::setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE,
                        reinterpret_cast<const char*>(&value), sizeof(value)) == 0
               ? status<error_code>{}
               : fail(last_error());
}

[[nodiscard]] inline auto set_keepalive(NativeSocket fd, std::chrono::seconds idle,
                                        std::chrono::seconds interval,
                                        int retries) noexcept -> status<error_code> {
    (void)retries;
    tcp_keepalive value{};
    value.onoff = 1;
    value.keepalivetime = static_cast<ULONG>(idle.count() * 1000);
    value.keepaliveinterval = static_cast<ULONG>(interval.count() * 1000);
    DWORD bytes = 0;
    if (::WSAIoctl(fd, SIO_KEEPALIVE_VALS, &value, sizeof(value), nullptr, 0, &bytes,
                   nullptr, nullptr) == SOCKET_ERROR) {
        return fail(last_error());
    }
    return {};
}

[[nodiscard]] inline auto set_linger(NativeSocket fd, bool enabled, int seconds) noexcept
    -> status<error_code> {
    linger value{};
    value.l_onoff = static_cast<u_short>(enabled ? 1 : 0);
    value.l_linger = static_cast<u_short>(seconds);
    return ::setsockopt(fd, SOL_SOCKET, SO_LINGER,
                        reinterpret_cast<const char*>(&value), sizeof(value)) == 0
               ? status<error_code>{}
               : fail(last_error());
}

[[nodiscard]] inline auto set_recv_buffer_size(NativeSocket fd, std::size_t bytes) noexcept
    -> status<error_code> {
    const int value = static_cast<int>(bytes);
    return ::setsockopt(fd, SOL_SOCKET, SO_RCVBUF,
                        reinterpret_cast<const char*>(&value), sizeof(value)) == 0
               ? status<error_code>{}
               : fail(last_error());
}

[[nodiscard]] inline auto set_send_buffer_size(NativeSocket fd, std::size_t bytes) noexcept
    -> status<error_code> {
    const int value = static_cast<int>(bytes);
    return ::setsockopt(fd, SOL_SOCKET, SO_SNDBUF,
                        reinterpret_cast<const char*>(&value), sizeof(value)) == 0
               ? status<error_code>{}
               : fail(last_error());
}

[[nodiscard]] inline auto set_broadcast(NativeSocket fd, bool enabled) noexcept
    -> status<error_code> {
    int value = enabled ? 1 : 0;
    return ::setsockopt(fd, SOL_SOCKET, SO_BROADCAST,
                        reinterpret_cast<const char*>(&value), sizeof(value)) == 0
               ? status<error_code>{}
               : fail(last_error());
}

[[nodiscard]] inline auto shutdown_socket(NativeSocket fd, int how) noexcept
    -> status<error_code> {
    return ::shutdown(fd, how) == 0 ? status<error_code>{} : fail(last_error());
}

/// ConnectEx requires a socket bound to a local wildcard address. The actual
/// connect is submitted by the IOCP backend, so this only prepares the socket
/// and reports "in progress".
[[nodiscard]] inline auto start_connect(NativeSocket fd,
                                        const io::net::Endpoint& endpoint) noexcept
    -> expected<bool, error_code> {
    if (endpoint.is_ipv4()) {
        sockaddr_in local{};
        local.sin_family = AF_INET;
        local.sin_addr.s_addr = htonl(INADDR_ANY);
        local.sin_port = 0;
        if (::bind(fd, reinterpret_cast<const sockaddr*>(&local), sizeof(local)) ==
                SOCKET_ERROR &&
            ::WSAGetLastError() != WSAEINVAL) {
            return fail(last_error());
        }
        return false;
    }
    if (endpoint.is_ipv6()) {
        sockaddr_in6 local{};
        local.sin6_family = AF_INET6;
        local.sin6_addr = in6addr_any;
        local.sin6_port = 0;
        if (::bind(fd, reinterpret_cast<const sockaddr*>(&local), sizeof(local)) ==
                SOCKET_ERROR &&
            ::WSAGetLastError() != WSAEINVAL) {
            return fail(last_error());
        }
        return false;
    }
    return fail(std::errc::address_family_not_supported);
}

[[nodiscard]] inline auto finish_connect(NativeSocket fd) noexcept -> status<error_code> {
    int error = 0;
    int size = sizeof(error);
    if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, reinterpret_cast<char*>(&error), &size) ==
        SOCKET_ERROR) {
        return fail(last_error());
    }
    return error == 0 ? status<error_code>{} : fail(wsa_error(error));
}

[[nodiscard]] inline auto connect_socket(NativeSocket fd,
                                         const io::net::Endpoint& endpoint) noexcept
    -> status<error_code> {
    auto address = to_native(endpoint);
    if (!address) {
        return fail(address.error());
    }
    return ::connect(fd, address->addr(), address->length) == 0 ? status<error_code>{}
                                                                : fail(last_error());
}

[[nodiscard]] inline auto recv_from_socket(NativeSocket fd, void* buffer, std::size_t size,
                                           SocketAddress* peer) noexcept
    -> expected<std::size_t, error_code> {
    if (size > static_cast<std::size_t>(INT_MAX)) {
        return fail(std::errc::message_size);
    }
    for (;;) {
        peer->length = sizeof(peer->storage);
        const int received = ::recvfrom(
            fd, static_cast<char*>(buffer), static_cast<int>(size), 0, peer->addr(),
            &peer->length);
        if (received >= 0) {
            return static_cast<std::size_t>(received);
        }
        if (::WSAGetLastError() != WSAEINTR) {
            return fail(last_error());
        }
    }
}

[[nodiscard]] inline auto send_to_socket(NativeSocket fd, const void* buffer,
                                         std::size_t size,
                                         const SocketAddress& peer) noexcept
    -> expected<std::size_t, error_code> {
    if (size > static_cast<std::size_t>(INT_MAX)) {
        return fail(std::errc::message_size);
    }
    for (;;) {
        const int sent = ::sendto(fd, static_cast<const char*>(buffer),
                                  static_cast<int>(size), 0, peer.addr(), peer.length);
        if (sent >= 0) {
            return static_cast<std::size_t>(sent);
        }
        if (::WSAGetLastError() != WSAEINTR) {
            return fail(last_error());
        }
    }
}

} // namespace muxio::pal

#endif // defined(_WIN32)
