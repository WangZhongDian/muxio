#pragma once

#include <concepts>
#include <cstddef>
#include <expected>
#include <string_view>
#include <utility>

#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/io/backend.hpp>
#include <muxio/io/net/endpoint.hpp>
#include <muxio/io/net/socket.hpp>
#include <muxio/pal/socket.hpp>

namespace muxio::io::net {

struct UdpSocketOptions {
    /// IPv6 sockets accept IPv4-mapped datagrams unless this is set.
    bool ipv6_only = true;
    bool reuse_port = false;
    bool broadcast = false;
};

namespace detail {

[[nodiscard]] inline auto open_udp_socket(const Endpoint& endpoint,
                                          const UdpSocketOptions& options) noexcept
    -> expected<pal::NativeSocket, error_code> {
    int family = 0;
    if (endpoint.is_ipv4()) {
        family = AF_INET;
    } else if (endpoint.is_ipv6()) {
        family = AF_INET6;
    } else {
        return fail(std::errc::address_family_not_supported);
    }
    auto native = pal::udp_socket(family);
    if (!native) {
        return fail(native.error());
    }
    if (family == AF_INET6) {
        if (auto option = pal::set_ipv6_only(*native, options.ipv6_only); !option) {
            pal::close_socket(*native);
            return fail(option.error());
        }
    }
    if (auto option = pal::set_reuse_address(*native); !option) {
        pal::close_socket(*native);
        return fail(option.error());
    }
    if (options.reuse_port) {
        if (auto option = pal::set_reuse_port(*native); !option) {
            pal::close_socket(*native);
            return fail(option.error());
        }
    }
    if (options.broadcast) {
        if (auto option = pal::set_broadcast(*native, true); !option) {
            pal::close_socket(*native);
            return fail(option.error());
        }
    }
    return native;
}

} // namespace detail

/// Nonblocking datagram socket with source-address-aware receives.
class UdpSocket {
public:
    UdpSocket() noexcept = default;
    explicit UdpSocket(Socket socket) noexcept : socket_(std::move(socket)) {}

    [[nodiscard]] static auto bind(Endpoint endpoint, UdpSocketOptions options = {})
        -> expected<UdpSocket, error_code> {
        auto native = detail::open_udp_socket(endpoint, options);
        if (!native) {
            return fail(native.error());
        }
        Socket socket{*native};
        if (auto r = pal::bind_socket(socket.native_handle(), endpoint); !r) {
            return fail(r.error());
        }
        auto local = pal::local_endpoint(socket.native_handle());
        if (!local) {
            return fail(local.error());
        }
        UdpSocket result{std::move(socket)};
        result.endpoint_ = std::move(*local);
        return result;
    }

    [[nodiscard]] static auto bind(Ipv4Endpoint endpoint, UdpSocketOptions options = {})
        -> expected<UdpSocket, error_code> {
        return bind(Endpoint{endpoint}, options);
    }

    [[nodiscard]] static auto bind(Ipv6Endpoint endpoint, UdpSocketOptions options = {})
        -> expected<UdpSocket, error_code> {
        return bind(Endpoint{endpoint}, options);
    }

    [[nodiscard]] bool valid() const noexcept { return socket_.valid(); }
    [[nodiscard]] pal::NativeSocket native_handle() const noexcept {
        return socket_.native_handle();
    }
    void reset() noexcept {
        socket_.reset();
        endpoint_ = {};
    }

    /// Associate a default destination. Datagram connect performs no handshake.
    [[nodiscard]] status<error_code> connect(Endpoint endpoint) noexcept {
        if (!socket_.valid()) {
            return fail(std::errc::bad_file_descriptor);
        }
        return pal::connect_socket(socket_.native_handle(), endpoint);
    }

    [[nodiscard]] auto send(const void* buffer, std::size_t size) const
        -> task<std::expected<std::size_t, error_code>> {
        co_return co_await muxio::io::detail::submit_write(socket_, buffer, size);
    }

    [[nodiscard]] auto send(std::string_view data) const
        -> task<std::expected<std::size_t, error_code>> {
        return send(data.data(), data.size());
    }

    [[nodiscard]] auto recv(void* buffer, std::size_t size) const
        -> task<std::expected<std::size_t, error_code>> {
        co_return co_await muxio::io::detail::submit_read(socket_, buffer, size);
    }

    [[nodiscard]] auto send_to(const void* buffer, std::size_t size, Endpoint peer) const
        -> task<std::expected<std::size_t, error_code>> {
        co_return co_await muxio::io::detail::submit_send_to(socket_, buffer, size, peer);
    }

    [[nodiscard]] auto send_to(std::string_view data, Endpoint peer) const
        -> task<std::expected<std::size_t, error_code>> {
        return send_to(data.data(), data.size(), std::move(peer));
    }

    [[nodiscard]] auto recv_from(void* buffer, std::size_t size) const
        -> task<std::expected<std::pair<std::size_t, Endpoint>, error_code>> {
        using result_type = std::expected<std::pair<std::size_t, Endpoint>, error_code>;
        Endpoint peer{};
        auto received = co_await muxio::io::detail::submit_recv_from(socket_, buffer, size, &peer);
        if (!received) {
            co_return result_type{fail(received.error())};
        }
        co_return result_type{std::pair{*received, std::move(peer)}};
    }

    [[nodiscard]] status<error_code> set_broadcast(bool enabled) const noexcept {
        return option([enabled](pal::NativeSocket fd) {
            return pal::set_broadcast(fd, enabled);
        });
    }

    [[nodiscard]] status<error_code> set_recv_buffer_size(std::size_t bytes) const noexcept {
        return option([bytes](pal::NativeSocket fd) {
            return pal::set_recv_buffer_size(fd, bytes);
        });
    }

    [[nodiscard]] status<error_code> set_send_buffer_size(std::size_t bytes) const noexcept {
        return option([bytes](pal::NativeSocket fd) {
            return pal::set_send_buffer_size(fd, bytes);
        });
    }

    [[nodiscard]] Endpoint local_endpoint() const noexcept { return endpoint_; }
    [[nodiscard]] auto peer_endpoint() const noexcept -> expected<Endpoint, error_code> {
        const pal::NativeSocket fd = socket_.native_handle();
        if (fd == pal::invalid_socket) {
            return fail(std::errc::bad_file_descriptor);
        }
        return pal::peer_endpoint(fd);
    }

private:
    template <typename Fn>
        requires std::invocable<Fn&, pal::NativeSocket>
    [[nodiscard]] status<error_code> option(Fn&& fn) const noexcept {
        const pal::NativeSocket fd = socket_.native_handle();
        if (fd == pal::invalid_socket) {
            return fail(std::errc::bad_file_descriptor);
        }
        return fn(fd);
    }

    Socket socket_{};
    Endpoint endpoint_{};
};

} // namespace muxio::io::net
