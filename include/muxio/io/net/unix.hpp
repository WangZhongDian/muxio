#pragma once

#include <concepts>
#include <cstddef>
#include <expected>
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/io/backend.hpp>
#include <muxio/io/net/endpoint.hpp>
#include <muxio/io/net/iovec.hpp>
#include <muxio/io/net/socket.hpp>
#include <muxio/io/net/socket_options.hpp>
#include <muxio/pal/socket.hpp>

namespace muxio::io::net {

/// Nonblocking Unix-domain byte stream (AF_UNIX, SOCK_STREAM).
class UnixStream {
public:
    UnixStream() noexcept = default;
    explicit UnixStream(Socket socket) noexcept : socket_(std::move(socket)) {}

    [[nodiscard]] bool valid() const noexcept { return socket_.valid(); }
    [[nodiscard]] pal::NativeSocket native_handle() const noexcept {
        return socket_.native_handle();
    }
    void reset() noexcept { socket_.reset(); }

    [[nodiscard]] auto read(void* buffer, std::size_t size) const noexcept {
        return muxio::io::detail::submit_read(socket_, buffer, size);
    }
    [[nodiscard]] auto readv(std::span<IoSliceMut> buffers) const noexcept {
        return muxio::io::detail::submit_readv(socket_, buffers);
    }
    [[nodiscard]] auto write(const void* buffer, std::size_t size) const noexcept {
        return muxio::io::detail::submit_write(socket_, buffer, size);
    }
    [[nodiscard]] auto write(std::string_view data) const noexcept {
        return write(data.data(), data.size());
    }
    [[nodiscard]] auto writev(std::span<const IoSlice> buffers) const noexcept {
        return muxio::io::detail::submit_writev(socket_, buffers);
    }

    [[nodiscard]] auto read_exactly(void* buffer, std::size_t size) const
        -> task<std::expected<std::size_t, error_code>> {
        using result_type = std::expected<std::size_t, error_code>;
        std::size_t total = 0;
        auto* p = static_cast<char*>(buffer);
        while (total < size) {
            auto n = co_await read(p + total, size - total);
            if (!n) {
                co_return result_type{fail(n.error())};
            }
            if (*n == 0) {
                co_return result_type{fail(muxio::detail::no_message_available_ec())};
            }
            total += *n;
        }
        co_return result_type{total};
    }

    [[nodiscard]] auto write_all(const void* buffer, std::size_t size) const
        -> task<std::expected<std::size_t, error_code>> {
        using result_type = std::expected<std::size_t, error_code>;
        const auto* p = static_cast<const char*>(buffer);
        std::size_t sent = 0;
        while (sent < size) {
            auto n = co_await write(p + sent, size - sent);
            if (!n) {
                co_return result_type{fail(n.error())};
            }
            if (*n == 0) {
                co_return result_type{fail(std::errc::broken_pipe)};
            }
            sent += *n;
        }
        co_return result_type{sent};
    }

    [[nodiscard]] auto write_all(std::string_view data) const
        -> task<std::expected<std::size_t, error_code>> {
        return write_all(data.data(), data.size());
    }

    [[nodiscard]] status<error_code> shutdown(ShutdownMode mode) const noexcept {
        const pal::NativeSocket fd = socket_.native_handle();
        if (fd == pal::invalid_socket) {
            return fail(std::errc::bad_file_descriptor);
        }
        return pal::shutdown_socket(fd, detail::shutdown_how(mode));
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

    [[nodiscard]] auto local_endpoint() const noexcept -> expected<Endpoint, error_code> {
        return option_value([](pal::NativeSocket fd) { return pal::local_endpoint(fd); });
    }
    [[nodiscard]] auto peer_endpoint() const noexcept -> expected<Endpoint, error_code> {
        return option_value([](pal::NativeSocket fd) { return pal::peer_endpoint(fd); });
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

    template <typename Fn>
        requires std::invocable<Fn&, pal::NativeSocket>
    [[nodiscard]] auto option_value(Fn&& fn) const -> expected<Endpoint, error_code> {
        const pal::NativeSocket fd = socket_.native_handle();
        if (fd == pal::invalid_socket) {
            return fail(std::errc::bad_file_descriptor);
        }
        return fn(fd);
    }

    Socket socket_{};
};

/// Connect to a Unix endpoint. By-value capture keeps a lazy coroutine safe
/// when the caller passes a temporary endpoint.
[[nodiscard]] inline auto connect(UnixEndpoint endpoint)
    -> task<std::expected<UnixStream, error_code>> {
    using result_type = std::expected<UnixStream, error_code>;
    auto native = pal::open_socket(AF_UNIX, SOCK_STREAM);
    if (!native) {
        co_return result_type{fail(native.error())};
    }
    Socket socket{*native};
    auto cancellation = co_await cancellation_point();
    if (!cancellation) {
        co_return result_type{fail(cancellation.error())};
    }
    const Endpoint target{std::move(endpoint)};
    auto started = pal::start_connect(socket.native_handle(), target);
    if (!started) {
        co_return result_type{fail(started.error())};
    }
    if (*started) {
        auto point = co_await cancellation_point();
        if (!point) {
            co_return result_type{fail(point.error())};
        }
    } else {
        auto completed = co_await muxio::io::detail::submit_connect(socket, target);
        if (!completed) {
            co_return result_type{fail(completed.error())};
        }
    }
    co_return result_type{UnixStream{std::move(socket)}};
}

class UnixListener {
public:
    UnixListener() noexcept = default;
    explicit UnixListener(Socket socket) noexcept : socket_(std::move(socket)) {}

    [[nodiscard]] static auto bind(const UnixEndpoint& endpoint, int backlog = 1024)
        -> expected<UnixListener, error_code> {
        auto native = pal::open_socket(AF_UNIX, SOCK_STREAM);
        if (!native) {
            return fail(native.error());
        }
        Socket socket{*native};
        if (auto r = pal::bind_socket(socket.native_handle(), Endpoint{endpoint}); !r) {
            return fail(r.error());
        }
        if (auto r = pal::listen_socket(socket.native_handle(), backlog); !r) {
            return fail(r.error());
        }
        auto local = pal::local_endpoint(socket.native_handle());
        if (!local) {
            return fail(local.error());
        }
        UnixListener listener{std::move(socket)};
        listener.endpoint_ = std::move(*local);
        return listener;
    }

    [[nodiscard]] bool valid() const noexcept { return socket_.valid(); }
    [[nodiscard]] Endpoint local_endpoint() const noexcept { return endpoint_; }
    [[nodiscard]] pal::NativeSocket native_handle() const noexcept {
        return socket_.native_handle();
    }
    void reset() noexcept {
        socket_.reset();
        endpoint_ = {};
    }

    [[nodiscard]] auto accept() const -> task<std::expected<UnixStream, error_code>> {
        using result_type = std::expected<UnixStream, error_code>;
        auto client = co_await muxio::io::detail::submit_accept(socket_);
        if (!client) {
            co_return result_type{fail(client.error())};
        }
        co_return result_type{UnixStream{Socket{static_cast<pal::NativeSocket>(*client)}}};
    }

private:
    Socket socket_{};
    Endpoint endpoint_{};
};

/// Nonblocking Unix-domain datagram socket (AF_UNIX, SOCK_DGRAM).
class UnixDatagram {
public:
    UnixDatagram() noexcept = default;
    explicit UnixDatagram(Socket socket) noexcept : socket_(std::move(socket)) {}

    [[nodiscard]] static auto bind(const UnixEndpoint& endpoint)
        -> expected<UnixDatagram, error_code> {
        auto native = pal::open_socket(AF_UNIX, SOCK_DGRAM);
        if (!native) {
            return fail(native.error());
        }
        Socket socket{*native};
        if (auto r = pal::bind_socket(socket.native_handle(), Endpoint{endpoint}); !r) {
            return fail(r.error());
        }
        auto local = pal::local_endpoint(socket.native_handle());
        if (!local) {
            return fail(local.error());
        }
        UnixDatagram result{std::move(socket)};
        result.endpoint_ = std::move(*local);
        return result;
    }

    [[nodiscard]] bool valid() const noexcept { return socket_.valid(); }
    [[nodiscard]] pal::NativeSocket native_handle() const noexcept {
        return socket_.native_handle();
    }
    void reset() noexcept {
        socket_.reset();
        endpoint_ = {};
    }

    [[nodiscard]] status<error_code> connect(const UnixEndpoint& endpoint) noexcept {
        if (!socket_.valid()) {
            return fail(std::errc::bad_file_descriptor);
        }
        return pal::connect_socket(socket_.native_handle(), Endpoint{endpoint});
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

    [[nodiscard]] auto send_to(const void* buffer, std::size_t size,
                               UnixEndpoint peer) const
        -> task<std::expected<std::size_t, error_code>> {
        co_return co_await muxio::io::detail::submit_send_to(
            socket_, buffer, size, Endpoint{std::move(peer)});
    }

    [[nodiscard]] auto send_to(std::string_view data, UnixEndpoint peer) const
        -> task<std::expected<std::size_t, error_code>> {
        return send_to(data.data(), data.size(), std::move(peer));
    }

    [[nodiscard]] auto recv_from(void* buffer, std::size_t size) const
        -> task<std::expected<std::pair<std::size_t, UnixEndpoint>, error_code>> {
        using result_type =
            std::expected<std::pair<std::size_t, UnixEndpoint>, error_code>;
        Endpoint peer{};
        auto received =
            co_await muxio::io::detail::submit_recv_from(socket_, buffer, size, &peer);
        if (!received) {
            co_return result_type{fail(received.error())};
        }
        const auto* unix_peer = peer.as_unix();
        if (unix_peer == nullptr) {
            co_return result_type{fail(std::errc::protocol_error)};
        }
        co_return result_type{std::pair{*received, *unix_peer}};
    }

    [[nodiscard]] Endpoint local_endpoint() const noexcept { return endpoint_; }

private:
    Socket socket_{};
    Endpoint endpoint_{};
};

} // namespace muxio::io::net
