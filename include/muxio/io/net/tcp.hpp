#pragma once

#include <concepts>
#include <chrono>
#include <cstddef>
#include <expected>
#include <memory>
#include <span>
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

namespace detail {

[[nodiscard]] inline auto open_tcp_socket(const Endpoint& endpoint, bool dual_stack,
                                          bool reuse_port) noexcept
    -> expected<pal::NativeSocket, error_code> {
    int family = 0;
    if (endpoint.is_ipv4()) {
        family = AF_INET;
    } else if (endpoint.is_ipv6()) {
        family = AF_INET6;
    } else {
        return fail(std::errc::address_family_not_supported);
    }
    auto native = pal::tcp_socket(family);
    if (!native) {
        return fail(native.error());
    }
    if (family == AF_INET6) {
        if (auto option = pal::set_ipv6_only(*native, !dual_stack); !option) {
            pal::close_socket(*native);
            return fail(option.error());
        }
    }
    if (auto option = pal::set_reuse_address(*native); !option) {
        pal::close_socket(*native);
        return fail(option.error());
    }
    if (reuse_port) {
        if (auto option = pal::set_reuse_port(*native); !option) {
            pal::close_socket(*native);
            return fail(option.error());
        }
    }
    return native;
}

/// Non-consuming readability hint shared by TcpStream::readable(). Takes the
/// SocketState by value so the underlying registration outlives the stream and
/// never borrows the member function's `this` pointer.
///
/// Ownership rule: there must be exactly one read-side protocol owner driving a
/// stream at a time. Choose either Muxio's read()/readv()/read_exactly() or a
/// non-consuming readable() loop paired with the caller's own non-blocking
/// recv(); never run both concurrently on the same connection (in particular,
/// io_uring permits parallel read requests that are not mutually serialized).
/// Success returns 0 and does not consume data or SO_ERROR: EOF, hangup and
/// socket errors also count as readable, so the next non-blocking recv decides
/// between payload, EOF (0), would-block or an error.
inline auto tcp_readable(std::shared_ptr<muxio::io::detail::SocketStateBase> state)
    -> task<std::expected<std::size_t, error_code>> {
    using result_type = std::expected<std::size_t, error_code>;
    if (state == nullptr) {
        co_return result_type{fail(std::errc::bad_file_descriptor)};
    }
    auto ready = co_await muxio::io::detail::submit_readable(state);
    if (!ready) {
        // Closing/resetting the stream interrupts its pending wait with an
        // already-closed error on some backends; report it uniformly.
        if (state->fd.load(std::memory_order_acquire) == pal::invalid_socket) {
            co_return result_type{fail(std::errc::bad_file_descriptor)};
        }
        co_return result_type{fail(ready.error())};
    }
    co_return result_type{std::size_t{0}};
}

} // namespace detail

/// Independent write side of a split TCP stream. The shared socket state keeps
/// the persistent reactor registration alive until both halves are destroyed.
class TcpWriteHalf {
public:
    TcpWriteHalf() noexcept = default;
    explicit TcpWriteHalf(std::shared_ptr<muxio::io::detail::SocketStateBase> state) noexcept
        : state_(std::move(state)) {}

    TcpWriteHalf(TcpWriteHalf&&) noexcept = default;
    TcpWriteHalf& operator=(TcpWriteHalf&&) noexcept = default;
    TcpWriteHalf(const TcpWriteHalf&) = delete;
    TcpWriteHalf& operator=(const TcpWriteHalf&) = delete;

    [[nodiscard]] bool valid() const noexcept { return state_ != nullptr; }

    [[nodiscard]] auto write(const void* buffer, std::size_t size) const noexcept {
        return muxio::io::detail::submit_write(state_, buffer, size);
    }

    [[nodiscard]] auto write(std::string_view data) const noexcept {
        return write(data.data(), data.size());
    }

    [[nodiscard]] auto writev(std::span<const IoSlice> buffers) const noexcept {
        return muxio::io::detail::submit_writev(state_, buffers);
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

private:
    std::shared_ptr<muxio::io::detail::SocketStateBase> state_{};
};

/// Independent read side of a split TCP stream.
class TcpReadHalf {
public:
    TcpReadHalf() noexcept = default;
    explicit TcpReadHalf(std::shared_ptr<muxio::io::detail::SocketStateBase> state) noexcept
        : state_(std::move(state)) {}

    TcpReadHalf(TcpReadHalf&&) noexcept = default;
    TcpReadHalf& operator=(TcpReadHalf&&) noexcept = default;
    TcpReadHalf(const TcpReadHalf&) = delete;
    TcpReadHalf& operator=(const TcpReadHalf&) = delete;

    [[nodiscard]] bool valid() const noexcept { return state_ != nullptr; }

    [[nodiscard]] auto read(void* buffer, std::size_t size) const noexcept {
        return muxio::io::detail::submit_read(state_, buffer, size);
    }

    [[nodiscard]] auto readv(std::span<IoSliceMut> buffers) const noexcept {
        return muxio::io::detail::submit_readv(state_, buffers);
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

private:
    std::shared_ptr<muxio::io::detail::SocketStateBase> state_{};
};

/// Nonblocking TCP byte stream. read() returns zero for an orderly shutdown.
class TcpStream {
public:
    TcpStream() noexcept = default;
    explicit TcpStream(Socket socket) noexcept : socket_(std::move(socket)) {}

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

    /// Non-consuming readiness hint for external non-blocking protocols (e.g.
    /// TLS). Returns 0 on readability, EOF, hangup or pending socket error,
    /// without reading data or consuming SO_ERROR; follow up with a nonblocking
    /// recv(). Do not concurrently run stream.read*() and raw recv(), and do not
    /// attach a separate FdWatch to native_handle(). Single-owner read protocol
    /// required; Muxio read*() racing readable() is not supported on io_uring.
    [[nodiscard]] auto readable() const noexcept
        -> task<std::expected<std::size_t, error_code>> {
        return detail::tcp_readable(socket_.state());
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

    [[nodiscard]] auto write_all(std::string_view data)
        const -> task<std::expected<std::size_t, error_code>> {
        return write_all(data.data(), data.size());
    }

    [[nodiscard]] status<error_code> set_nodelay(bool enabled) const noexcept {
        return option([enabled](pal::NativeSocket fd) {
            return pal::set_nodelay(fd, enabled);
        });
    }

    [[nodiscard]] status<error_code> set_keepalive(bool enabled) const noexcept {
        return option([enabled](pal::NativeSocket fd) {
            return pal::set_keepalive(fd, enabled);
        });
    }

    [[nodiscard]] status<error_code> set_keepalive(KeepAliveOptions options) const noexcept {
        return option([options](pal::NativeSocket fd) {
            return pal::set_keepalive(fd, options.idle, options.interval, options.retries);
        });
    }

    [[nodiscard]] status<error_code> set_linger(bool enabled, int seconds) const noexcept {
        return option([enabled, seconds](pal::NativeSocket fd) {
            return pal::set_linger(fd, enabled, seconds);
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

    [[nodiscard]] status<error_code> shutdown(ShutdownMode mode) const noexcept {
        return option([mode](pal::NativeSocket fd) {
            return pal::shutdown_socket(fd, detail::shutdown_how(mode));
        });
    }

    [[nodiscard]] auto local_endpoint() const noexcept
        -> expected<Endpoint, error_code> {
        return option_value([](pal::NativeSocket fd) { return pal::local_endpoint(fd); });
    }

    [[nodiscard]] auto peer_endpoint() const noexcept
        -> expected<Endpoint, error_code> {
        return option_value([](pal::NativeSocket fd) { return pal::peer_endpoint(fd); });
    }

    /// Split the stream into independent read and write halves sharing one
    /// persistent registration. The original stream becomes empty.
    [[nodiscard]] auto split() && noexcept
        -> std::pair<TcpReadHalf, TcpWriteHalf> {
        auto state = socket_.share();
        auto read_state = state;
        return {TcpReadHalf{std::move(read_state)}, TcpWriteHalf{std::move(state)}};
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
    [[nodiscard]] auto option_value(Fn&& fn) const
        -> expected<Endpoint, error_code> {
        const pal::NativeSocket fd = socket_.native_handle();
        if (fd == pal::invalid_socket) {
            return fail(std::errc::bad_file_descriptor);
        }
        return fn(fd);
    }

    Socket socket_{};
};

class TcpListener {
public:
    TcpListener() noexcept = default;
    explicit TcpListener(Socket socket) noexcept : socket_(std::move(socket)) {}

    [[nodiscard]] static auto bind(Endpoint endpoint,
                                   TcpListenerOptions options = {})
        -> expected<TcpListener, error_code> {
        auto native = detail::open_tcp_socket(endpoint, options.dual_stack,
                                               options.reuse_port);
        if (!native) {
            return fail(native.error());
        }
        Socket socket{*native};
        if (auto r = pal::bind_socket(socket.native_handle(), endpoint); !r) {
            return fail(r.error());
        }
        if (auto r = pal::listen_socket(socket.native_handle(), options.backlog); !r) {
            return fail(r.error());
        }
        auto local = pal::local_endpoint(socket.native_handle());
        if (!local) {
            return fail(local.error());
        }
        TcpListener listener{std::move(socket)};
        listener.endpoint_ = std::move(*local);
        return listener;
    }

    [[nodiscard]] static auto bind(Ipv4Endpoint endpoint,
                                   TcpListenerOptions options = {})
        -> expected<TcpListener, error_code> {
        return bind(Endpoint{endpoint}, options);
    }

    [[nodiscard]] static auto bind(Ipv6Endpoint endpoint,
                                   TcpListenerOptions options = {})
        -> expected<TcpListener, error_code> {
        return bind(Endpoint{endpoint}, options);
    }

    [[nodiscard]] static auto bind(std::uint16_t port, int backlog = 1024)
        -> expected<TcpListener, error_code> {
        return bind(Ipv4Endpoint::loopback(port), TcpListenerOptions{.backlog = backlog});
    }

    [[nodiscard]] Endpoint local_endpoint() const noexcept { return endpoint_; }
    [[nodiscard]] std::uint16_t local_port() const noexcept { return endpoint_.port(); }
    [[nodiscard]] pal::NativeSocket native_handle() const noexcept {
        return socket_.native_handle();
    }
    void reset() noexcept {
        socket_.reset();
        endpoint_ = {};
    }

    [[nodiscard]] auto accept() const
        -> task<std::expected<TcpStream, error_code>> {
        using result_type = std::expected<TcpStream, error_code>;
        auto client = co_await muxio::io::detail::submit_accept(socket_);
        if (!client) {
            co_return result_type{fail(client.error())};
        }
        co_return result_type{TcpStream{Socket{static_cast<pal::NativeSocket>(*client)}}};
    }

private:
    Socket socket_{};
    Endpoint endpoint_{};
};

/// Connect to a numeric endpoint. The endpoint is captured by value: this is a
/// lazy coroutine, so a reference parameter would dangle when the caller passes
/// a temporary that dies before the first poll.
[[nodiscard]] inline auto connect(Endpoint endpoint)
    -> task<std::expected<TcpStream, error_code>> {
    using result_type = std::expected<TcpStream, error_code>;
    if (endpoint.is_unix()) {
        co_return result_type{fail(std::errc::address_family_not_supported)};
    }
    auto native = detail::open_tcp_socket(endpoint, false, false);
    if (!native) {
        co_return result_type{fail(native.error())};
    }
    Socket socket{*native};
    auto cancellation = co_await cancellation_point();
    if (!cancellation) {
        co_return result_type{fail(cancellation.error())};
    }
    auto started = pal::start_connect(socket.native_handle(), endpoint);
    if (!started) {
        co_return result_type{fail(started.error())};
    }
    if (*started) {
        // An immediately successful connect is an always-ready path; keep it
        // inside the cooperative budget and give a pending cancellation a
        // chance to close the freshly created socket.
        auto point = co_await cancellation_point();
        if (!point) {
            co_return result_type{fail(point.error())};
        }
    } else {
        auto completed = co_await muxio::io::detail::submit_connect(socket, endpoint);
        if (!completed) {
            co_return result_type{fail(completed.error())};
        }
    }
    co_return result_type{TcpStream{std::move(socket)}};
}

} // namespace muxio::io::net
