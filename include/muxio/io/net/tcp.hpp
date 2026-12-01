#pragma once

#include <cstddef>
#include <expected>
#include <memory>
#include <string_view>
#include <utility>

#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/io/backend.hpp>
#include <muxio/io/net/endpoint.hpp>
#include <muxio/io/net/socket.hpp>
#include <muxio/pal/socket.hpp>

namespace muxio::io::net {

/// Independent write side of a split TCP stream. The shared socket state keeps
/// the persistent reactor registration alive until both halves are destroyed.
class TcpWriteHalf {
public:
    TcpWriteHalf() noexcept = default;
    explicit TcpWriteHalf(std::shared_ptr<detail::SocketStateBase> state) noexcept
        : state_(std::move(state)) {}

    TcpWriteHalf(TcpWriteHalf&&) noexcept = default;
    TcpWriteHalf& operator=(TcpWriteHalf&&) noexcept = default;
    TcpWriteHalf(const TcpWriteHalf&) = delete;
    TcpWriteHalf& operator=(const TcpWriteHalf&) = delete;

    [[nodiscard]] bool valid() const noexcept { return state_ != nullptr; }

    [[nodiscard]] auto write(const void* buffer, std::size_t size) const noexcept {
        return detail::submit_write(state_, buffer, size);
    }

    [[nodiscard]] auto write(std::string_view data) const noexcept {
        return write(data.data(), data.size());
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
    std::shared_ptr<detail::SocketStateBase> state_{};
};

/// Independent read side of a split TCP stream.
class TcpReadHalf {
public:
    TcpReadHalf() noexcept = default;
    explicit TcpReadHalf(std::shared_ptr<detail::SocketStateBase> state) noexcept
        : state_(std::move(state)) {}

    TcpReadHalf(TcpReadHalf&&) noexcept = default;
    TcpReadHalf& operator=(TcpReadHalf&&) noexcept = default;
    TcpReadHalf(const TcpReadHalf&) = delete;
    TcpReadHalf& operator=(const TcpReadHalf&) = delete;

    [[nodiscard]] bool valid() const noexcept { return state_ != nullptr; }

    [[nodiscard]] auto read(void* buffer, std::size_t size) const noexcept {
        return detail::submit_read(state_, buffer, size);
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
                co_return result_type{fail(std::errc::no_message_available)};
            }
            total += *n;
        }
        co_return result_type{total};
    }

private:
    std::shared_ptr<detail::SocketStateBase> state_{};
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
        return detail::submit_read(socket_, buffer, size);
    }

    [[nodiscard]] auto write(const void* buffer, std::size_t size) const noexcept {
        return detail::submit_write(socket_, buffer, size);
    }

    [[nodiscard]] auto write(std::string_view data) const noexcept {
        return write(data.data(), data.size());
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
                co_return result_type{fail(std::errc::no_message_available)};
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

    /// Split the stream into independent read and write halves sharing one
    /// persistent registration. The original stream becomes empty.
    [[nodiscard]] auto split() && noexcept
        -> std::pair<TcpReadHalf, TcpWriteHalf> {
        auto state = socket_.share();
        auto read_state = state;
        return {TcpReadHalf{std::move(read_state)}, TcpWriteHalf{std::move(state)}};
    }

private:
    Socket socket_{};
};

class TcpListener {
public:
    TcpListener() noexcept = default;
    explicit TcpListener(Socket socket) noexcept : socket_(std::move(socket)) {}

    [[nodiscard]] static auto bind(Endpoint endpoint, int backlog = SOMAXCONN)
        -> expected<TcpListener, error_code> {
        auto native = pal::tcp_socket();
        if (!native) {
            return fail(native.error());
        }
        Socket socket{*native};
        if (auto r = pal::set_reuse_address(socket.native_handle()); !r) {
            return fail(r.error());
        }
        if (auto r = pal::bind_socket(socket.native_handle(), endpoint); !r) {
            return fail(r.error());
        }
        if (auto r = pal::listen_socket(socket.native_handle(), backlog); !r) {
            return fail(r.error());
        }
        auto local = pal::local_endpoint(socket.native_handle());
        if (!local) {
            return fail(local.error());
        }
        TcpListener listener{std::move(socket)};
        listener.endpoint_ = *local;
        return listener;
    }

    [[nodiscard]] static auto bind(std::uint16_t port, int backlog = SOMAXCONN)
        -> expected<TcpListener, error_code> {
        return bind(Endpoint::loopback(port), backlog);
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
        auto client = co_await detail::submit_accept(socket_);
        if (!client) {
            co_return result_type{fail(client.error())};
        }
        co_return result_type{TcpStream{Socket{static_cast<pal::NativeSocket>(*client)}}};
    }

private:
    Socket socket_{};
    Endpoint endpoint_{};
};

[[nodiscard]] inline auto connect(Endpoint endpoint)
    -> task<std::expected<TcpStream, error_code>> {
    using result_type = std::expected<TcpStream, error_code>;
    auto native = pal::tcp_socket();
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
    if (!*started) {
        auto completed = co_await detail::submit_connect(socket);
        if (!completed) {
            co_return result_type{fail(completed.error())};
        }
    }
    co_return result_type{TcpStream{std::move(socket)}};
}

[[nodiscard]] inline auto connect(std::string_view address)
    -> task<std::expected<TcpStream, error_code>> {
    using result_type = std::expected<TcpStream, error_code>;
    auto endpoint = Endpoint::parse(address);
    if (!endpoint) {
        co_return result_type{fail(endpoint.error())};
    }
    auto connected = co_await connect(*endpoint);
    if (!connected) {
        co_return result_type{fail(connected.error())};
    }
    co_return result_type{std::move(*connected)};
}

} // namespace muxio::io::net
