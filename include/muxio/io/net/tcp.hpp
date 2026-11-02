#pragma once

#include <cstddef>
#include <expected>
#include <string>
#include <string_view>
#include <utility>

#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/io/backend.hpp>
#include <muxio/io/net/endpoint.hpp>
#include <muxio/io/net/socket.hpp>
#include <muxio/pal/socket.hpp>

namespace muxio::io::net {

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

    /// Read through the delimiter. Bytes after it remain buffered in this
    /// operation and are prepended to the next read_until call on this stream.
    [[nodiscard]] auto read_until(char delimiter, std::size_t limit = 64 * 1024)
        -> task<std::expected<std::string, error_code>> {
        using result_type = std::expected<std::string, error_code>;
        char buffer[4096];
        while (true) {
            if (const std::size_t position = buffered_.find(delimiter);
                position != std::string::npos) {
                if (position + 1 > limit) {
                    co_return result_type{fail(std::errc::message_size)};
                }
                std::string result = buffered_.substr(0, position + 1);
                buffered_.erase(0, position + 1);
                co_return result_type{std::move(result)};
            }
            if (buffered_.size() >= limit) {
                co_return result_type{fail(std::errc::message_size)};
            }
            // Delimiter and subsequent bytes may share a packet; retaining
            // that suffix is required for correct message framing. `limit`
            // bounds the returned message, not the socket's read size.
            const std::size_t want = sizeof(buffer);
            auto n = co_await read(buffer, want);
            if (!n) {
                co_return result_type{fail(n.error())};
            }
            if (*n == 0) {
                co_return result_type{fail(std::errc::no_message_available)};
            }
            buffered_.append(buffer, *n);
        }
    }

private:
    Socket socket_{};
    std::string buffered_{};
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
