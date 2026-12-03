#pragma once

#include <cstddef>
#include <expected>
#include <memory>
#include <string_view>
#include <utility>

#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/io/backend.hpp>
#include <muxio/io/net/socket.hpp>
#include <muxio/pal/socket.hpp>

namespace muxio::io {

/// Owning asynchronous descriptor. Unlike `net::Socket` it makes no protocol
/// assumption: pipes, pidfds and signalfds use the same read/write/readiness
/// boundary as sockets.
class Fd {
public:
    Fd() noexcept = default;
    explicit Fd(pal::NativeSocket native) noexcept {
        if (native != pal::invalid_socket) {
            state_ = std::make_shared<detail::SocketState>(native);
        }
    }

    Fd(Fd&&) noexcept = default;
    Fd& operator=(Fd&&) noexcept = default;
    Fd(const Fd&) = delete;
    Fd& operator=(const Fd&) = delete;
    ~Fd() { reset(); }

    [[nodiscard]] bool valid() const noexcept {
        return state_ != nullptr &&
               state_->fd.load(std::memory_order_acquire) != pal::invalid_socket;
    }

    [[nodiscard]] pal::NativeSocket native_handle() const noexcept {
        return state_ != nullptr ? state_->fd.load(std::memory_order_acquire)
                                 : pal::invalid_socket;
    }

    /// Atomically take ownership of the descriptor and close it. Once this
    /// returns, no other operation can observe or reuse the descriptor through
    /// this handle; concurrent waiters holding the shared state see it closed.
    void close() noexcept {
        if (state_ != nullptr) {
            std::exchange(state_, nullptr)->close();
        }
    }

    void reset() noexcept { close(); }

    [[nodiscard]] auto read(void* buffer, std::size_t size) const noexcept {
        return detail::submit_read(state_, buffer, size);
    }

    [[nodiscard]] auto write(const void* buffer, std::size_t size) const noexcept {
        return detail::submit_write(state_, buffer, size);
    }

    [[nodiscard]] auto read_exactly(void* buffer, std::size_t size) const
        -> task<std::expected<std::size_t, error_code>> {
        using result_type = std::expected<std::size_t, error_code>;
        std::size_t total = 0;
        auto* bytes = static_cast<char*>(buffer);
        while (total < size) {
            auto n = co_await read(bytes + total, size - total);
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
        std::size_t total = 0;
        const auto* bytes = static_cast<const char*>(buffer);
        while (total < size) {
            auto n = co_await write(bytes + total, size - total);
            if (!n) {
                co_return result_type{fail(n.error())};
            }
            if (*n == 0) {
                co_return result_type{fail(std::errc::broken_pipe)};
            }
            total += *n;
        }
        co_return result_type{total};
    }

    /// Wait until the descriptor is readable. The operation itself is left to
    /// the caller (pidfds are not read as data).
    [[nodiscard]] auto readable() const noexcept {
        return detail::submit_readable(state_);
    }

private:
    std::shared_ptr<detail::SocketStateBase> state_{};
};

} // namespace muxio::io
