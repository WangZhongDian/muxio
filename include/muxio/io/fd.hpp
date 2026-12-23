#pragma once

#include <cstddef>
#include <expected>
#include <memory>
#include <utility>

#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/io/backend/fd.hpp>
#include <muxio/pal/handle.hpp>

namespace muxio::io {

/// Owning asynchronous native handle, selected at compile time (int / HANDLE).
/// POSIX descriptors must be nonblocking. Windows native handles must be byte-
/// stream named pipes opened with FILE_FLAG_OVERLAPPED; sockets must be adopted
/// with pal::from_socket(socket), HandleKind::socket. Neither kind may already be
/// bound to another IOCP or use skip-completion notification modes. Disk files
/// belong to muxio::fs; other native Windows resources do not support I/O here.
/// Object access/move/reset requires external synchronization; close may race
/// operations already obtained from this object. Buffers live until completion.
class Fd {
public:
    Fd() noexcept = default;
    explicit Fd(pal::NativeHandle native,
                pal::HandleKind kind = pal::HandleKind::native) noexcept
        : state_(detail::make_fd_state(native, kind)), kind_(kind) {}

    Fd(Fd&&) noexcept = default;
    Fd& operator=(Fd&& other) noexcept {
        if (this != &other) {
            reset();
            state_ = std::move(other.state_);
            kind_ = other.kind_;
        }
        return *this;
    }
    Fd(const Fd&) = delete;
    Fd& operator=(const Fd&) = delete;
    ~Fd() { reset(); }

    [[nodiscard]] bool valid() const noexcept {
        return pal::valid_handle(native_handle(), kind_);
    }

    [[nodiscard]] pal::NativeHandle native_handle() const noexcept {
        return detail::fd_native(state_);
    }

    [[nodiscard]] pal::HandleKind kind() const noexcept { return kind_; }

    /// Stop admission and close the native resource, waking pending operations.
    /// On completion backends every accepted request and its final wake retire
    /// before the OS handle is closed. An already-obtained awaiter keeps state alive.
    void close() noexcept {
        detail::fd_close(std::exchange(state_, nullptr));
    }

    void reset() noexcept { close(); }

    [[nodiscard]] auto read(void* buffer, std::size_t size) const noexcept {
        return detail::fd_read(state_, buffer, size);
    }

    [[nodiscard]] auto write(const void* buffer, std::size_t size) const noexcept {
        return detail::fd_write(state_, buffer, size);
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
                co_return result_type{fail(muxio::detail::no_message_available_ec())};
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
        return detail::fd_readable(state_);
    }

private:
    std::shared_ptr<detail::FdState> state_{};
    pal::HandleKind kind_ = pal::HandleKind::native;
};

} // namespace muxio::io
