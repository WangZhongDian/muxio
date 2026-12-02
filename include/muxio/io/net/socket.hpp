#pragma once

#include <atomic>
#include <memory>
#include <utility>

#include <muxio/pal/socket.hpp>

namespace muxio::io::detail {

/// Platform-independent socket lifetime. The backend derives from this type and
/// owns the reactor registration; networking code only sees `Socket`.
class SocketStateBase {
public:
    explicit SocketStateBase(pal::NativeSocket native) noexcept : fd(native) {}
    SocketStateBase(const SocketStateBase&) = delete;
    SocketStateBase& operator=(const SocketStateBase&) = delete;
    virtual ~SocketStateBase() = default;

    virtual void close() noexcept = 0;

    std::atomic<pal::NativeSocket> fd{pal::invalid_socket};
};

} // namespace muxio::io::detail

namespace muxio::io::net {

/// Move-only native socket ownership backed by shared reactor state. The state
/// is shared only when a stream is split into independent read/write halves.
class Socket {
public:
    Socket() noexcept = default;
    explicit Socket(pal::NativeSocket native) noexcept;

    Socket(Socket&& other) noexcept = default;
    Socket& operator=(Socket&& other) noexcept = default;

    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;
    ~Socket() { reset(); }

    [[nodiscard]] bool valid() const noexcept {
        return state_ != nullptr &&
               state_->fd.load(std::memory_order_acquire) != pal::invalid_socket;
    }
    [[nodiscard]] pal::NativeSocket native_handle() const noexcept {
        return state_ != nullptr
                   ? state_->fd.load(std::memory_order_acquire)
                   : pal::invalid_socket;
    }

    void reset() noexcept {
        if (state_ != nullptr) {
            std::exchange(state_, nullptr)->close();
        }
    }

    /// Transfer ownership to a shared state. Used by TcpStream::split(); the
    /// socket becomes empty and both halves keep the registration alive.
    [[nodiscard]] std::shared_ptr<muxio::io::detail::SocketStateBase> share() noexcept {
        return std::exchange(state_, nullptr);
    }

    [[nodiscard]] const std::shared_ptr<muxio::io::detail::SocketStateBase>& state() const noexcept {
        return state_;
    }

private:
    std::shared_ptr<muxio::io::detail::SocketStateBase> state_{};
};

} // namespace muxio::io::net
