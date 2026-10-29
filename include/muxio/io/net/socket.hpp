#pragma once

#include <utility>

#include <muxio/pal/socket.hpp>

namespace muxio::io::net {

/// Move-only native socket ownership. Networking code sees only this type and
/// never includes platform socket headers.
class Socket {
public:
    Socket() noexcept = default;
    explicit Socket(pal::NativeSocket native) noexcept : native_(native) {}

    Socket(Socket&& other) noexcept
        : native_(std::exchange(other.native_, pal::invalid_socket)) {}

    Socket& operator=(Socket&& other) noexcept {
        if (this != &other) {
            reset();
            native_ = std::exchange(other.native_, pal::invalid_socket);
        }
        return *this;
    }

    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;
    ~Socket() { reset(); }

    [[nodiscard]] bool valid() const noexcept { return native_ != pal::invalid_socket; }
    [[nodiscard]] pal::NativeSocket native_handle() const noexcept { return native_; }

    void reset() noexcept {
        pal::close_socket(std::exchange(native_, pal::invalid_socket));
    }

private:
    pal::NativeSocket native_ = pal::invalid_socket;
};

} // namespace muxio::io::net
