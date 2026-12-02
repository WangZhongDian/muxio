#pragma once

#include <chrono>

#include <sys/socket.h>

namespace muxio::io::net {

enum class ShutdownMode {
    read,
    write,
    both,
};

namespace detail {

[[nodiscard]] inline auto shutdown_how(ShutdownMode mode) noexcept -> int {
    switch (mode) {
    case ShutdownMode::read:
        return SHUT_RD;
    case ShutdownMode::write:
        return SHUT_WR;
    case ShutdownMode::both:
        return SHUT_RDWR;
    }
    return SHUT_RDWR;
}

} // namespace detail

/// TCP keep-alive probe tuning. Durations are whole seconds because the Linux
/// socket options expose second granularity.
struct KeepAliveOptions {
    std::chrono::seconds idle{60};
    std::chrono::seconds interval{10};
    int retries = 3;
};

/// Listener construction parameters. `dual_stack` only applies to IPv6
/// listeners: when true the socket also accepts IPv4-mapped connections.
struct TcpListenerOptions {
    int backlog = 1024;
    bool dual_stack = false;
    bool reuse_port = false;
};

} // namespace muxio::io::net
