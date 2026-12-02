#pragma once

#include <chrono>

#include <muxio/pal/socket.hpp>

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
#if defined(_WIN32)
        return SD_RECEIVE;
#else
        return SHUT_RD;
#endif
    case ShutdownMode::write:
#if defined(_WIN32)
        return SD_SEND;
#else
        return SHUT_WR;
#endif
    case ShutdownMode::both:
#if defined(_WIN32)
        return SD_BOTH;
#else
        return SHUT_RDWR;
#endif
    }
    return 0;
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
