#pragma once

/// Select the I/O completion backend. Network types include only this header.
/// A new platform supplies PAL sockets, a driver and the same submit_* API.
#if defined(__linux__)
#  include <muxio/io/backend/epoll/socket.hpp>
#else
#  error "Muxio networking has no I/O backend for this platform"
#endif
