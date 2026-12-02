#pragma once

/// Select the socket backend that provides `SocketState` and the `submit_*`
/// operation boundary. Upper layers include only this header.
#if defined(MUXIO_IO_BACKEND_KQUEUE)
#  include <muxio/io/backend/kqueue/socket.hpp>
#elif defined(__linux__)
#  if defined(MUXIO_IO_BACKEND_URING)
#    include <muxio/io/backend/uring/socket.hpp>
#  else
#    include <muxio/io/backend/epoll/socket.hpp>
#  endif
#elif defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || \
    defined(__NetBSD__) || defined(__DragonFly__)
#  include <muxio/io/backend/kqueue/socket.hpp>
#elif defined(_WIN32)
#  include <muxio/io/backend/iocp/socket.hpp>
#else
#  error "Muxio networking has no I/O backend for this platform"
#endif
