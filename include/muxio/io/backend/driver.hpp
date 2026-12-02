#pragma once

/// Select the I/O completion backend. Network types include only this header,
/// so TcpStream/UdpSocket/UnixStream never name a driver type.
///
/// Linux defaults to the persistent-registration epoll backend; configure with
/// `xmake f --io_driver=uring` to build the completion backend instead.
/// macOS/BSD and Windows select kqueue and IOCP respectively.
#if defined(MUXIO_IO_BACKEND_KQUEUE)
#  define MUXIO_HAS_IO_DRIVER 1
#  define MUXIO_IO_REGISTRATIONS 1
#  define MUXIO_IO_KQUEUE 1
#  include <muxio/io/backend/kqueue/driver.hpp>
#elif defined(__linux__)
#  if defined(MUXIO_IO_BACKEND_URING)
#    define MUXIO_HAS_IO_DRIVER 1
#    define MUXIO_IO_URING 1
#    include <muxio/io/backend/uring/driver.hpp>
#  else
#    define MUXIO_HAS_IO_DRIVER 1
#    define MUXIO_IO_REGISTRATIONS 1
#    define MUXIO_IO_EPOLL 1
#    include <muxio/io/backend/epoll/driver.hpp>
#  endif
#elif defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || \
    defined(__NetBSD__) || defined(__DragonFly__)
#  define MUXIO_HAS_IO_DRIVER 1
#  define MUXIO_IO_REGISTRATIONS 1
#  define MUXIO_IO_KQUEUE 1
#  include <muxio/io/backend/kqueue/driver.hpp>
#elif defined(_WIN32)
#  define MUXIO_HAS_IO_DRIVER 1
#  define MUXIO_IO_IOCP 1
#  include <muxio/io/backend/iocp/driver.hpp>
#else
#  error "Muxio has no I/O driver for this platform"
#endif
