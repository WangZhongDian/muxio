#pragma once

#if defined(__linux__) && !defined(MUXIO_IO_BACKEND_URING) && \
    !defined(MUXIO_IO_BACKEND_KQUEUE) && !defined(MUXIO_IO_URING)
#include <muxio/io/backend/readiness_socket.hpp>
#endif
