#pragma once

#if defined(MUXIO_IO_BACKEND_KQUEUE) || defined(__APPLE__) || \
    defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__) || \
    defined(__DragonFly__)
#include <muxio/io/backend/readiness_socket.hpp>
#endif
