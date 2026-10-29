#pragma once

#if defined(__linux__)
#  include <muxio/pal/posix/socket.hpp>
#else
#  error "Muxio TCP currently requires a platform socket PAL implementation"
#endif
