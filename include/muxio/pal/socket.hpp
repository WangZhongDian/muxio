#pragma once

#if defined(_WIN32)
#  include <muxio/pal/win32/socket.hpp>
#elif defined(__unix__) || defined(__APPLE__)
#  include <muxio/pal/posix/socket.hpp>
#else
#  error "Muxio has no socket PAL for this platform"
#endif
