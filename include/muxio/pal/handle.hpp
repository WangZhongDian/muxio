#pragma once

#include <muxio/pal/handle_types.hpp>

#if defined(_WIN32)
#  include <muxio/pal/win32/handle.hpp>
#elif defined(__unix__) || defined(__APPLE__)
#  include <muxio/pal/posix/handle.hpp>
#else
#  error "Muxio has no handle PAL for this platform"
#endif
