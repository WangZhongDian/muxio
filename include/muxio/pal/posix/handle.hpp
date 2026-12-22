#pragma once

#if defined(__unix__) || defined(__APPLE__)

#include <cstdint>
#include <unistd.h>

#include <muxio/pal/handle_types.hpp>
#include <muxio/pal/socket.hpp>

namespace muxio::pal {

using NativeHandle = int;
inline constexpr NativeHandle invalid_handle = -1;

[[nodiscard]] inline constexpr bool valid_handle(
    NativeHandle handle, HandleKind = HandleKind::native) noexcept {
    return handle >= 0;
}

[[nodiscard]] inline constexpr NativeHandle from_socket(NativeSocket socket) noexcept {
    return socket;
}

[[nodiscard]] inline constexpr NativeSocket to_socket(NativeHandle handle) noexcept {
    return handle;
}

[[nodiscard]] inline constexpr std::uintptr_t handle_bits(NativeHandle handle) noexcept {
    return static_cast<std::uintptr_t>(handle);
}

inline void close_handle(NativeHandle handle, HandleKind = HandleKind::native) noexcept {
    if (valid_handle(handle)) {
        // Do not retry close after EINTR: the descriptor may already be reused.
        (void)::close(handle);
    }
}

} // namespace muxio::pal

#endif
