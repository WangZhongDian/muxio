#pragma once

#if defined(_WIN32)

// Winsock2 must precede windows.h, including when this is the first PAL header.
#include <muxio/pal/socket.hpp>
#include <muxio/pal/handle_types.hpp>

#include <cstdint>

namespace muxio::pal {

using NativeHandle = HANDLE;
// INVALID_HANDLE_VALUE contains an integer-to-pointer conversion, which is not
// a C++ constant expression (notably on MSVC).
inline const NativeHandle invalid_handle = INVALID_HANDLE_VALUE;

[[nodiscard]] inline bool valid_handle(NativeHandle handle,
                                       HandleKind kind = HandleKind::native) noexcept {
    return handle != invalid_handle && (kind == HandleKind::socket || handle != nullptr);
}

[[nodiscard]] inline NativeHandle from_socket(NativeSocket socket) noexcept {
    static_assert(sizeof(NativeSocket) == sizeof(NativeHandle));
    return reinterpret_cast<NativeHandle>(socket);
}

[[nodiscard]] inline NativeSocket to_socket(NativeHandle handle) noexcept {
    return reinterpret_cast<NativeSocket>(handle);
}

[[nodiscard]] inline std::uintptr_t handle_bits(NativeHandle handle) noexcept {
    return reinterpret_cast<std::uintptr_t>(handle);
}

inline void close_handle(NativeHandle handle, HandleKind kind = HandleKind::native) noexcept {
    if (!valid_handle(handle, kind)) {
        return;
    }
    if (kind == HandleKind::socket) {
        pal::close_socket(to_socket(handle));
    } else {
        (void)::CloseHandle(handle);
    }
}

} // namespace muxio::pal

#endif
