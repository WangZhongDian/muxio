#pragma once

#include <muxio/pal/handle.hpp>

#if defined(_WIN32)
#  include <muxio/io/backend/iocp/fd.hpp>
#else

#include <memory>

#include <muxio/io/backend.hpp>

namespace muxio::io::detail {

// Reuse the descriptor's existing persistent registration on readiness
// backends. A separate FdWatch here would register the same descriptor twice.
using FdState = SocketStateBase;

[[nodiscard]] inline auto make_fd_state(pal::NativeHandle native,
                                        pal::HandleKind) noexcept
    -> std::shared_ptr<FdState> {
    if (!pal::valid_handle(native)) return {};
    return std::make_shared<SocketState>(native);
}

[[nodiscard]] inline pal::NativeHandle fd_native(
    const std::shared_ptr<FdState>& state) noexcept {
    return state ? state->fd.load(std::memory_order_acquire) : pal::invalid_handle;
}

inline void fd_close(const std::shared_ptr<FdState>& state) noexcept {
    if (state) state->close();
}

[[nodiscard]] inline auto fd_read(const std::shared_ptr<FdState>& state,
                                  void* buffer, std::size_t size) noexcept {
    return submit_read(state, buffer, size);
}

[[nodiscard]] inline auto fd_write(const std::shared_ptr<FdState>& state,
                                   const void* buffer, std::size_t size) noexcept {
    return submit_write(state, buffer, size);
}

[[nodiscard]] inline auto fd_readable(const std::shared_ptr<FdState>& state) noexcept {
    return submit_readable(state);
}

} // namespace muxio::io::detail

#endif
