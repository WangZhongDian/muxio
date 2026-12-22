#pragma once

#include <cstdint>

namespace muxio::pal {

/// Selects the native closing convention on platforms with distinct socket and
/// kernel handles. POSIX uses the same descriptor operations for both kinds.
enum class HandleKind : std::uint8_t { native, socket };

} // namespace muxio::pal
