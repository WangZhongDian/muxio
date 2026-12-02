#pragma once

#include <concepts>
#include <cstddef>
#include <span>

namespace muxio::io::net {

/// Read-only buffer descriptor for vectored writes.
struct IoSlice {
    const void* data = nullptr;
    std::size_t size = 0;
};

/// Mutable buffer descriptor for vectored reads.
struct IoSliceMut {
    void* data = nullptr;
    std::size_t size = 0;
};

/// A contiguous buffer descriptor accepted by `readv`/`writev`.
template <typename S>
concept IovecSlice = requires(const S& slice) {
    { slice.data } -> std::convertible_to<const void*>;
    { slice.size } -> std::convertible_to<std::size_t>;
};

/// Upper bound on one vectored operation. Larger spans are rejected with
/// `std::errc::invalid_argument` instead of allocating an iovec array on the
/// I/O path.
inline constexpr std::size_t max_iovecs = 64;

} // namespace muxio::io::net
