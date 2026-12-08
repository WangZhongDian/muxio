#pragma once

// All translation units using Muxio must agree on this layout-affecting option.
#ifndef MUXIO_DIAGNOSTICS
#  define MUXIO_DIAGNOSTICS 0
#endif

#include <cstddef>
#include <cstdint>
#include <version>

#if !defined(__cpp_impl_coroutine) || __cpp_impl_coroutine < 201902L
#  error "Muxio requires C++20 coroutine support"
#endif

// Clang reports 201907 even though its concept support is complete, so the
// lower bound must stay at the original C++20 value.
#if !defined(__cpp_concepts) || __cpp_concepts < 201907L
#  error "Muxio requires C++20 concepts"
#endif

// libstdc++ only enables <expected> when __cpp_concepts >= 202002L, which means
// clang + libstdc++ cannot provide std::expected. Use GCC 13+ or clang+libc++.
#if !defined(__cpp_lib_expected) || __cpp_lib_expected < 202202L
#  error "Muxio requires C++23 std::expected (GCC 13+, or clang with libc++)"
#endif

#if defined(__GNUC__) || defined(__clang__)
#  define MUXIO_ALWAYS_INLINE [[gnu::always_inline]] inline
#  define MUXIO_NOINLINE [[gnu::noinline]]
#  define MUXIO_RESTRICT __restrict__
#  define MUXIO_UNREACHABLE() __builtin_unreachable()
#else
#  define MUXIO_ALWAYS_INLINE inline
#  define MUXIO_NOINLINE
#  define MUXIO_RESTRICT
#  define MUXIO_UNREACHABLE() std::unreachable()
#endif

namespace muxio {

inline constexpr std::size_t cache_line_size = 64;

} // namespace muxio
