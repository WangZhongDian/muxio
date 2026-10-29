#pragma once

#include <expected>
#include <system_error>
#include <utility>

#include <muxio/core/config.hpp>

namespace muxio {

/// The single error type used across the whole runtime. No exceptions.
using error_code = std::error_code;

/// `expected<T>` is the canonical result type of every fallible operation.
template <typename T>
using expected = std::expected<T, error_code>;

/// Result of an operation that has no value.
using status = std::expected<void, error_code>;

[[nodiscard]] constexpr auto fail(error_code ec) noexcept -> std::unexpected<error_code> {
    return std::unexpected<error_code>{ec};
}

[[nodiscard]] constexpr auto fail(std::errc e) noexcept -> std::unexpected<error_code> {
    return std::unexpected<error_code>{std::make_error_code(e)};
}

} // namespace muxio

/// Short-circuit error propagation inside a coroutine.
///
///     auto r = co_await do_io();
///     MUXIO_CO_TRY(r);
///     use(*r);
#define MUXIO_CO_TRY(expr)                                                     \
    if (auto&& _muxio_try_ = (expr); !_muxio_try_)                             \
        co_return ::muxio::fail(_muxio_try_.error())
