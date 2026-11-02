#pragma once

#include <concepts>
#include <expected>
#include <system_error>
#include <type_traits>
#include <utility>

#include <muxio/core/config.hpp>

namespace muxio {

/// The concrete error type used by the built-in runtime operations.
using error_code = std::error_code;

namespace detail {

/// Types accepted as the value parameter of `expected`.
template <typename T>
concept ExpectedValue = requires {
    typename std::expected<T, std::error_code>;
};

/// Types accepted as the error parameter of `expected` and `status`.
/// `std::errc` is an input condition enumeration, not a result error type;
/// use `fail(std::errc)` to map it to the runtime `error_code` type.
template <typename E>
concept ExpectedError =
    (!std::same_as<std::remove_cvref_t<E>, std::errc>) && requires {
        typename std::expected<void, E>;
    };

} // namespace detail

/// A result carrying a value and an explicitly selected error type.
template <detail::ExpectedValue T, detail::ExpectedError E>
using expected = std::expected<T, E>;

/// Result of an operation that has no value and an explicitly selected error type.
template <detail::ExpectedError E>
using status = std::expected<void, E>;

/// Public spelling for a value-or-error result. `expected` remains available
/// as the compatibility spelling used by the runtime APIs.
template <detail::ExpectedValue T, detail::ExpectedError E = error_code>
using result = std::expected<T, E>;

/// Construct an unexpected value while preserving the source error type.
template <detail::ExpectedError E>
    requires (!std::same_as<E, std::errc> && !std::same_as<E, error_code>)
[[nodiscard]] constexpr auto fail(E error) noexcept -> std::unexpected<E> {
    return std::unexpected<E>{std::move(error)};
}

/// Preserve the built-in source error type without exposing an explicit-template
/// `fail<error_code>(...)` form.
[[nodiscard]] constexpr auto fail(error_code error) noexcept -> std::unexpected<error_code> {
    return std::unexpected<error_code>{std::move(error)};
}

/// Construct an unexpected value with an explicitly selected error type.
template <detail::ExpectedError E, typename T>
    requires std::constructible_from<E, T>
[[nodiscard]] constexpr auto fail_as(T&& error) noexcept -> std::unexpected<E> {
    return std::unexpected<E>{std::forward<T>(error)};
}

/// Construct an error_code from the standard error-condition enumeration.
[[nodiscard]] constexpr auto fail(std::errc error) noexcept
    -> std::unexpected<error_code> {
    return std::unexpected<error_code>{std::make_error_code(error)};
}

} // namespace muxio

/// Short-circuit error propagation inside a coroutine whose result is
/// `task<expected<T, E>>` or `task<status<E>>`. The propagated error keeps the
/// exact error type `E`; this macro must not be used with a bare `task<T>`.
///
///     auto result = co_await do_io();
///     MUXIO_CO_TRY(result);
///     use(*result);
#define MUXIO_CO_TRY(expr)                                                        \
    if (auto&& _muxio_try_ = (expr); !_muxio_try_)                                \
        co_return ::muxio::fail(std::move(_muxio_try_).error())

/// Bind the success value of a fallible coroutine step while propagating the
/// error, as the one-line form of the common
///
///     auto result = co_await do_io();
///     MUXIO_CO_TRY(result);
///     use(*result);
///
/// pattern:
///
///     MUXIO_CO_TRY_INTO(value, co_await do_io());
///     use(value);
///
/// `value` has the exact value type `T` of the enclosing `expected<T, E>`
/// result and the error keeps that exact `E`. The macro expands to statements:
/// use it as its own statement, never as the unbraced body of an `if`/`else`.
/// Only value-bearing results are accepted; use `MUXIO_CO_TRY` for `status<E>`.
#define MUXIO_CO_TRY_INTO(name, expr)                                             \
    auto&& _muxio_try_##name = (expr);                                            \
    if (!_muxio_try_##name)                                                       \
        co_return ::muxio::fail(std::move(_muxio_try_##name).error());            \
    auto name = std::move(*_muxio_try_##name)
