#pragma once

#include <concepts>
#include <cstdio>
#include <exception>
#include <expected>
#include <source_location>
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
    (!std::is_same_v<std::remove_cvref_t<E>, std::errc>) && requires {
        typename std::expected<void, E>;
    };

} // namespace detail

/// A result carrying a value and an explicitly selected error type.
template <detail::ExpectedValue T, detail::ExpectedError E>
using expected = std::expected<T, E>;

/// Result of an operation that has no value and an explicitly selected error type.
template <detail::ExpectedError E>
using status = std::expected<void, E>;

/// Construct an unexpected value while preserving the source error type.
template <detail::ExpectedError E>
    requires (!std::same_as<E, std::errc> && !std::same_as<E, error_code>)
[[nodiscard]] auto fail(E error) noexcept -> std::unexpected<E> {
    return std::unexpected<E>{std::move(error)};
}

namespace detail {

/// Result shape of an operation that may add one transport failure to a
/// producer's value. A plain value gains an `error_code` layer; an existing
/// `expected` keeps its own error domain and is not nested again.
template <typename T>
struct ResultTraits {
    using value_type = T;
    using error_type = error_code;
    using result_type = expected<T, error_code>;
};

template <typename V, typename E>
struct ResultTraits<std::expected<V, E>> {
    using value_type = V;
    using error_type = E;
    using result_type = std::expected<V, E>;
};

template <>
struct ResultTraits<void> {
    using value_type = void;
    using error_type = error_code;
    using result_type = status<error_code>;
};

template <typename Result>
[[nodiscard]] auto fail_result(error_code error) noexcept -> Result {
    using E = typename Result::error_type;
    if constexpr (std::same_as<E, error_code>) {
        return Result{std::unexpected<error_code>{error}};
    } else {
        return Result{std::unexpected<E>{E{error}}};
    }
}

// `std::errc::no_message_available` belongs to the obsolete POSIX STREAMS
// family deprecated in C++23 by LWG-3869. Muxio keeps its numeric value as the
// clean-EOF error code, so isolate the deprecation warning here instead of
// defining _SILENCE_CXX23_UNIX_STREAMS_DEPRECATION_WARNING for consumers.
#if defined(_MSC_VER)
#  pragma warning(push)
#  pragma warning(disable : 4996)
#elif defined(__clang__)
#  pragma clang diagnostic push
#  pragma clang diagnostic ignored "-Wdeprecated-declarations"
#elif defined(__GNUC__)
#  pragma GCC diagnostic push
#  pragma GCC diagnostic ignored "-Wdeprecated-declarations"
#endif
[[nodiscard]] inline auto no_message_available_ec() noexcept -> error_code {
    return std::make_error_code(std::errc::no_message_available);
}
#if defined(_MSC_VER)
#  pragma warning(pop)
#elif defined(__clang__)
#  pragma clang diagnostic pop
#elif defined(__GNUC__)
#  pragma GCC diagnostic pop
#endif

[[noreturn]] inline void fatal(
    const char* message,
    std::source_location location = std::source_location::current()) noexcept {
    std::fprintf(stderr, "muxio fatal: %s\n  at %s:%u (%s)\n", message,
                 location.file_name(), location.line(), location.function_name());
    std::fflush(stderr);
    std::terminate();
}

} // namespace detail

/// Preserve the built-in source error type without exposing an explicit-template
/// `fail<error_code>(...)` form.
[[nodiscard]] inline auto fail(error_code error) noexcept -> std::unexpected<error_code> {
    return std::unexpected<error_code>{std::move(error)};
}

/// Construct an unexpected value with an explicitly selected error type.
template <detail::ExpectedError E, typename T>
    requires std::constructible_from<E, T>
[[nodiscard]] inline auto fail_as(T&& error) noexcept -> std::unexpected<E> {
    return std::unexpected<E>{std::forward<T>(error)};
}

/// Construct an error_code from the standard error-condition enumeration.
[[nodiscard]] inline auto fail(std::errc error) noexcept
    -> std::unexpected<error_code> {
    return std::unexpected<error_code>{std::make_error_code(error)};
}

} // namespace muxio
