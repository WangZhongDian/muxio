#include <muxio/muxio.hpp>

#include <concepts>
#include <cstdio>
#include <expected>
#include <system_error>
#include <type_traits>
#include <utility>

namespace mx = muxio;

struct CustomError {
    int value;

    friend constexpr bool operator==(CustomError, CustomError) = default;
};

struct OtherError {
    int value;
};

// A plain task value that happens to accept unexpected values must not turn
// those values into an implicit error channel.
struct Box {
    Box() = default;
    Box(Box&&) = default;
    Box& operator=(Box&&) = default;

    Box(std::unexpected<CustomError>) {}
};

using CustomResult = std::expected<int, CustomError>;
using CustomStatus = mx::status<CustomError>;
using OuterResult = std::expected<CustomResult, mx::error_code>;
using OuterStatus = std::expected<CustomStatus, mx::error_code>;

template <typename E, typename Source>
concept CanExplicitFail = requires(Source&& source) {
    { mx::fail<E>(std::forward<Source>(source)) } -> std::same_as<std::unexpected<E>>;
};

template <typename E>
concept HasMuxioExpected = requires { typename mx::expected<int, E>; };

template <typename E>
concept HasMuxioStatus = requires { typename mx::status<E>; };

// Positive result/error contracts.
static_assert(!std::convertible_to<CustomError, mx::error_code>);
static_assert(std::same_as<decltype(mx::fail(CustomError{17})),
                           std::unexpected<CustomError>>);
static_assert(std::same_as<decltype(mx::fail(std::errc::invalid_argument)),
                           std::unexpected<mx::error_code>>);
static_assert(std::same_as<decltype(mx::fail_as<CustomError>(CustomError{17})),
                           std::unexpected<CustomError>>);
static_assert(std::constructible_from<CustomResult, std::unexpected<CustomError>>);
static_assert(std::constructible_from<CustomStatus, std::unexpected<CustomError>>);
static_assert(!std::constructible_from<CustomResult, std::unexpected<OtherError>>);
static_assert(!std::constructible_from<CustomStatus, std::unexpected<OtherError>>);

static_assert(!mx::detail::ExpectedError<std::errc>);
static_assert(!mx::detail::ExpectedError<const std::errc>);
static_assert(!mx::detail::ExpectedError<std::errc&>);
static_assert(!mx::detail::ExpectedError<const std::errc&>);
static_assert(!HasMuxioExpected<std::errc>);
static_assert(!HasMuxioStatus<const std::errc&>);
static_assert(!CanExplicitFail<std::errc, std::errc>);
static_assert(mx::TaskReturnValue<CustomResult, std::unexpected<CustomError>>);
static_assert(!mx::TaskReturnValue<Box, std::unexpected<CustomError>>);
static_assert(!std::constructible_from<Box, std::unexpected<CustomError>> ||
              !mx::TaskReturnValue<Box, std::unexpected<CustomError>>);

static_assert(std::same_as<decltype(std::declval<mx::LocalRuntime&>().block_on(
                               std::declval<mx::task<CustomResult>>())),
                           OuterResult>);
static_assert(std::same_as<decltype(std::declval<mx::LocalRuntime&>().block_on(
                               std::declval<mx::task<CustomStatus>>())),
                           OuterStatus>);

// Negative compile-only contracts.  These remain in the normal test source as
// requires-based assertions so an invalid form cannot enter an xmake binary.
template <typename Result>
concept HasResultError = requires {
    typename Result::value_type;
    typename Result::error_type;
};

static_assert(CanExplicitFail<CustomError, CustomError>);
static_assert(!CanExplicitFail<CustomError, std::errc>);
static_assert(HasResultError<CustomResult>);
static_assert(HasResultError<CustomStatus>);
static_assert(!HasResultError<int>);
static_assert(!HasResultError<mx::task<int>>);

// MUXIO_CO_TRY's error return must be constructible for the enclosing result,
// and must not make a plain task<T> an error-propagating task by accident.
template <typename Enclosing, typename Error>
concept CanCoTryReturn =
    std::constructible_from<Enclosing, std::unexpected<Error>>;

static_assert(CanCoTryReturn<CustomResult, CustomError>);
static_assert(CanCoTryReturn<CustomStatus, CustomError>);
static_assert(!CanCoTryReturn<CustomResult, OtherError>);
static_assert(!CanCoTryReturn<int, CustomError>);

static int failures = 0;

#define CHECK(value)                                                            \
    do {                                                                        \
        if (!(value)) {                                                         \
            std::printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #value);       \
            ++failures;                                                         \
        }                                                                       \
    } while (false)

mx::task<CustomResult> producer() {
    co_return std::unexpected<CustomError>{CustomError{17}};
}

mx::task<CustomResult> propagate() {
    MUXIO_CO_TRY(co_await producer());
    co_return 42;
}

mx::task<CustomResult> successful_producer() {
    co_return 42;
}

CustomResult sync_producer() { return 42; }

mx::task<CustomResult> bind_awaited_success() {
    MUXIO_CO_TRY_INTO(value, co_await successful_producer());
    static_assert(std::same_as<decltype(value), int>);
    co_return value + 1;
}

mx::task<CustomResult> bind_sync_success() {
    MUXIO_CO_TRY_INTO(value, sync_producer());
    static_assert(std::same_as<decltype(value), int>);
    co_return value + 1;
}

mx::task<CustomResult> bind_propagates() {
    MUXIO_CO_TRY_INTO(value, co_await producer());
    static_assert(std::same_as<decltype(value), int>);
    co_return value;
}

mx::task<CustomStatus> status_task(bool should_fail) {
    if (should_fail) {
        co_return mx::fail_as<CustomError>(CustomError{23});
    }
    co_return {};
}

mx::task<CustomStatus> propagate_status() {
    MUXIO_CO_TRY(co_await status_task(true));
    co_return {};
}

mx::task<int> answer() {
    co_return 42;
}

mx::task<int> await_answer() {
    auto value = co_await answer();
    static_assert(std::same_as<decltype(value), int>);
    co_return value;
}

int main() {
    {
        mx::LocalRuntime runtime;
        auto propagated = runtime.block_on(propagate());
        CHECK(propagated.has_value());
        CHECK(!propagated->has_value());
        CHECK(propagated->error() == CustomError{17});
    }
    {
        mx::LocalRuntime runtime;
        auto propagated = runtime.block_on(propagate_status());
        CHECK(propagated.has_value());
        CHECK(!propagated->has_value());
        CHECK(propagated->error() == CustomError{23});
    }
    {
        mx::LocalRuntime runtime;
        auto succeeded = runtime.block_on(status_task(false));
        CHECK(succeeded.has_value());
        CHECK(succeeded->has_value());

        auto failed = runtime.block_on(status_task(true));
        CHECK(failed.has_value());
        CHECK(!failed->has_value());
        CHECK(failed->error() == CustomError{23});
    }
    {
        mx::LocalRuntime runtime;
        auto value = runtime.block_on(await_answer());
        CHECK(value.has_value());
        CHECK(*value == 42);
    }
    {
        mx::LocalRuntime runtime;
        auto result = runtime.block_on(successful_producer());
        CHECK(result.has_value());
        CHECK(result->has_value());
        CHECK(**result == 42);

        auto failed = runtime.block_on(producer());
        CHECK(failed.has_value());
        CHECK(!failed->has_value());
        CHECK(failed->error() == CustomError{17});
    }

    {
        mx::LocalRuntime runtime;
        auto awaited = runtime.block_on(bind_awaited_success());
        CHECK(awaited.has_value());
        CHECK(awaited->has_value());
        CHECK(**awaited == 43);

        auto sync = runtime.block_on(bind_sync_success());
        CHECK(sync.has_value());
        CHECK(sync->has_value());
        CHECK(**sync == 43);

        auto propagated = runtime.block_on(bind_propagates());
        CHECK(propagated.has_value());
        CHECK(!propagated->has_value());
        CHECK(propagated->error() == CustomError{17});
    }

    if (failures == 0) {
        std::printf("ALL CUSTOM RESULT TESTS PASSED\n");
        return 0;
    }
    std::printf("FAILED (%d)\n", failures);
    return 1;
}
