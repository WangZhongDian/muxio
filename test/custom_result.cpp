#include <muxio/muxio.hpp>

#include <concepts>
#include <cstdio>
#include <expected>
#include <memory>
#include <system_error>
#include <type_traits>
#include <utility>
#include <variant>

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

template <typename T>
concept CanBlockOn = mx::TaskValue<T> && requires(mx::LocalRuntime& runtime, mx::task<T> source) {
    runtime.block_on(std::move(source));
};

static_assert(!std::constructible_from<CustomError, mx::error_code>);
static_assert(!CanBlockOn<CustomResult>);
static_assert(!CanBlockOn<CustomStatus>);
static_assert(CanBlockOn<int>);
static_assert(CanBlockOn<void>);
static_assert(CanBlockOn<mx::expected<int, mx::error_code>>);
static_assert(std::same_as<decltype(std::declval<mx::LocalRuntime&>().block_on(
                               std::declval<mx::task<int>>())),
                           mx::expected<int, mx::error_code>>);
static_assert(std::same_as<decltype(std::declval<mx::LocalRuntime&>().block_on(
                               std::declval<mx::task<void>>())),
                           mx::status<mx::error_code>>);
static_assert(std::same_as<decltype(std::declval<mx::LocalRuntime&>().block_on(
                               std::declval<mx::task<mx::expected<int, mx::error_code>>>())),
                           mx::expected<int, mx::error_code>>);
static_assert(std::same_as<decltype(mx::spawn(std::declval<mx::task<int>>())),
                           mx::expected<mx::JoinHandle<int>, mx::error_code>>);
static_assert(std::same_as<decltype(mx::detach(std::declval<mx::task<void>>())),
                           mx::status<mx::error_code>>);
static_assert(std::same_as<decltype(mx::spawn(std::declval<mx::task<CustomResult>>())),
                           mx::expected<mx::JoinHandle<CustomResult>, mx::error_code>>);
static_assert(std::same_as<decltype(std::declval<mx::task<CustomResult>&&>().operator co_await().await_resume()),
                           CustomResult>);
static_assert(std::same_as<decltype(std::declval<mx::task<int>&&>().operator co_await().await_resume()),
                           int>);
static_assert(std::same_as<decltype(std::declval<mx::JoinHandle<CustomResult>&>().operator co_await().await_resume()),
                           CustomResult>);
using SharedExpected = mx::expected<std::shared_ptr<int>, mx::error_code>;
static_assert(std::same_as<decltype(std::declval<mx::task<SharedExpected>&&>().operator co_await().await_resume()),
                           SharedExpected>);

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

// An explicit error return must be constructible for the enclosing result, and
// must not make a plain task<T> an error-propagating task by accident.
template <typename Enclosing, typename Error>
concept CanPropagateReturn =
    std::constructible_from<Enclosing, std::unexpected<Error>>;

static_assert(CanPropagateReturn<CustomResult, CustomError>);
static_assert(CanPropagateReturn<CustomStatus, CustomError>);
static_assert(!CanPropagateReturn<CustomResult, OtherError>);
static_assert(!CanPropagateReturn<int, CustomError>);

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
    auto&& _muxio_try_121 = co_await producer();
    if (!_muxio_try_121) co_return mx::fail(std::move(_muxio_try_121).error());
    co_return 42;
}

mx::task<CustomResult> successful_producer() {
    co_return 42;
}

CustomResult sync_producer() { return 42; }

mx::task<CustomResult> bind_awaited_success() {
    auto&& _muxio_try_132 = co_await successful_producer();
    if (!_muxio_try_132) co_return mx::fail(std::move(_muxio_try_132).error());
    auto value = std::move(*_muxio_try_132);
    static_assert(std::same_as<decltype(value), int>);
    co_return value + 1;
}

mx::task<CustomResult> bind_sync_success() {
    auto&& _muxio_try_138 = sync_producer();
    if (!_muxio_try_138) co_return mx::fail(std::move(_muxio_try_138).error());
    auto value = std::move(*_muxio_try_138);
    static_assert(std::same_as<decltype(value), int>);
    co_return value + 1;
}

mx::task<CustomResult> bind_propagates() {
    auto&& _muxio_try_144 = co_await producer();
    if (!_muxio_try_144) co_return mx::fail(std::move(_muxio_try_144).error());
    auto value = std::move(*_muxio_try_144);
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
    auto&& _muxio_try_157 = co_await status_task(true);
    if (!_muxio_try_157) co_return mx::fail(std::move(_muxio_try_157).error());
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

mx::task<SharedExpected> shared_producer(bool ok) {
    if (!ok) {
        co_return mx::fail(std::make_error_code(std::errc::invalid_argument));
    }
    co_return std::make_shared<int>(77);
}

// Regression: co_await on task<expected<shared_ptr<int>, error_code>> must not
// ADL into std::expected's operator== via `h_ == nullptr` in await_resume.
mx::task<SharedExpected> await_shared(bool ok) {
    auto result = co_await shared_producer(ok);
    static_assert(std::same_as<decltype(result), SharedExpected>);
    if (!result) co_return mx::fail(result.error());
    co_return *result;
}

struct LazyAppError {
    int code = 0;

    LazyAppError() = default;
    explicit LazyAppError(int value) : code(value) {}
    LazyAppError(mx::error_code error) : code(error.value()) {}

    friend constexpr bool operator==(LazyAppError, LazyAppError) = default;
};

mx::task<mx::expected<int, LazyAppError>> lazy_custom_ok() { co_return 9; }

mx::task<mx::expected<int, LazyAppError>> lazy_custom_fail() {
    co_return mx::fail(LazyAppError{31});
}

// Business errors stay independent of runtime failures. Map only at block_on.
template <mx::detail::ExpectedError E>
struct BoundaryError {
    std::variant<E, mx::error_code> cause;

    BoundaryError(E error) : cause(std::in_place_index<0>, std::move(error)) {}
    BoundaryError(mx::error_code error) : cause(std::in_place_index<1>, error) {}

    friend bool operator==(const BoundaryError& error, const E& expected) {
        const auto* business = std::get_if<0>(&error.cause);
        return business != nullptr && *business == expected;
    }
};

template <mx::ExpectedResult Result>
    requires (!mx::RuntimeError<typename Result::error_type>)
auto with_boundary_error(mx::task<Result> source) {
    using Error = typename Result::error_type;
    return mx::flow(std::move(source))
        .map_error([](Error error) { return BoundaryError<Error>{std::move(error)}; })
        .run();
}

static_assert(mx::RuntimeError<BoundaryError<CustomError>>);
static_assert(std::same_as<decltype(std::declval<mx::LocalRuntime&>().block_on(
                               with_boundary_error(std::declval<mx::task<CustomResult>>()))),
                           mx::expected<int, BoundaryError<CustomError>>>);

int main() {
    {
        mx::LocalRuntime runtime;
        auto propagated = runtime.block_on(with_boundary_error(propagate()));
        CHECK(!propagated.has_value());
        CHECK(propagated.error() == CustomError{17});
    }
    {
        mx::LocalRuntime runtime;
        auto propagated = runtime.block_on(with_boundary_error(propagate_status()));
        CHECK(!propagated.has_value());
        CHECK(propagated.error() == CustomError{23});
    }
    {
        mx::LocalRuntime runtime;
        auto succeeded = runtime.block_on(with_boundary_error(status_task(false)));
        CHECK(succeeded.has_value());

        auto failed = runtime.block_on(with_boundary_error(status_task(true)));
        CHECK(!failed.has_value());
        CHECK(failed.error() == CustomError{23});
    }
    {
        mx::LocalRuntime runtime;
        auto value = runtime.block_on(await_answer());
        CHECK(value && *value == 42);
    }
    {
        mx::LocalRuntime runtime;
        auto result = runtime.block_on(with_boundary_error(successful_producer()));
        CHECK(result.has_value());
        CHECK(*result == 42);

        auto failed = runtime.block_on(with_boundary_error(producer()));
        CHECK(!failed.has_value());
        CHECK(failed.error() == CustomError{17});
    }

    {
        mx::LocalRuntime runtime;
        auto awaited = runtime.block_on(with_boundary_error(bind_awaited_success()));
        CHECK(awaited.has_value());
        CHECK(*awaited == 43);

        auto sync = runtime.block_on(with_boundary_error(bind_sync_success()));
        CHECK(sync.has_value());
        CHECK(*sync == 43);

        auto propagated = runtime.block_on(with_boundary_error(bind_propagates()));
        CHECK(!propagated.has_value());
        CHECK(propagated.error() == CustomError{17});
    }

    {
        mx::LocalRuntime runtime;
        mx::sync::Lazy<int, LazyAppError> lazy;
        auto ok = runtime.block_on(lazy.get_or_init([] { return lazy_custom_ok(); }));
        CHECK(ok.has_value());
        CHECK(*ok == 9);
        auto cached = lazy.get();
        CHECK(cached.has_value());
        CHECK(cached->get() == 9);

        mx::sync::Lazy<int, LazyAppError> retry;
        auto failed = runtime.block_on(retry.get_or_init([] { return lazy_custom_fail(); }));
        CHECK(!failed.has_value());
        CHECK(failed.error() == LazyAppError{31});
        auto recovered = runtime.block_on(retry.get_or_init([] { return lazy_custom_ok(); }));
        CHECK(recovered.has_value());
        CHECK(*recovered == 9);
    }

    {
        mx::LocalRuntime runtime;
        auto ok = runtime.block_on(await_shared(true));
        CHECK(ok.has_value());
        CHECK(ok && *ok && **ok == 77);

        auto failed = runtime.block_on(await_shared(false));
        CHECK(!failed.has_value());
        CHECK(!failed && failed.error() == std::make_error_code(std::errc::invalid_argument));
    }

    if (failures == 0) {
        std::printf("ALL CUSTOM RESULT TESTS PASSED\n");
        return 0;
    }
    std::printf("FAILED (%d)\n", failures);
    return 1;
}
