#pragma once

#include <concepts>
#include <coroutine>
#include <expected>
#include <functional>
#include <type_traits>
#include <utility>

#include <muxio/core/error.hpp>

#include <muxio/core/waker.hpp>

namespace muxio {

/// Values accepted as task results. `void` is the success-only task result;
/// value-bearing results must be object types that can be move-constructed,
/// including move-only values and `std::expected<T, E>`.
template <typename T>
concept ResultValue = std::same_as<T, void> ||
                      (std::is_object_v<T> && std::destructible<T> &&
                       std::constructible_from<T, T>);

/// Alias for APIs whose template parameter is the value yielded by a task.
template <typename T>
concept TaskValue = ResultValue<T>;

template <TaskValue T>
class task;

class RuntimeContext;
struct Runnable;
namespace detail {
struct TaskControl;
struct CancellationState;
}

namespace detail {

template <typename T>
concept MemberCoAwait = requires(T&& t) {
    std::forward<T>(t).operator co_await();
};

template <typename T>
concept FreeCoAwait = requires(T&& t) {
    operator co_await(std::forward<T>(t));
};

template <typename T>
concept RawAwaiter = requires(T&& a) {
    { a.await_ready() } -> std::convertible_to<bool>;
    a.await_resume();
};

template <typename T>
decltype(auto) get_awaiter(T&& t) {
    if constexpr (MemberCoAwait<T>) {
        return std::forward<T>(t).operator co_await();
    } else if constexpr (FreeCoAwait<T>) {
        return operator co_await(std::forward<T>(t));
    } else if constexpr (RawAwaiter<T>) {
        // A type may itself be the awaiter without defining operator co_await.
        return std::forward<T>(t);
    } else {
        return std::forward<T>(t);
    }
}

} // namespace detail

template <typename T>
concept Awaiter = detail::RawAwaiter<T>;

template <typename T>
concept Awaitable = requires(T&& t) {
    { detail::get_awaiter(std::forward<T>(t)) } -> Awaiter;
};

template <typename P>
concept PromiseWithWaker = requires(P& p) {
    { p.waker() } -> std::convertible_to<Waker>;
};

namespace detail {

template <typename T>
struct ExpectedTraits {
    static constexpr bool value = false;
};

template <typename Value, typename Error>
struct ExpectedTraits<std::expected<Value, Error>> {
    static constexpr bool value = true;
    using value_type = Value;
    using error_type = Error;
};

template <typename T>
struct UnexpectedTraits {
    static constexpr bool value = false;
};

template <typename Error>
struct UnexpectedTraits<std::unexpected<Error>> {
    static constexpr bool value = true;
    using error_type = Error;
};

} // namespace detail

/// Identifies std::expected result types without accepting unrelated
/// expected-like types as task error channels.
template <typename T>
concept ExpectedResult = detail::ExpectedTraits<std::remove_cvref_t<T>>::value;

/// Identifies std::unexpected values.
template <typename T>
concept UnexpectedValue = detail::UnexpectedTraits<std::remove_cvref_t<T>>::value;

/// A task may propagate an unexpected value only when its error type exactly
/// matches the enclosing std::expected error type.
template <typename T, typename U>
concept MatchingResultError = ExpectedResult<T> && UnexpectedValue<U> &&
                              std::same_as<typename detail::ExpectedTraits<
                                               std::remove_cvref_t<T>>::error_type,
                                           typename detail::UnexpectedTraits<
                                               std::remove_cvref_t<U>>::error_type>;

/// Result values remain implicitly convertible as before, except that an
/// expected or unexpected error value may not be converted to a different
/// expected result/error type.  In particular, an unexpected value is only a
/// valid task return when the task itself returns the matching expected type;
/// otherwise a converting value constructor could bypass MUXIO_CO_TRY.
template <typename T, typename U>
concept TaskReturnValue =
    std::constructible_from<T, U> &&
    ((!UnexpectedValue<U> &&
      (!ExpectedResult<T> ||
       (!ExpectedResult<U> ||
        std::same_as<std::remove_cvref_t<T>, std::remove_cvref_t<U>>))) ||
     (UnexpectedValue<U> && MatchingResultError<T, U>));

using TaskReturnConceptProbe = std::expected<int, error_code>;
static_assert(TaskReturnValue<TaskReturnConceptProbe, int>);
static_assert(TaskReturnValue<TaskReturnConceptProbe, std::unexpected<error_code>>);
static_assert(!TaskReturnValue<TaskReturnConceptProbe,
                              std::expected<long, error_code>>);
static_assert(!TaskReturnValue<TaskReturnConceptProbe,
                              std::unexpected<std::error_condition>>);

/// CRTP promise types are class types. This remains valid while the derived
/// promise is incomplete during base-class instantiation.
template <typename T>
concept TaskPromiseType = std::is_class_v<T>;

/// Values accepted by Lazy as the cached object.
template <typename T>
concept LazyValue = std::is_object_v<T> && !std::is_void_v<T>;

/// Factory result shapes accepted by Lazy. Fallible factories use the runtime
/// error_code type explicitly; arbitrary error types are not supported.
template <typename F, typename T>
concept LazyFactory = LazyValue<T> &&
                      (requires(F& factory) {
                          { std::invoke(factory) } -> std::same_as<task<T>>;
                      } || requires(F& factory) {
                          { std::invoke(factory) } ->
                              std::same_as<task<expected<T, error_code>>>;
                      });

/// Values transferred by channels must be safe to construct and destroy in
/// non-throwing channel operations.
template <typename T>
concept ChannelValue = std::is_object_v<T> && std::is_nothrow_move_constructible_v<T> &&
                       std::is_nothrow_destructible_v<T>;

template <typename P>
concept PromiseWithRuntime = requires(P& p) {
    { p.runtime() } -> std::convertible_to<RuntimeContext*>;
};

template <typename P>
concept PromiseWithCancellation = PromiseWithRuntime<P> && requires(P& promise) {
    { promise.control() } -> std::same_as<detail::TaskControl&>;
    { promise.cancellation_root() } -> std::same_as<detail::CancellationState&>;
};

/// A replaceable execution policy. Runtime owns services and task lifetime;
/// the policy owns queues, worker threads and idle wakeups.
template <typename S>
concept Scheduler = requires(S& scheduler, RuntimeContext& runtime, Runnable* r) {
    { S::background_events } -> std::convertible_to<bool>;
    scheduler.schedule(r);
    scheduler.run(runtime);
};

} // namespace muxio
