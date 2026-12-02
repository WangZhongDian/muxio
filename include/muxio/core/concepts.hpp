#pragma once

#include <concepts>
#include <coroutine>
#include <cstddef>
#include <expected>
#include <functional>
#include <optional>
#include <string>
#include <tuple>
#include <variant>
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
/// otherwise a converting value constructor could bypass explicit error propagation.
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

namespace detail {

/// Result of invoking F with a prvalue of type V, or with no argument when V is
/// void. A plain `std::invoke_result_t<F, void>` is invalid, so the valueless
/// result form needs its own branch.
template <typename V, typename F>
struct InvokeStepResult {
    using type = std::invoke_result_t<F, V>;
};

template <typename F>
struct InvokeStepResult<void, F> {
    using type = std::invoke_result_t<F>;
};

template <typename V, typename F>
using invoke_step_result_t =
    typename InvokeStepResult<std::remove_cvref_t<V>, std::remove_cvref_t<F>>::type;

/// Whether F is invocable with a prvalue of type V (or with no arguments when V
/// is void).
template <typename V, typename F>
struct StepInvocableImpl
    : std::bool_constant<std::invocable<std::remove_cvref_t<F>, V>> {};

template <typename F>
struct StepInvocableImpl<void, F>
    : std::bool_constant<std::invocable<std::remove_cvref_t<F>>> {};

template <typename V, typename F>
concept StepInvocable = StepInvocableImpl<V, F>::value;

/// task<expected<V, E>> shaped results.
template <typename TaskT, typename E>
struct TaskExpectedWithError : std::false_type {};

template <typename V, typename E2, typename E>
struct TaskExpectedWithError<task<std::expected<V, E2>>, E>
    : std::bool_constant<std::same_as<E2, E>> {};

template <typename TaskT>
struct TaskExpectedTraits {
    static constexpr bool valid = false;
};

template <typename V, typename E>
struct TaskExpectedTraits<task<std::expected<V, E>>> {
    static constexpr bool valid = true;
    using value_type = V;
    using error_type = E;
};

template <typename TaskT>
using task_expected_error_t = typename TaskExpectedTraits<std::remove_cvref_t<TaskT>>::error_type;

/// std::expected<U, E> returned synchronously by an async chain continuation.
template <typename R, typename E>
struct ExpectedStepShape : std::false_type {};

template <typename V, typename E2, typename E>
struct ExpectedStepShape<std::expected<V, E2>, E>
    : std::bool_constant<std::same_as<E2, E> && TaskValue<std::expected<V, E2>>> {};

/// Recovery continuations keep the value type and may select a new error type.
template <typename R, typename V>
struct AsyncRecoverShape : std::false_type {};

template <typename V2, typename E2, typename V>
    requires ExpectedError<E2>
struct AsyncRecoverShape<task<std::expected<V2, E2>>, V>
    : std::bool_constant<std::same_as<V2, V>> {};

template <typename R, typename V>
struct SyncRecoverShape : std::false_type {};

template <typename V2, typename E2, typename V>
    requires ExpectedError<E2>
struct SyncRecoverShape<std::expected<V2, E2>, V>
    : std::bool_constant<std::same_as<V2, V> && TaskValue<std::expected<V2, E2>>> {};

/// Inspection callbacks observe const references and may return anything; the
/// chain discards the result.
template <typename V, typename F>
struct InspectValueInvocable : std::false_type {};

template <typename V, typename F>
    requires(!std::is_void_v<V> && std::invocable<std::remove_cvref_t<F>, const V&>)
struct InspectValueInvocable<V, F> : std::true_type {};

template <typename F>
    requires std::invocable<std::remove_cvref_t<F>>
struct InspectValueInvocable<void, F> : std::true_type {};

template <typename E, typename F>
struct InspectErrorInvocable
    : std::bool_constant<std::invocable<std::remove_cvref_t<F>, const E&>> {};

template <typename Result, typename F>
struct AsyncThenStepImpl : std::false_type {};

template <typename V, typename E, typename F>
    requires(ExpectedError<E> && StepInvocable<V, F>)
struct AsyncThenStepImpl<std::expected<V, E>, F>
    : TaskExpectedWithError<invoke_step_result_t<V, F>, E> {};

template <typename Result, typename F>
struct SyncThenStepImpl : std::false_type {};

template <typename V, typename E, typename F>
    requires(ExpectedError<E> && StepInvocable<V, F>)
struct SyncThenStepImpl<std::expected<V, E>, F>
    : ExpectedStepShape<invoke_step_result_t<V, F>, E> {};

template <typename Result, typename F>
struct TransformStepImpl : std::false_type {};

template <typename V, typename E, typename F>
    requires(ExpectedError<E> && StepInvocable<V, F>)
struct TransformStepImpl<std::expected<V, E>, F>
    : std::bool_constant<TaskValue<std::remove_cvref_t<invoke_step_result_t<V, F>>>> {};

template <typename Result, typename F>
struct TransformErrorStepImpl : std::false_type {};

template <typename V, typename E, typename F>
    requires(ExpectedError<E> && StepInvocable<E, F>)
struct TransformErrorStepImpl<std::expected<V, E>, F>
    : std::bool_constant<
          ExpectedError<std::remove_cvref_t<invoke_step_result_t<E, F>>>> {};

template <typename Result, typename F>
struct AsyncRecoverStepImpl : std::false_type {};

template <typename V, typename E, typename F>
    requires(ExpectedError<E> && StepInvocable<E, F>)
struct AsyncRecoverStepImpl<std::expected<V, E>, F>
    : AsyncRecoverShape<invoke_step_result_t<E, F>, V> {};

template <typename Result, typename F>
struct SyncRecoverStepImpl : std::false_type {};

template <typename V, typename E, typename F>
    requires(ExpectedError<E> && StepInvocable<E, F>)
struct SyncRecoverStepImpl<std::expected<V, E>, F>
    : SyncRecoverShape<invoke_step_result_t<E, F>, V> {};

template <typename Result, typename F>
struct InspectValueStepImpl : std::false_type {};

template <typename V, typename E, typename F>
    requires ExpectedError<E>
struct InspectValueStepImpl<std::expected<V, E>, F>
    : InspectValueInvocable<V, F> {};

template <typename Result, typename F>
struct InspectErrorStepImpl : std::false_type {};

template <typename V, typename E, typename F>
    requires ExpectedError<E>
struct InspectErrorStepImpl<std::expected<V, E>, F>
    : InspectErrorInvocable<E, F> {};

} // namespace detail

/// A fallible async continuation: `F(V) -> task<expected<U, E>>` keeping the
/// enclosing error type `E`; unused for `expected<void, E>` results where `F`
/// takes no arguments.
template <typename Result, typename F>
concept AsyncThenStep =
    detail::AsyncThenStepImpl<std::remove_cvref_t<Result>, std::remove_cvref_t<F>>::value;

/// A fallible synchronous continuation: `F(V) -> expected<U, E>` keeping `E`.
template <typename Result, typename F>
concept SyncThenStep =
    detail::SyncThenStepImpl<std::remove_cvref_t<Result>, std::remove_cvref_t<F>>::value;

/// An infallible synchronous mapping: `F(V) -> U`, including `U = void`.
template <typename Result, typename F>
concept TransformStep =
    detail::TransformStepImpl<std::remove_cvref_t<Result>, std::remove_cvref_t<F>>::value;

/// A synchronous error mapping: `F(E) -> E2` for another usable error type `E2`.
template <typename Result, typename F>
concept TransformErrorStep =
    detail::TransformErrorStepImpl<std::remove_cvref_t<Result>, std::remove_cvref_t<F>>::value;

/// An async recovery: `F(E) -> task<expected<V, E2>>` preserving the value type.
template <typename Result, typename F>
concept AsyncRecoverStep =
    detail::AsyncRecoverStepImpl<std::remove_cvref_t<Result>, std::remove_cvref_t<F>>::value;

/// A synchronous recovery: `F(E) -> expected<V, E2>` preserving the value type.
template <typename Result, typename F>
concept SyncRecoverStep =
    detail::SyncRecoverStepImpl<std::remove_cvref_t<Result>, std::remove_cvref_t<F>>::value;

/// A success-path side effect observing `const V&`; the result is unchanged.
template <typename Result, typename F>
concept InspectValueStep =
    detail::InspectValueStepImpl<std::remove_cvref_t<Result>, std::remove_cvref_t<F>>::value;

/// An error-path side effect observing `const E&`; the result is unchanged.
template <typename Result, typename F>
concept InspectErrorStep =
    detail::InspectErrorStepImpl<std::remove_cvref_t<Result>, std::remove_cvref_t<F>>::value;

using ChainConceptProbe = std::expected<int, error_code>;
using AsyncChainStepProbe = task<ChainConceptProbe> (*)(int);
using SyncChainStepProbe = ChainConceptProbe (*)(int);
using PlainTaskStepProbe = task<int> (*)(int);

static_assert(AsyncThenStep<ChainConceptProbe, AsyncChainStepProbe>);
static_assert(!AsyncThenStep<ChainConceptProbe, SyncChainStepProbe>);
static_assert(!AsyncThenStep<ChainConceptProbe, PlainTaskStepProbe>);
static_assert(SyncThenStep<ChainConceptProbe, SyncChainStepProbe>);
static_assert(!SyncThenStep<ChainConceptProbe, AsyncChainStepProbe>);
static_assert(TransformStep<ChainConceptProbe, long (*)(int)>);
static_assert(!TransformStep<int, long (*)(int)>);
static_assert(TransformErrorStep<ChainConceptProbe, error_code (*)(error_code)>);
static_assert(!TransformErrorStep<ChainConceptProbe, std::errc (*)(error_code)>);
static_assert(AsyncRecoverStep<ChainConceptProbe,
                               task<ChainConceptProbe> (*)(error_code)>);
static_assert(!AsyncRecoverStep<ChainConceptProbe,
                                task<std::expected<long, error_code>> (*)(error_code)>);
static_assert(SyncRecoverStep<ChainConceptProbe, ChainConceptProbe (*)(error_code)>);
static_assert(InspectValueStep<ChainConceptProbe, void (*)(const int&)>);
static_assert(InspectErrorStep<ChainConceptProbe, void (*)(const error_code&)>);

/// CRTP promise types are class types. This remains valid while the derived
/// promise is incomplete during base-class instantiation.
template <typename T>
concept TaskPromiseType = std::is_class_v<T>;

/// Values accepted by Lazy as the cached object.
template <typename T>
concept LazyValue = std::is_object_v<T> && !std::is_void_v<T>;

/// Error domains usable by Lazy. The runtime must be able to report its own
/// cancellation and state failures in the same domain as the factory.
template <typename E>
concept LazyError = detail::ExpectedError<E> && std::constructible_from<E, error_code>;

/// Error domains that can also carry runtime failures (cancellation, admission
/// rejection, lost frames) without abandoning the user's error type.
template <typename E>
concept RuntimeError = detail::ExpectedError<E> &&
                       std::move_constructible<E> &&
                       std::constructible_from<E, error_code>;

/// The value produced by awaiting an awaitable. Used by the heterogeneous
/// select combinator to describe each branch result.
template <typename A>
using await_result_t = decltype(detail::get_awaiter(std::declval<A>()).await_resume());

/// A deferred awaitable expression used by `select`. The factory is invoked
/// inside its own branch task, so the awaitable it returns never has to be
/// movable: guaranteed copy elision constructs it directly in the branch frame.
template <typename F>
concept SelectBranch =
    std::move_constructible<F> && std::invocable<F&> &&
    std::is_object_v<std::invoke_result_t<F&>> &&
    (!std::is_reference_v<std::invoke_result_t<F&>>) &&
    Awaitable<std::remove_cvref_t<std::invoke_result_t<F&>>&&> &&
    (std::is_void_v<await_result_t<std::remove_cvref_t<std::invoke_result_t<F&>>&&>> ||
     TaskValue<std::remove_cvref_t<
         await_result_t<std::remove_cvref_t<std::invoke_result_t<F&>>&&>>>);

template <typename F>
concept FlowCallable = std::move_constructible<F> && std::destructible<F>;

template <typename T>
concept FlowStageDescriptor = std::move_constructible<T> && std::destructible<T> && requires {
    typename std::remove_cvref_t<T>::flow_stage_tag;
} && requires(std::remove_cvref_t<T>& stage) {
    stage.fn;
};

template <typename T>
concept FlowTuple = requires {
    std::tuple_size<std::remove_cvref_t<T>>::value;
};

template <typename T>
concept FlowVariant = requires {
    std::variant_size<std::remove_cvref_t<T>>::value;
};

template <typename T>
struct IsFlowIndexSequence : std::false_type {};

template <std::size_t... Indices>
struct IsFlowIndexSequence<std::index_sequence<Indices...>> : std::true_type {};

template <typename T>
concept FlowIndexSequence = IsFlowIndexSequence<std::remove_cvref_t<T>>::value;

template <typename T>
concept FlowPending = std::is_object_v<T> && std::destructible<T> && requires(T& pending) {
    { pending.await_ready() } -> std::convertible_to<bool>;
    pending.await_resume();
};

template <typename F, typename T, typename E>
concept LazyFactory = LazyValue<T> && LazyError<E> &&
                      (requires(F& factory) {
                          { std::invoke(factory) } -> std::same_as<task<T>>;
                      } || requires(F& factory) {
                          { std::invoke(factory) } ->
                              std::same_as<task<expected<T, E>>>;
                      });

/// Values transferred by channels must be safe to construct and destroy in
/// non-throwing channel operations.
template <typename T>
concept ChannelValue = std::is_object_v<T> && std::is_nothrow_move_constructible_v<T> &&
                       std::is_nothrow_destructible_v<T>;

/// State-broadcast values: each consumer receives an independent copy, so the
/// value must also be copy constructible.
template <typename T>
concept CopyableChannelValue = ChannelValue<T> && std::copy_constructible<T>;

/// Streaming decoder/encoder contract used by `io::Framed`.
///
/// `decode` inspects the front of `buffer` without consuming an incomplete
/// frame. It returns `nullopt` when more bytes are needed, a value after
/// erasing exactly one complete frame, or an error without consuming anything.
/// `encode` appends one wire frame to `out`.
template <typename C>
concept Codec = requires(C& codec, std::string& buffer,
                         const typename C::value_type& value) {
    typename C::value_type;
    {
        codec.decode(buffer)
    } -> std::same_as<std::expected<std::optional<typename C::value_type>, error_code>>;
    { codec.encode(value, buffer) } -> std::same_as<status<error_code>>;
};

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
