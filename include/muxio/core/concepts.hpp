#pragma once

#include <concepts>
#include <coroutine>
#include <type_traits>
#include <utility>

#include <muxio/core/waker.hpp>

namespace muxio {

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
