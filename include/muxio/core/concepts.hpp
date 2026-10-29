#pragma once

#include <concepts>
#include <coroutine>
#include <type_traits>
#include <utility>

#include <muxio/core/waker.hpp>

namespace muxio {

class Executor;
struct Runnable;

namespace detail {

template <typename T>
concept MemberCoAwait = requires(T&& t) {
    std::forward<T>(t).operator co_await();
};

template <typename T>
concept FreeCoAwait = requires(T&& t) {
    operator co_await(std::forward<T>(t));
};

/// Resolve the awaiter for an awaitable expression, mirroring the language
/// rules (member `operator co_await`, then free `operator co_await`, then the
/// object itself).
template <typename T>
decltype(auto) get_awaiter(T&& t) {
    if constexpr (MemberCoAwait<T>) {
        return std::forward<T>(t).operator co_await();
    } else if constexpr (FreeCoAwait<T>) {
        return operator co_await(std::forward<T>(t));
    } else {
        return std::forward<T>(t);
    }
}

} // namespace detail

/// Anything with the awaiter protocol.
template <typename T>
concept Awaiter = requires(T&& a) {
    { a.await_ready() } -> std::convertible_to<bool>;
    a.await_resume();
};

/// Anything that can appear on the right hand side of `co_await`.
template <typename T>
concept Awaitable = requires(T&& t) {
    { detail::get_awaiter(std::forward<T>(t)) } -> Awaiter;
};

/// A promise that can hand out a `Waker` for its owning task.
template <typename P>
concept PromiseWithWaker = requires(P& p) {
    { p.waker() } -> std::convertible_to<Waker>;
};

/// A promise that knows which executor drives it.
template <typename P>
concept PromiseWithExecutor = requires(P& p) {
    { p.executor() } -> std::convertible_to<Executor*>;
};

/// Anything that can accept a `Runnable` for later execution.
template <typename S>
concept Scheduler = requires(S& s, Runnable* r) {
    s.enqueue(r);
};

} // namespace muxio
