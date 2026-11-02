#pragma once

#include <expected>
#include <utility>

#include <muxio/coro/task.hpp>

namespace muxio {

/// A task whose success value is an explicit result channel.
template <detail::ExpectedValue T, detail::ExpectedError E = error_code>
using task_result = task<std::expected<T, E>>;

/// A task with no success value and an explicit error channel.
template <detail::ExpectedError E = error_code>
using task_status = task<std::expected<void, E>>;

/// Lazy, typed flow adapter for a task carrying std::expected.
template <TaskValue T>
class pipeline {
public:
    explicit pipeline(task<T> source) noexcept : source_(std::move(source)) {}

    pipeline(pipeline&&) noexcept = default;
    pipeline& operator=(pipeline&&) noexcept = default;
    pipeline(const pipeline&) = delete;
    pipeline& operator=(const pipeline&) = delete;

    template <typename F>
        requires AsyncThenStep<T, F>
    [[nodiscard]] auto and_then(F f) && {
        auto next = std::move(source_).and_then(std::move(f));
        return pipeline<typename decltype(next)::value_type>{std::move(next)};
    }

    template <typename F>
        requires SyncThenStep<T, F>
    [[nodiscard]] auto and_then(F f) && {
        auto next = std::move(source_).and_then(std::move(f));
        return pipeline<typename decltype(next)::value_type>{std::move(next)};
    }

    template <typename F>
        requires TransformStep<T, F>
    [[nodiscard]] auto map(F f) && {
        auto next = std::move(source_).transform(std::move(f));
        return pipeline<typename decltype(next)::value_type>{std::move(next)};
    }

    template <typename F>
        requires TransformErrorStep<T, F>
    [[nodiscard]] auto map_error(F f) && {
        auto next = std::move(source_).transform_error(std::move(f));
        return pipeline<typename decltype(next)::value_type>{std::move(next)};
    }

    template <typename F>
        requires AsyncRecoverStep<T, F>
    [[nodiscard]] auto recover(F f) && {
        auto next = std::move(source_).or_else(std::move(f));
        return pipeline<typename decltype(next)::value_type>{std::move(next)};
    }

    template <typename F>
        requires SyncRecoverStep<T, F>
    [[nodiscard]] auto recover(F f) && {
        auto next = std::move(source_).or_else(std::move(f));
        return pipeline<typename decltype(next)::value_type>{std::move(next)};
    }

    template <typename F>
        requires InspectValueStep<T, F>
    [[nodiscard]] auto tap(F f) && {
        auto next = std::move(source_).inspect(std::move(f));
        return pipeline<typename decltype(next)::value_type>{std::move(next)};
    }

    template <typename F>
        requires InspectErrorStep<T, F>
    [[nodiscard]] auto tap_error(F f) && {
        auto next = std::move(source_).inspect_error(std::move(f));
        return pipeline<typename decltype(next)::value_type>{std::move(next)};
    }

    [[nodiscard]] task<T> run() && noexcept { return std::move(source_); }

    [[nodiscard]] auto operator co_await() && noexcept {
        return std::move(source_).operator co_await();
    }

private:
    task<T> source_;
};

template <TaskValue T>
[[nodiscard]] auto flow(task<T> source) -> pipeline<T> {
    return pipeline<T>{std::move(source)};
}

/// Lift a synchronous std::expected into a lazy task for the pipeline head.
template <ExpectedResult R>
[[nodiscard]] auto flow(R value) -> pipeline<R> {
    auto lift = [](R result) -> task<R> { co_return std::move(result); };
    return pipeline<R>{lift(std::move(value))};
}

} // namespace muxio
