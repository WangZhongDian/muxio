#pragma once

#include <concepts>
#include <cstddef>
#include <expected>
#include <functional>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>

#include <muxio/coro/task.hpp>

namespace muxio {

/// A task whose success value is an explicit result channel.
template <detail::ExpectedValue T, detail::ExpectedError E = error_code>
using task_result = task<std::expected<T, E>>;

/// A task with no success value and an explicit error channel.
template <detail::ExpectedError E = error_code>
using task_status = task<std::expected<void, E>>;

namespace detail {

template <FlowCallable F>
struct FlowAndThen {
    using flow_stage_tag = void;
    F fn;
};

template <FlowCallable F>
struct FlowMap {
    using flow_stage_tag = void;
    F fn;
};

template <FlowCallable F>
struct FlowMapError {
    using flow_stage_tag = void;
    F fn;
};

template <FlowCallable F>
struct FlowRecover {
    using flow_stage_tag = void;
    F fn;
};

template <FlowCallable F>
struct FlowTap {
    using flow_stage_tag = void;
    F fn;
};

template <FlowCallable F>
struct FlowTapError {
    using flow_stage_tag = void;
    F fn;
};

template <typename T>
struct IsTask : std::false_type {};

template <TaskValue T>
struct IsTask<task<T>> : std::true_type {};

template <typename T>
concept TaskExpectedSource = std::is_object_v<std::remove_cvref_t<T>> &&
                            IsTask<std::remove_cvref_t<T>>::value && requires {
    typename std::remove_cvref_t<T>::value_type;
} && ExpectedResult<typename std::remove_cvref_t<T>::value_type>;

template <typename T>
concept FlowSource = ExpectedResult<T> || TaskExpectedSource<T>;

template <FlowSource Source>
struct FlowSourceResult {
    using type = std::remove_cvref_t<Source>;
};

template <TaskExpectedSource Source>
struct FlowSourceResult<Source> {
    using type = typename std::remove_cvref_t<Source>::value_type;
};

template <FlowSource Source>
using flow_source_result_t = typename FlowSourceResult<std::remove_cvref_t<Source>>::type;

template <ExpectedResult Input, FlowStageDescriptor Step>
struct FlowStageInfo : std::false_type {};

template <typename Input, typename Step>
concept FlowStage = ExpectedResult<Input> && FlowStageDescriptor<Step> && requires {
    typename FlowStageInfo<std::remove_cvref_t<Input>, std::remove_cvref_t<Step>>::result_type;
};

template <ExpectedResult Input, FlowStageDescriptor Step>
using flow_stage_result_t = typename FlowStageInfo<std::remove_cvref_t<Input>,
                                                   std::remove_cvref_t<Step>>::result_type;

// Async and_then returns a task, so its stage's value/error shape is obtained
// through TaskExpectedTraits rather than by exposing another task layer.
template <ResultValue V, ExpectedError E, FlowCallable F>
    requires AsyncThenStep<std::expected<V, E>, F>
struct FlowStageInfo<std::expected<V, E>, FlowAndThen<F>> : std::true_type {
    using callback_result = std::remove_cvref_t<invoke_step_result_t<V, F>>;
    using result_type = std::expected<typename TaskExpectedTraits<callback_result>::value_type,
                                      typename TaskExpectedTraits<callback_result>::error_type>;
};

template <ResultValue V, ExpectedError E, FlowCallable F>
    requires SyncThenStep<std::expected<V, E>, F>
struct FlowStageInfo<std::expected<V, E>, FlowAndThen<F>> : std::true_type {
    using result_type = std::remove_cvref_t<invoke_step_result_t<V, F>>;
};

template <ResultValue V, ExpectedError E, FlowCallable F>
    requires TransformStep<std::expected<V, E>, F>
struct FlowStageInfo<std::expected<V, E>, FlowMap<F>> : std::true_type {
    using result_type = std::expected<std::remove_cvref_t<invoke_step_result_t<V, F>>, E>;
};

template <ResultValue V, ExpectedError E, FlowCallable F>
    requires TransformErrorStep<std::expected<V, E>, F>
struct FlowStageInfo<std::expected<V, E>, FlowMapError<F>> : std::true_type {
    using result_type = std::expected<V, std::remove_cvref_t<invoke_step_result_t<E, F>>>;
};

template <ResultValue V, ExpectedError E, FlowCallable F>
    requires AsyncRecoverStep<std::expected<V, E>, F>
struct FlowStageInfo<std::expected<V, E>, FlowRecover<F>> : std::true_type {
    using callback_result = std::remove_cvref_t<invoke_step_result_t<E, F>>;
    using result_type = std::expected<typename TaskExpectedTraits<callback_result>::value_type,
                                      typename TaskExpectedTraits<callback_result>::error_type>;
};

template <ResultValue V, ExpectedError E, FlowCallable F>
    requires SyncRecoverStep<std::expected<V, E>, F>
struct FlowStageInfo<std::expected<V, E>, FlowRecover<F>> : std::true_type {
    using result_type = std::remove_cvref_t<invoke_step_result_t<E, F>>;
};

template <ResultValue V, ExpectedError E, FlowCallable F>
    requires InspectValueStep<std::expected<V, E>, F>
struct FlowStageInfo<std::expected<V, E>, FlowTap<F>> : std::true_type {
    using result_type = std::expected<V, E>;
};

template <ResultValue V, ExpectedError E, FlowCallable F>
    requires InspectErrorStep<std::expected<V, E>, F>
struct FlowStageInfo<std::expected<V, E>, FlowTapError<F>> : std::true_type {
    using result_type = std::expected<V, E>;
};

template <ExpectedResult Input, FlowStageDescriptor... Steps>
struct FlowResultTuple;

template <ExpectedResult Input>
struct FlowResultTuple<Input> {
    using type = std::tuple<Input>;
};

template <ExpectedResult Input, FlowStageDescriptor Step, FlowStageDescriptor... Rest>
    requires (FlowStage<Input, Step> && (sizeof...(Rest) == 0 || requires {
        typename FlowResultTuple<flow_stage_result_t<Input, Step>, Rest...>::type;
    }))
struct FlowResultTuple<Input, Step, Rest...> {
    using tail = typename FlowResultTuple<flow_stage_result_t<Input, Step>, Rest...>::type;
    template <FlowTuple Tuple>
        struct Prepend;
    template <ExpectedResult... Ts>
        struct Prepend<std::tuple<Ts...>> {
        using type = std::tuple<Input, Ts...>;
    };
    using type = typename Prepend<tail>::type;
};

template <ExpectedResult Input, FlowStageDescriptor... Steps>
using flow_result_tuple_t = typename FlowResultTuple<Input, Steps...>::type;

template <FlowTuple Tuple, FlowIndexSequence Indices>
struct FlowStateVariant;

template <typename... Results, std::size_t... Indices>
    requires (ExpectedResult<Results> && ...)
struct FlowStateVariant<std::tuple<Results...>, std::index_sequence<Indices...>> {
    using type = std::variant<std::monostate, std::tuple_element_t<Indices, std::tuple<Results...>>...>;
};

template <FlowTuple Tuple, FlowIndexSequence Indices>
struct FlowAwaiterVariant;

template <FlowTuple Tuple, std::size_t... Indices>
    requires (sizeof...(Indices) > 0)
struct FlowAwaiterVariant<Tuple, std::index_sequence<Indices...>> {
    using type = std::variant<std::monostate,
                              typename task<std::tuple_element_t<Indices + 1, Tuple>>::Awaiter...>;
};

template <FlowTuple Tuple>
using flow_state_variant_t = typename FlowStateVariant<
    Tuple, std::make_index_sequence<std::tuple_size_v<Tuple>>>::type;

template <FlowTuple Tuple, bool HasStages = (std::tuple_size_v<Tuple> > 1)>
struct FlowAwaiterForTuple;

template <FlowTuple Tuple>
struct FlowAwaiterForTuple<Tuple, false> {
    using type = std::variant<std::monostate>;
};

template <FlowTuple Tuple>
struct FlowAwaiterForTuple<Tuple, true> {
    using type = typename FlowAwaiterVariant<
        Tuple, std::make_index_sequence<std::tuple_size_v<Tuple> - 1>>::type;
};

template <FlowTuple Tuple>
using flow_awaiter_variant_t = typename FlowAwaiterForTuple<Tuple>::type;

template <FlowTuple Tuple>
class FlowTaskAwaiter {
public:
    using State = flow_state_variant_t<Tuple>;
    using Awaiters = flow_awaiter_variant_t<Tuple>;

    explicit FlowTaskAwaiter(State& state) noexcept : state_(&state) {}
    FlowTaskAwaiter(const FlowTaskAwaiter&) = delete;
    FlowTaskAwaiter& operator=(const FlowTaskAwaiter&) = delete;

    template <std::size_t Stage, ExpectedResult Result>
    void start(task<Result> next) noexcept {
        awaiters_.template emplace<Stage + 1>(std::move(next).operator co_await());
        active_stage_ = Stage;
    }

    [[nodiscard]] bool await_ready() const noexcept { return false; }

    template <PromiseWithRuntime Promise>
    std::coroutine_handle<> await_suspend(std::coroutine_handle<Promise> continuation) noexcept {
        return suspend<0>(continuation);
    }

    void await_resume() {
        resume<0>();
    }

private:
    template <std::size_t Index, PromiseWithRuntime Promise>
    std::coroutine_handle<> suspend(std::coroutine_handle<Promise> continuation) noexcept {
        if constexpr (Index < std::tuple_size_v<Tuple> - 1) {
            if (active_stage_ == Index) {
                return std::get<Index + 1>(awaiters_).await_suspend(continuation);
            }
            return suspend<Index + 1>(continuation);
        } else {
            std::terminate();
        }
    }

    template <std::size_t Index>
    void resume() {
        if constexpr (Index < std::tuple_size_v<Tuple> - 1) {
            if (active_stage_ == Index) {
                auto result = std::get<Index + 1>(awaiters_).await_resume();
                state_->template emplace<Index + 2>(std::move(result));
                awaiters_.template emplace<0>();
                return;
            }
            resume<Index + 1>();
        } else {
            std::terminate();
        }
    }

    State* state_;
    Awaiters awaiters_{};
    std::size_t active_stage_ = 0;
};

template <ExpectedResult Output, ExpectedResult Input>
Output forward_flow_success(Input&& input) {
    if constexpr (std::is_void_v<typename ExpectedTraits<Output>::value_type>) {
        return Output{};
    } else {
        return Output{std::move(*input)};
    }
}

template <ExpectedResult Output, ExpectedResult Input>
Output forward_flow_error(Input&& input) {
    using Error = typename ExpectedTraits<Output>::error_type;
    return Output{std::unexpected<Error>{std::move(input).error()}};
}

template <std::size_t Index, typename State, typename Stages, typename Pending,
          ExpectedResult Input, ExpectedResult Output, FlowStageDescriptor Step>
    requires (FlowVariant<State> && FlowTuple<Stages> && FlowPending<Pending> &&
              FlowStage<Input, Step>)
bool apply_flow_stage(State& state, Stages& stages, Pending& pending) {
    // Keep the active result in the variant while an async callback runs.  The
    // callback may retain a const reference or consume the value/error through
    // an rvalue reference until its child task completes.
    auto& input = std::get<Index + 1>(state);
    auto& step = std::get<Index>(stages);
    using F = std::remove_cvref_t<decltype(step.fn)>;

    if constexpr (std::same_as<Step, FlowAndThen<F>>) {
        if (!input) {
            auto next = forward_flow_error<Output>(std::move(input));
            state.template emplace<Index + 2>(std::move(next));
            return false;
        }
        if constexpr (AsyncThenStep<Input, F>) {
            if constexpr (std::is_void_v<typename ExpectedTraits<Input>::value_type>) {
                auto next = std::invoke(std::move(step.fn));
                pending.template start<Index>(std::move(next));
            } else {
                auto next = std::invoke(std::move(step.fn), std::move(*input));
                pending.template start<Index>(std::move(next));
            }
            return true;
        } else {
            if constexpr (std::is_void_v<typename ExpectedTraits<Input>::value_type>) {
                auto next = std::invoke(std::move(step.fn));
                state.template emplace<Index + 2>(std::move(next));
            } else {
                auto next = std::invoke(std::move(step.fn), std::move(*input));
                state.template emplace<Index + 2>(std::move(next));
            }
            return false;
        }
    } else if constexpr (std::same_as<Step, FlowMap<F>>) {
        using Value = typename ExpectedTraits<Output>::value_type;
        if (!input) {
            auto next = forward_flow_error<Output>(std::move(input));
            state.template emplace<Index + 2>(std::move(next));
        } else if constexpr (std::is_void_v<typename ExpectedTraits<Input>::value_type>) {
            if constexpr (std::is_void_v<Value>) {
                std::invoke(std::move(step.fn));
                auto next = Output{};
                state.template emplace<Index + 2>(std::move(next));
            } else {
                auto next = Output{std::invoke(std::move(step.fn))};
                state.template emplace<Index + 2>(std::move(next));
            }
        } else if constexpr (std::is_void_v<Value>) {
            std::invoke(std::move(step.fn), std::move(*input));
            auto next = Output{};
            state.template emplace<Index + 2>(std::move(next));
        } else {
            auto next = Output{std::invoke(std::move(step.fn), std::move(*input))};
            state.template emplace<Index + 2>(std::move(next));
        }
        return false;
    } else if constexpr (std::same_as<Step, FlowMapError<F>>) {
        if (!input) {
            auto next = Output{std::unexpected<typename ExpectedTraits<Output>::error_type>(
                std::invoke(std::move(step.fn), std::move(input).error()))};
            state.template emplace<Index + 2>(std::move(next));
        } else {
            auto next = forward_flow_success<Output>(std::move(input));
            state.template emplace<Index + 2>(std::move(next));
        }
        return false;
    } else if constexpr (std::same_as<Step, FlowRecover<F>>) {
        if (input) {
            auto next = forward_flow_success<Output>(std::move(input));
            state.template emplace<Index + 2>(std::move(next));
            return false;
        }
        if constexpr (AsyncRecoverStep<Input, F>) {
            auto next = std::invoke(std::move(step.fn), std::move(input).error());
            pending.template start<Index>(std::move(next));
            return true;
        } else {
            auto next = std::invoke(std::move(step.fn), std::move(input).error());
            state.template emplace<Index + 2>(std::move(next));
            return false;
        }
    } else if constexpr (std::same_as<Step, FlowTap<F>>) {
        if (input) {
            if constexpr (std::is_void_v<typename ExpectedTraits<Input>::value_type>) {
                std::invoke(std::move(step.fn));
            } else {
                std::invoke(std::move(step.fn), std::as_const(*input));
            }
        }
        auto next = std::move(input);
        state.template emplace<Index + 2>(std::move(next));
        return false;
    } else {
        static_assert(std::same_as<Step, FlowTapError<F>>);
        if (!input) {
            std::invoke(std::move(step.fn), std::as_const(input.error()));
        }
        auto next = std::move(input);
        state.template emplace<Index + 2>(std::move(next));
        return false;
    }
}

template <std::size_t Index, typename State, typename Stages, typename Pending,
          ExpectedResult Input, FlowStageDescriptor... Steps>
    requires (FlowVariant<State> && FlowTuple<Stages> && FlowPending<Pending> &&
              (std::tuple_size_v<Stages> == sizeof...(Steps)))
bool dispatch_flow_stage(std::size_t selected, State& state, Stages& stages, Pending& pending) {
    if constexpr (Index < sizeof...(Steps)) {
        if (selected == Index) {
            using Step = std::tuple_element_t<Index, Stages>;
            using Output = flow_stage_result_t<Input, Step>;
            return apply_flow_stage<Index, State, Stages, Pending, Input, Output, Step>(
                state, stages, pending);
        }
        using Step = std::tuple_element_t<Index, Stages>;
        using Next = flow_stage_result_t<Input, Step>;
        return dispatch_flow_stage<Index + 1, State, Stages, Pending, Next, Steps...>(
            selected, state, stages, pending);
    } else {
        std::terminate();
    }
}

template <FlowSource Source, FlowStageDescriptor... Steps>
    requires requires {
        typename flow_result_tuple_t<flow_source_result_t<Source>, Steps...>;
    }
auto run_flow(Source source, std::tuple<Steps...> stages)
    -> task<std::tuple_element_t<sizeof...(Steps),
                                 flow_result_tuple_t<flow_source_result_t<Source>, Steps...>>> {
    using Initial = flow_source_result_t<Source>;
    using Results = flow_result_tuple_t<Initial, Steps...>;
    using State = flow_state_variant_t<Results>;
    State state{};
    if constexpr (TaskExpectedSource<Source>) {
        state.template emplace<1>(co_await std::move(source));
    } else {
        state.template emplace<1>(std::move(source));
    }

    FlowTaskAwaiter<Results> pending{state};
    for (std::size_t index = 0; index < sizeof...(Steps); ++index) {
        // Synchronous stages do not suspend, so a long chain could monopolize
        // the worker. This is a cooperative-budget checkpoint and yields on
        // exhaustion. It is deliberately not treated as an abort here: the
        // pipeline's error type is not required to be constructible from
        // error_code, and async stages surface cancellation through their own
        // awaiters.
        (void)co_await cancellation_point();
        if (dispatch_flow_stage<0, State, std::tuple<Steps...>, FlowTaskAwaiter<Results>,
                                Initial, Steps...>(index, state, stages, pending)) {
            co_await pending;
        }
    }
    co_return std::move(std::get<sizeof...(Steps) + 1>(state));
}

} // namespace detail

/// A lazy, fused pipeline. The source and all operations are owned by the
/// single executor coroutine created by run()/co_await.
// The pipeline's stages are stored as a tuple. Stage-pack validity is checked
// by the append operations and by the executor's constrained entry point.
template <ExpectedResult Result, detail::FlowSource Source = task<Result>,
          FlowStageDescriptor... Steps>
class pipeline {
public:
    using value_type = Result;

    explicit pipeline(Source source) noexcept(std::is_nothrow_move_constructible_v<Source>)
        requires (sizeof...(Steps) == 0)
        : source_(std::move(source)), stages_{} {}

    pipeline(Source source, std::tuple<Steps...> stages)
        noexcept(std::is_nothrow_move_constructible_v<Source> &&
                 std::is_nothrow_move_constructible_v<std::tuple<Steps...>>)
        : source_(std::move(source)), stages_(std::move(stages)) {}

    pipeline(pipeline&&) noexcept = default;
    pipeline& operator=(pipeline&&) noexcept = default;
    pipeline(const pipeline&) = delete;
    pipeline& operator=(const pipeline&) = delete;

    template <FlowCallable F>
        requires AsyncThenStep<Result, F>
    [[nodiscard]] auto and_then(F f) && {
        return std::move(*this).append(detail::FlowAndThen<F>{std::move(f)});
    }

    template <FlowCallable F>
        requires SyncThenStep<Result, F>
    [[nodiscard]] auto and_then(F f) && {
        return std::move(*this).append(detail::FlowAndThen<F>{std::move(f)});
    }

    template <FlowCallable F>
        requires TransformStep<Result, F>
    [[nodiscard]] auto map(F f) && {
        return std::move(*this).append(detail::FlowMap<F>{std::move(f)});
    }

    template <FlowCallable F>
        requires TransformErrorStep<Result, F>
    [[nodiscard]] auto map_error(F f) && {
        return std::move(*this).append(detail::FlowMapError<F>{std::move(f)});
    }

    template <FlowCallable F>
        requires AsyncRecoverStep<Result, F>
    [[nodiscard]] auto recover(F f) && {
        return std::move(*this).append(detail::FlowRecover<F>{std::move(f)});
    }

    template <FlowCallable F>
        requires SyncRecoverStep<Result, F>
    [[nodiscard]] auto recover(F f) && {
        return std::move(*this).append(detail::FlowRecover<F>{std::move(f)});
    }

    template <FlowCallable F>
        requires InspectValueStep<Result, F>
    [[nodiscard]] auto tap(F f) && {
        return std::move(*this).append(detail::FlowTap<F>{std::move(f)});
    }

    template <FlowCallable F>
        requires InspectErrorStep<Result, F>
    [[nodiscard]] auto tap_error(F f) && {
        return std::move(*this).append(detail::FlowTapError<F>{std::move(f)});
    }

    [[nodiscard]] auto run() && noexcept {
        return detail::run_flow(std::move(source_), std::move(stages_));
    }

    [[nodiscard]] auto operator co_await() && noexcept {
        return std::move(*this).run().operator co_await();
    }

private:
    template <FlowStageDescriptor Step>
        requires detail::FlowStage<Result, Step>
    [[nodiscard]] auto append(Step step) && {
        using Next = detail::flow_stage_result_t<Result, Step>;
        auto next_stages = std::tuple_cat(std::move(stages_), std::tuple<Step>{std::move(step)});
        return pipeline<Next, Source, Steps..., Step>{std::move(source_), std::move(next_stages)};
    }

    Source source_;
    std::tuple<Steps...> stages_;
};

template <ExpectedResult T>
[[nodiscard]] auto flow(task<T> source) -> pipeline<T, task<T>> {
    return pipeline<T, task<T>>{std::move(source)};
}

template <ExpectedResult R>
[[nodiscard]] auto flow(R value) -> pipeline<R, R> {
    return pipeline<R, R>{std::move(value)};
}

} // namespace muxio
