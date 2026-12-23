#pragma once

#include <array>
#include <atomic>
#include <concepts>
#include <coroutine>
#include <cstddef>
#include <expected>
#include <optional>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>

#include <muxio/api/runtime.hpp>
#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>
#include <muxio/core/waker.hpp>
#include <muxio/coro/flow.hpp>
#include <muxio/coro/task.hpp>

namespace muxio {

namespace detail {

/// Branch values stored by `when_all`, `when_any` and `select`. A `void`
/// branch has no value, so the tuple/variant surface uses `std::monostate`.
template <typename T>
using select_value_t =
    std::conditional_t<std::is_void_v<T>, std::monostate, std::remove_cvref_t<T>>;

template <typename F>
using select_await_result_t =
    await_result_t<std::remove_cvref_t<std::invoke_result_t<F&>>&&>;

template <typename F>
using select_stored_t = select_value_t<select_await_result_t<F>>;

/// The fixed-shape state shared by a combinator barrier and its child
/// callbacks. Each branch is an independent root task; the barrier also acts as
/// the cancellation barrier, so no child can outlive the owning frame.
template <std::size_t N>
struct BarrierState {
    static constexpr std::size_t count = N;

    std::array<TaskControl*, N> children{};
    std::array<void*, N> contexts{};
    std::array<void (*)(void*) noexcept, N> callbacks{};
    std::atomic<std::size_t> remaining{N};
    Waker waker{};
    CancellationNode cancellation{};

    BarrierState() noexcept = default;
    BarrierState(const BarrierState&) = delete;
    BarrierState& operator=(const BarrierState&) = delete;
};

template <typename B>
concept ChildBarrier = requires(B& barrier, std::size_t index) {
    { B::count } -> std::convertible_to<std::size_t>;
    barrier.children[index];
    barrier.contexts[index];
    barrier.callbacks[index];
    barrier.remaining.load(std::memory_order_acquire);
    barrier.waker;
    barrier.cancellation;
};

template <std::size_t N>
struct RaceBarrier : BarrierState<N> {
    std::atomic<std::size_t> winner{N};
};

template <std::size_t N>
struct TryJoinBarrier : BarrierState<N> {
    std::atomic<std::size_t> first_error{N};
};

/// Suspends the combinator until every armed child completed. Parent
/// cancellation is delivered as a callback that requests sibling cancellation
/// but never wakes early: the final child completion is the barrier wake.
template <ChildBarrier Barrier>
class BarrierWait {
public:
    explicit BarrierWait(Barrier& barrier) noexcept : barrier_(&barrier) {}
    BarrierWait(const BarrierWait&) = delete;
    BarrierWait& operator=(const BarrierWait&) = delete;

    [[nodiscard]] bool await_ready() const noexcept { return false; }

    template <typename Promise>
        requires PromiseWithWaker<Promise> && PromiseWithCancellation<Promise>
    bool await_suspend(std::coroutine_handle<Promise> handle) noexcept {
        Barrier& barrier = *barrier_;
        barrier.waker = handle.promise().waker();
        barrier.cancellation.ctx = &barrier;
        barrier.cancellation.fn = &BarrierWait::on_parent_cancel;
        if (!handle.promise().cancellation_root().arm(barrier.cancellation)) {
            cancel_all(barrier);
        }
        for (std::size_t index = 0; index < Barrier::count; ++index) {
            TaskControl* child = barrier.children[index];
            if (child == nullptr) {
                continue;
            }
            // A child may complete before we arm it. Running the callback here
            // keeps the remaining count exact and lets first-error/winner
            // selection observe that completion.
            if (!child->arm_completion(barrier.contexts[index],
                                       barrier.callbacks[index])) {
                barrier.callbacks[index](barrier.contexts[index]);
            }
        }
        return barrier.remaining.load(std::memory_order_acquire) != 0;
    }

    void await_resume() noexcept {}

    ~BarrierWait() {
        Barrier& barrier = *barrier_;
        (void)barrier.cancellation.disarm();
        // The frame that owns the barrier is about to disappear. Join any
        // in-flight child callback before its context becomes dangling.
        for (std::size_t index = 0; index < Barrier::count; ++index) {
            if (barrier.children[index] != nullptr) {
                barrier.children[index]->disarm_completion(
                    barrier.contexts[index]);
            }
        }
    }

private:
    static void on_parent_cancel(CancellationNode* node) noexcept {
        auto* barrier = static_cast<Barrier*>(node->ctx);
        cancel_all(*barrier);
    }

    static void cancel_all(Barrier& barrier) noexcept {
        for (std::size_t index = 0; index < Barrier::count; ++index) {
            if (barrier.children[index] != nullptr) {
                barrier.children[index]->cancel();
            }
        }
    }

    Barrier* barrier_;
};

template <ChildBarrier Barrier>
void group_child_done(void* ctx) noexcept {
    auto* barrier = static_cast<Barrier*>(ctx);
    if (barrier->remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
        barrier->waker.wake();
    }
}

template <ChildBarrier Barrier>
struct RaceSlot {
    Barrier* barrier = nullptr;
    std::size_t index = 0;
};

template <ChildBarrier Barrier>
void race_child_done(void* ctx) noexcept {
    auto* slot = static_cast<RaceSlot<Barrier>*>(ctx);
    Barrier& barrier = *slot->barrier;
    std::size_t expected = Barrier::count;
    if (barrier.winner.compare_exchange_strong(
            expected, slot->index, std::memory_order_acq_rel,
            std::memory_order_acquire)) {
        // Request cancellation for every loser immediately. They are still
        // joined by the barrier, so their frames cannot outlive this state.
        for (std::size_t index = 0; index < Barrier::count; ++index) {
            if (index != slot->index && barrier.children[index] != nullptr) {
                barrier.children[index]->cancel();
            }
        }
    }
    if (barrier.remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
        barrier.waker.wake();
    }
}

template <ChildBarrier Barrier>
struct TryJoinSlot {
    Barrier* barrier = nullptr;
    std::size_t index = 0;
    bool (*failed)(void*) noexcept = nullptr;
    void* promise = nullptr;
};

template <TaskValue T, ExpectedError E>
bool expected_task_failed(void* promise) noexcept {
    auto& typed = *static_cast<TaskPromise<std::expected<T, E>>*>(promise);
    return typed.has_result() && !typed.result_->has_value();
}

template <ChildBarrier Barrier>
void try_join_child_done(void* ctx) noexcept {
    auto* slot = static_cast<TryJoinSlot<Barrier>*>(ctx);
    Barrier& barrier = *slot->barrier;
    if (slot->failed(slot->promise)) {
        std::size_t expected = Barrier::count;
        if (barrier.first_error.compare_exchange_strong(
                expected, slot->index, std::memory_order_acq_rel,
                std::memory_order_acquire)) {
            for (std::size_t index = 0; index < Barrier::count; ++index) {
                if (index != slot->index && barrier.children[index] != nullptr) {
                    barrier.children[index]->cancel();
                }
            }
        }
    }
    if (barrier.remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
        barrier.waker.wake();
    }
}

/// Reads a completed child without suspending. The owning JoinHandle must stay
/// alive until this returns; its destructor reclaims the frame afterwards.
/// A combinator barrier guarantees completion, so an invalid or incomplete
/// child is an internal invariant violation.
template <TaskValue T>
T take_join_value(JoinHandle<T>& handle) {
    if (!handle.valid()) [[unlikely]] {
        fatal("combinator observed an invalid child handle");
    }
    auto& promise = handle.handle().promise();
    if (!promise.control().completed() || !promise.has_result()) [[unlikely]] {
        fatal("combinator observed an incomplete child");
    }
    if constexpr (std::is_void_v<T>) {
        return;
    } else {
        return std::move(*promise.result_);
    }
}

template <std::size_t I, TaskValue T>
void take_into(JoinHandle<T>& handle, std::optional<select_value_t<T>>& slot) {
    if constexpr (std::is_void_v<T>) {
        take_join_value(handle);
        slot.emplace();
    } else {
        slot.emplace(take_join_value(handle));
    }
}

template <TaskValue... Ts, std::size_t... Indices>
auto take_all(std::tuple<JoinHandle<Ts>...>& handles,
              std::index_sequence<Indices...>)
    -> std::tuple<select_value_t<Ts>...> {
    std::tuple<std::optional<select_value_t<Ts>>...> slots{};
    (take_into<Indices>(std::get<Indices>(handles), std::get<Indices>(slots)),
     ...);
    return std::tuple<select_value_t<Ts>...>{
        std::move(*std::get<Indices>(slots))...};
}

template <TaskValue T>
auto take_race_value(JoinHandle<T>& handle) -> select_value_t<T> {
    if constexpr (std::is_void_v<T>) {
        take_join_value(handle);
        return select_value_t<T>{};
    } else {
        return select_value_t<T>{take_join_value(handle)};
    }
}

template <FlowVariant Variant, TaskValue... Ts, std::size_t... Indices>
auto take_winner(std::size_t index, std::tuple<JoinHandle<Ts>...>& handles,
                 std::index_sequence<Indices...>) -> Variant {
    std::optional<Variant> out;
    ((Indices == index
          ? (out.emplace(std::in_place_index<Indices>,
                         take_race_value(std::get<Indices>(handles))),
             true)
          : false) ||
     ...);
    if (!out) [[unlikely]] {
        fatal("combinator race produced no winner");
    }
    return std::move(*out);
}

template <ExpectedError E, TaskValue T>
auto take_expected_error(JoinHandle<std::expected<T, E>>& handle) -> E {
    auto result = take_join_value(handle);
    if (result) [[unlikely]] {
        fatal("try_join lost its failing child");
    }
    return std::move(result).error();
}

template <typename E, TaskValue... Ts, std::size_t... Indices>
auto take_try_all(std::tuple<JoinHandle<std::expected<Ts, E>>...>& handles,
                  std::index_sequence<Indices...>)
    -> std::tuple<select_value_t<Ts>...> {
    std::tuple<std::optional<select_value_t<Ts>>...> slots{};
    auto take = [&]<std::size_t Index>() {
        using value_type = std::tuple_element_t<Index, std::tuple<Ts...>>;
        auto inner = take_join_value(std::get<Index>(handles));
        if (!inner) [[unlikely]] {
            fatal("try_join observed a failure without a winner");
        }
        if constexpr (std::is_void_v<value_type>) {
            std::get<Index>(slots).emplace();
        } else {
            std::get<Index>(slots).emplace(std::move(*inner));
        }
    };
    (take.template operator()<Indices>(), ...);
    return std::tuple<select_value_t<Ts>...>{
        std::move(*std::get<Indices>(slots))...};
}

template <SelectBranch F>
auto select_branch(F factory) -> task<select_stored_t<F>> {
    using awaitable_type = std::remove_cvref_t<std::invoke_result_t<F&>>;
    using result_type = select_await_result_t<F>;
    // Guaranteed copy elision constructs an immovable awaiter directly in the
    // branch frame. `factory` also lives in this frame, so a coroutine-lambda
    // factory whose operator() coroutine borrows `this` (its closure captures)
    // keeps the closure alive across every suspension until the await ends.
    awaitable_type awaiter = factory();
    if constexpr (std::is_void_v<result_type>) {
        co_await std::move(awaiter);
        co_return select_stored_t<F>{};
    } else {
        co_return co_await std::move(awaiter);
    }
}

/// Fork an already-admitted operation into implementation-owned branches.
/// Unlike public submission this never crosses an admission boundary: the
/// parent retains active work until the barrier has joined every branch, and
/// binding/scheduling performs no system operation that can be rejected.
template <TaskValue T>
[[nodiscard]] auto fork_branch(task<T> child) -> JoinHandle<T> {
    if (!child.valid() || t_runtime == nullptr) [[unlikely]] {
        fatal("combinator requires valid tasks in an active runtime");
    }
    auto h = child.release();
    h.promise().bind(t_runtime, true);
    h.promise().schedule();
    return JoinHandle<T>{h};
}

} // namespace detail

/// Concurrently executes every task and joins all of them. Each child's value
/// is preserved as-is; `void` results become `std::monostate`. Parent
/// cancellation requests sibling cancellation but never replaces their results
/// with a synthesized error.
template <TaskValue... Ts>
[[nodiscard]] auto when_all(task<Ts>... tasks)
    -> task<std::tuple<detail::select_value_t<Ts>...>> {
    if constexpr (sizeof...(Ts) == 0) {
        co_return std::tuple<detail::select_value_t<Ts>...>{};
    } else {
        std::tuple<task<Ts>...> pending{std::move(tasks)...};
        std::apply([](const auto&... child) {
            if (!(child.valid() && ...)) detail::fatal("when_all requires valid tasks");
        }, pending);
        std::tuple<JoinHandle<Ts>...> handles;
        detail::BarrierState<sizeof...(Ts)> barrier;
        auto spawn_one = [&]<std::size_t Index>() {
            std::get<Index>(handles) =
                detail::fork_branch(std::move(std::get<Index>(pending)));
            auto& control =
                std::get<Index>(handles).handle().promise().control();
            barrier.children[Index] = &control;
            barrier.contexts[Index] = &barrier;
            barrier.callbacks[Index] =
                &detail::group_child_done<decltype(barrier)>;
        };
        [&]<std::size_t... Indices>(std::index_sequence<Indices...>) {
            (spawn_one.template operator()<Indices>(), ...);
        }(std::index_sequence_for<Ts...>{});
        co_await detail::BarrierWait{barrier};
        co_return detail::take_all<Ts...>(
            handles, std::index_sequence_for<Ts...>{});
    }
}

/// Concurrently executes fallible tasks sharing one error type. The first
/// failure requests cancellation of every sibling, then waits for the full
/// barrier before returning that error. Parent cancellation never invents a
/// runtime error in E's domain; it only requests sibling cancellation.
template <typename E, TaskValue... Ts>
    requires detail::ExpectedError<E>
[[nodiscard]] auto try_join(task<std::expected<Ts, E>>... tasks)
    -> task<std::expected<std::tuple<detail::select_value_t<Ts>...>, E>> {
    using result_type =
        std::expected<std::tuple<detail::select_value_t<Ts>...>, E>;
    if constexpr (sizeof...(Ts) == 0) {
        co_return std::tuple<detail::select_value_t<Ts>...>{};
    } else {
        std::tuple<task<std::expected<Ts, E>>...> pending{
            std::move(tasks)...};
        std::apply([](const auto&... child) {
            if (!(child.valid() && ...)) detail::fatal("try_join requires valid tasks");
        }, pending);
        std::tuple<JoinHandle<std::expected<Ts, E>>...> handles;
        detail::TryJoinBarrier<sizeof...(Ts)> barrier;
        std::array<detail::TryJoinSlot<decltype(barrier)>, sizeof...(Ts)>
            slots{};
        auto spawn_one = [&]<std::size_t Index>() {
            std::get<Index>(handles) =
                detail::fork_branch(std::move(std::get<Index>(pending)));
            auto& promise = std::get<Index>(handles).handle().promise();
            using value_type =
                std::tuple_element_t<Index, std::tuple<Ts...>>;
            barrier.children[Index] = &promise.control();
            slots[Index].barrier = &barrier;
            slots[Index].index = Index;
            slots[Index].failed =
                &detail::expected_task_failed<value_type, E>;
            slots[Index].promise = &promise;
            barrier.contexts[Index] = &slots[Index];
            barrier.callbacks[Index] =
                &detail::try_join_child_done<decltype(barrier)>;
        };
        [&]<std::size_t... Indices>(std::index_sequence<Indices...>) {
            (spawn_one.template operator()<Indices>(), ...);
        }(std::index_sequence_for<Ts...>{});
        co_await detail::BarrierWait{barrier};
        const std::size_t first_error =
            barrier.first_error.load(std::memory_order_acquire);
        if (first_error != sizeof...(Ts)) {
            std::optional<E> error;
            const bool found =
                [&]<std::size_t... Indices>(std::index_sequence<Indices...>) {
                    return ((Indices == first_error
                                 ? (error = detail::take_expected_error(
                                        std::get<Indices>(handles)),
                                    true)
                                 : false) ||
                            ...);
                }(std::index_sequence_for<Ts...>{});
            if (!found || !error) [[unlikely]] {
                detail::fatal("try_join observed a failure without a child");
            }
            co_return result_type{std::unexpected<E>{std::move(*error)}};
        }
        co_return detail::take_try_all<E, Ts...>(
            handles, std::index_sequence_for<Ts...>{});
    }
}

/// Races heterogeneous tasks. The first completion wins, every loser is
/// cancelled, and all branches are joined before the winner is returned.
/// The variant alternative index identifies the winning argument.
template <TaskValue... Ts>
    requires(sizeof...(Ts) > 0)
[[nodiscard]] auto when_any(task<Ts>... tasks)
    -> task<std::variant<detail::select_value_t<Ts>...>> {
    using variant_type = std::variant<detail::select_value_t<Ts>...>;
    using barrier_type = detail::RaceBarrier<sizeof...(Ts)>;

    std::tuple<task<Ts>...> pending{std::move(tasks)...};
    std::apply([](const auto&... child) {
        if (!(child.valid() && ...)) detail::fatal("when_any requires valid tasks");
    }, pending);
    std::tuple<JoinHandle<Ts>...> handles;
    barrier_type barrier;
    std::array<detail::RaceSlot<barrier_type>, sizeof...(Ts)> slots{};
    auto spawn_one = [&]<std::size_t Index>() {
        std::get<Index>(handles) =
            detail::fork_branch(std::move(std::get<Index>(pending)));
        barrier.children[Index] =
            &std::get<Index>(handles).handle().promise().control();
        slots[Index].barrier = &barrier;
        slots[Index].index = Index;
        barrier.contexts[Index] = &slots[Index];
        barrier.callbacks[Index] =
            &detail::race_child_done<barrier_type>;
    };
    [&]<std::size_t... Indices>(std::index_sequence<Indices...>) {
        (spawn_one.template operator()<Indices>(), ...);
    }(std::index_sequence_for<Ts...>{});
    co_await detail::BarrierWait{barrier};
    const std::size_t winner = barrier.winner.load(std::memory_order_acquire);
    if (winner == sizeof...(Ts)) [[unlikely]] {
        detail::fatal("when_any completed without a winner");
    }
    co_return detail::take_winner<variant_type, Ts...>(
        winner, handles, std::index_sequence_for<Ts...>{});
}

/// Races heterogeneous awaitable expressions. Each factory runs in its own
/// branch task, which gives the branch an independent cancellation domain and
/// lets immovable awaiters be constructed directly in place. The first branch
/// to complete wins; losers are cancelled and joined before returning.
template <SelectBranch... Fs>
    requires(sizeof...(Fs) > 0)
[[nodiscard]] auto select(Fs... factories)
    -> task<std::variant<detail::select_stored_t<Fs>...>> {
    using variant_type = std::variant<detail::select_stored_t<Fs>...>;
    using barrier_type = detail::RaceBarrier<sizeof...(Fs)>;

    // Every branch runs inside select_branch: a task-returning coroutine lambda
    // stores only a pointer to its closure, and C++ has no standard trait that
    // distinguishes such a factory from an eager function returning task<T>.
    // Spawning factory() directly here would leave that closure dangling once
    // this frame's factory parameters go away.
    std::tuple<task<detail::select_stored_t<Fs>>...> pending{
        detail::select_branch(std::move(factories))...};
    std::apply([](const auto&... child) {
        if (!(child.valid() && ...)) detail::fatal("select requires valid branch tasks");
    }, pending);
    std::tuple<JoinHandle<detail::select_stored_t<Fs>>...> handles;
    barrier_type barrier;
    std::array<detail::RaceSlot<barrier_type>, sizeof...(Fs)> slots{};
    auto spawn_one = [&]<std::size_t Index>() {
        std::get<Index>(handles) =
            detail::fork_branch(std::move(std::get<Index>(pending)));
        barrier.children[Index] =
            &std::get<Index>(handles).handle().promise().control();
        slots[Index].barrier = &barrier;
        slots[Index].index = Index;
        barrier.contexts[Index] = &slots[Index];
        barrier.callbacks[Index] = &detail::race_child_done<barrier_type>;
    };
    [&]<std::size_t... Indices>(std::index_sequence<Indices...>) {
        (spawn_one.template operator()<Indices>(), ...);
    }(std::index_sequence_for<Fs...>{});
    co_await detail::BarrierWait{barrier};
    const std::size_t winner = barrier.winner.load(std::memory_order_acquire);
    if (winner == sizeof...(Fs)) [[unlikely]] {
        detail::fatal("select completed without a winner");
    }
    co_return detail::take_winner<variant_type, detail::select_stored_t<Fs>...>(
        winner, handles, std::index_sequence_for<Fs...>{});
}

} // namespace muxio
