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
    std::atomic<bool> cancelled{false};
    Waker waker{};
    TaskControl* parent = nullptr;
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
    barrier.cancelled.load(std::memory_order_acquire);
    barrier.waker;
    barrier.parent;
    barrier.cancellation;
};

template <std::size_t N>
struct RaceBarrier : BarrierState<N> {
    std::atomic<std::size_t> winner{N};
};

template <std::size_t N, RuntimeError E>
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
        barrier.parent = &handle.promise().control();
        barrier.cancellation.ctx = &barrier;
        barrier.cancellation.fn = &BarrierWait::on_parent_cancel;
        if (!handle.promise().cancellation_root().arm(barrier.cancellation)) {
            barrier.cancelled.store(true, std::memory_order_release);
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

    [[nodiscard]] status<error_code> await_resume() noexcept {
        Barrier& barrier = *barrier_;
        if (barrier.cancelled.load(std::memory_order_acquire) ||
            (barrier.parent != nullptr &&
             barrier.parent->cancellation_pending())) {
            return fail(std::errc::operation_canceled);
        }
        return {};
    }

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
        barrier->cancelled.store(true, std::memory_order_release);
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
template <TaskValue T>
auto take_join_result(JoinHandle<T>& handle) -> expected<T, error_code> {
    if (!handle.valid()) {
        return fail(std::errc::state_not_recoverable);
    }
    auto& promise = handle.handle().promise();
    TaskControl& control = promise.control();
    if (control.cancelled.load(std::memory_order_acquire)) {
        return fail(std::errc::operation_canceled);
    }
    if (!control.completed() || !promise.has_result()) {
        return fail(std::errc::state_not_recoverable);
    }
    if constexpr (std::is_void_v<T>) {
        return {};
    } else {
        return std::move(*promise.result_);
    }
}

template <std::size_t I, TaskValue T>
void take_into(JoinHandle<T>& handle, std::optional<select_value_t<T>>& slot,
               error_code& error, bool& failed) {
    if (failed) {
        return;
    }
    auto result = take_join_result(handle);
    if (!result) {
        error = result.error();
        failed = true;
        return;
    }
    if constexpr (std::is_void_v<T>) {
        slot.emplace();
    } else {
        slot.emplace(std::move(*result));
    }
}

template <TaskValue... Ts, std::size_t... Indices>
auto take_all(std::tuple<JoinHandle<Ts>...>& handles,
              std::index_sequence<Indices...>)
    -> expected<std::tuple<select_value_t<Ts>...>, error_code> {
    std::tuple<std::optional<select_value_t<Ts>>...> slots{};
    error_code error{};
    bool failed = false;
    (take_into<Indices>(std::get<Indices>(handles), std::get<Indices>(slots),
                        error, failed),
     ...);
    if (failed) {
        return fail(error);
    }
    return std::tuple<select_value_t<Ts>...>{
        std::move(*std::get<Indices>(slots))...};
}

template <TaskValue T>
auto take_race_value(JoinHandle<T>& handle)
    -> expected<select_value_t<T>, error_code> {
    auto result = take_join_result(handle);
    if (!result) {
        return fail(result.error());
    }
    if constexpr (std::is_void_v<T>) {
        return select_value_t<T>{};
    } else {
        return select_value_t<T>{std::move(*result)};
    }
}

template <FlowVariant Variant, TaskValue... Ts, std::size_t... Indices>
bool fill_variant(std::size_t index, std::optional<Variant>& out,
                  std::tuple<JoinHandle<Ts>...>& handles, error_code& error,
                  std::index_sequence<Indices...>) {
    return ((Indices == index ? [&]() -> bool {
                auto value = take_race_value(std::get<Indices>(handles));
                if (!value) {
                    error = value.error();
                    return false;
                }
                out.emplace(std::in_place_index<Indices>, std::move(*value));
                return true;
            }()
                             : false) ||
            ...);
}

template <ExpectedError E, TaskValue T>
auto take_expected_error(JoinHandle<std::expected<T, E>>& handle)
    -> std::optional<E> {
    if (!handle.valid()) {
        return std::nullopt;
    }
    auto& promise = handle.handle().promise();
    if (!promise.has_result() || promise.result_->has_value()) {
        return std::nullopt;
    }
    return std::optional<E>{std::in_place,
                            std::move(promise.result_->error())};
}

template <RuntimeError E, TaskValue... Ts, std::size_t... Indices>
auto take_try_all(std::tuple<JoinHandle<std::expected<Ts, E>>...>& handles,
                  std::index_sequence<Indices...>)
    -> expected<std::tuple<select_value_t<Ts>...>, E> {
    std::tuple<std::optional<select_value_t<Ts>>...> slots{};
    std::optional<E> error;
    bool failed = false;
    auto take = [&]<std::size_t Index>() {
        using value_type = std::tuple_element_t<Index, std::tuple<Ts...>>;
        if (failed) {
            return;
        }
        auto result = take_join_result(std::get<Index>(handles));
        if (!result) {
            error.emplace(E(result.error()));
            failed = true;
            return;
        }
        auto& inner = *result;
        if (!inner) {
            error.emplace(std::move(inner).error());
            failed = true;
            return;
        }
        if constexpr (std::is_void_v<value_type>) {
            std::get<Index>(slots).emplace();
        } else {
            std::get<Index>(slots).emplace(std::move(*inner));
        }
    };
    (take.template operator()<Indices>(), ...);
    if (failed) {
        return fail(std::move(*error));
    }
    return std::tuple<select_value_t<Ts>...>{
        std::move(*std::get<Indices>(slots))...};
}

template <SelectBranch F>
auto select_branch(F factory) -> task<select_stored_t<F>> {
    using awaitable_type = std::remove_cvref_t<std::invoke_result_t<F&>>;
    using result_type = select_await_result_t<F>;
    // Guaranteed copy elision constructs an immovable awaiter directly in the
    // branch frame. The factory itself is a movable closure.
    awaitable_type awaiter = factory();
    if constexpr (std::is_void_v<result_type>) {
        co_await std::move(awaiter);
        co_return select_stored_t<F>{};
    } else {
        co_return co_await std::move(awaiter);
    }
}

template <SelectBranch F>
auto spawn_select_branch(F factory)
    -> expected<JoinHandle<select_stored_t<F>>, error_code> {
    using awaitable_type = std::remove_cvref_t<std::invoke_result_t<F&>>;
    if constexpr (IsTask<awaitable_type>::value &&
                  !std::is_void_v<select_await_result_t<F>>) {
        // A task is already an owning coroutine; spawn it directly instead of
        // adding a wrapper frame.
        return spawn(factory());
    } else {
        return spawn(select_branch(std::move(factory)));
    }
}

} // namespace detail

/// Concurrently executes every task and joins all of them. Runtime failures
/// (admission rejection, aborted tasks) surface as the outer error; otherwise
/// the tuple preserves argument order. `void` results become `std::monostate`.
template <TaskValue... Ts>
[[nodiscard]] auto when_all(task<Ts>... tasks)
    -> task<expected<std::tuple<detail::select_value_t<Ts>...>, error_code>> {
    using result_type =
        expected<std::tuple<detail::select_value_t<Ts>...>, error_code>;
    if constexpr (sizeof...(Ts) == 0) {
        co_return std::tuple<detail::select_value_t<Ts>...>{};
    } else {
        std::tuple<task<Ts>...> pending{std::move(tasks)...};
        std::tuple<JoinHandle<Ts>...> handles;
        detail::BarrierState<sizeof...(Ts)> barrier;
        bool spawn_failed = false;
        error_code spawn_error{};
        auto spawn_one = [&]<std::size_t Index>() {
            auto spawned = spawn(std::move(std::get<Index>(pending)));
            if (!spawned) {
                spawn_failed = true;
                spawn_error = spawned.error();
                return false;
            }
            std::get<Index>(handles) = std::move(*spawned);
            auto& control =
                std::get<Index>(handles).handle().promise().control();
            barrier.children[Index] = &control;
            barrier.contexts[Index] = &barrier;
            barrier.callbacks[Index] =
                &detail::group_child_done<decltype(barrier)>;
            return true;
        };
        [&]<std::size_t... Indices>(std::index_sequence<Indices...>) {
            ((void)(!spawn_failed && spawn_one.template operator()<Indices>()),
             ...);
        }(std::index_sequence_for<Ts...>{});
        if (spawn_failed) {
            co_return result_type{fail(spawn_error)};
        }
        auto barrier_result = co_await detail::BarrierWait{barrier};
        if (!barrier_result) {
            co_return result_type{fail(barrier_result.error())};
        }
        auto values = detail::take_all<Ts...>(
            handles, std::index_sequence_for<Ts...>{});
        if (!values) {
            co_return result_type{fail(values.error())};
        }
        co_return std::move(*values);
    }
}

/// Concurrently executes fallible tasks sharing one error type. The first
/// failure requests cancellation of every sibling, then waits for the full
/// barrier before returning that error. Parent cancellation maps to
/// `operation_canceled` in E's domain.
template <typename E, TaskValue... Ts>
    requires RuntimeError<E>
[[nodiscard]] auto try_join(task<std::expected<Ts, E>>... tasks)
    -> task<std::expected<std::tuple<detail::select_value_t<Ts>...>, E>> {
    using result_type =
        std::expected<std::tuple<detail::select_value_t<Ts>...>, E>;
    if constexpr (sizeof...(Ts) == 0) {
        co_return std::tuple<detail::select_value_t<Ts>...>{};
    } else {
        std::tuple<task<std::expected<Ts, E>>...> pending{
            std::move(tasks)...};
        std::tuple<JoinHandle<std::expected<Ts, E>>...> handles;
        detail::TryJoinBarrier<sizeof...(Ts), E> barrier;
        std::array<detail::TryJoinSlot<decltype(barrier)>, sizeof...(Ts)>
            slots{};
        bool spawn_failed = false;
        error_code spawn_error{};
        auto spawn_one = [&]<std::size_t Index>() {
            auto spawned = spawn(std::move(std::get<Index>(pending)));
            if (!spawned) {
                spawn_failed = true;
                spawn_error = spawned.error();
                return false;
            }
            std::get<Index>(handles) = std::move(*spawned);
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
            return true;
        };
        [&]<std::size_t... Indices>(std::index_sequence<Indices...>) {
            ((void)(!spawn_failed && spawn_one.template operator()<Indices>()),
             ...);
        }(std::index_sequence_for<Ts...>{});
        if (spawn_failed) {
            co_return result_type{fail_as<E>(spawn_error)};
        }
        auto barrier_result = co_await detail::BarrierWait{barrier};
        if (!barrier_result) {
            co_return result_type{fail_as<E>(barrier_result.error())};
        }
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
            if (!found || !error) {
                co_return result_type{fail_as<E>(
                    std::make_error_code(std::errc::state_not_recoverable))};
            }
            co_return result_type{fail(std::move(*error))};
        }
        auto values = detail::take_try_all<E, Ts...>(
            handles, std::index_sequence_for<Ts...>{});
        if (!values) {
            co_return result_type{fail(std::move(values).error())};
        }
        co_return std::move(*values);
    }
}

/// Races heterogeneous tasks. The first completion wins, every loser is
/// cancelled, and all branches are joined before the winner is returned.
/// The variant alternative index identifies the winning argument.
template <TaskValue... Ts>
    requires(sizeof...(Ts) > 0)
[[nodiscard]] auto when_any(task<Ts>... tasks)
    -> task<expected<std::variant<detail::select_value_t<Ts>...>, error_code>> {
    using variant_type = std::variant<detail::select_value_t<Ts>...>;
    using result_type = expected<variant_type, error_code>;
    using barrier_type = detail::RaceBarrier<sizeof...(Ts)>;

    std::tuple<task<Ts>...> pending{std::move(tasks)...};
    std::tuple<JoinHandle<Ts>...> handles;
    barrier_type barrier;
    std::array<detail::RaceSlot<barrier_type>, sizeof...(Ts)> slots{};
    bool spawn_failed = false;
    error_code spawn_error{};
    auto spawn_one = [&]<std::size_t Index>() {
        auto spawned = spawn(std::move(std::get<Index>(pending)));
        if (!spawned) {
            spawn_failed = true;
            spawn_error = spawned.error();
            return false;
        }
        std::get<Index>(handles) = std::move(*spawned);
        barrier.children[Index] =
            &std::get<Index>(handles).handle().promise().control();
        slots[Index].barrier = &barrier;
        slots[Index].index = Index;
        barrier.contexts[Index] = &slots[Index];
        barrier.callbacks[Index] =
            &detail::race_child_done<barrier_type>;
        return true;
    };
    [&]<std::size_t... Indices>(std::index_sequence<Indices...>) {
        ((void)(!spawn_failed && spawn_one.template operator()<Indices>()), ...);
    }(std::index_sequence_for<Ts...>{});
    if (spawn_failed) {
        co_return result_type{fail(spawn_error)};
    }
    auto barrier_result = co_await detail::BarrierWait{barrier};
    if (!barrier_result) {
        co_return result_type{fail(barrier_result.error())};
    }
    const std::size_t winner = barrier.winner.load(std::memory_order_acquire);
    if (winner == sizeof...(Ts)) {
        co_return result_type{
            fail(std::make_error_code(std::errc::state_not_recoverable))};
    }
    std::optional<variant_type> out;
    error_code fill_error{};
    if (!detail::fill_variant<variant_type, Ts...>(
            winner, out, handles, fill_error,
            std::index_sequence_for<Ts...>{})) {
        co_return result_type{fail(fill_error)};
    }
    co_return std::move(*out);
}

/// Races heterogeneous awaitable expressions. Each factory runs in its own
/// branch task, which gives the branch an independent cancellation domain and
/// lets immovable awaiters be constructed directly in place. The first branch
/// to complete wins; losers are cancelled and joined before returning.
template <SelectBranch... Fs>
    requires(sizeof...(Fs) > 0)
[[nodiscard]] auto select(Fs... factories)
    -> task<expected<
        std::variant<detail::select_stored_t<Fs>...>, error_code>> {
    using variant_type = std::variant<detail::select_stored_t<Fs>...>;
    using result_type = expected<variant_type, error_code>;
    using barrier_type = detail::RaceBarrier<sizeof...(Fs)>;

    std::tuple<Fs...> pending{std::move(factories)...};
    std::tuple<JoinHandle<detail::select_stored_t<Fs>>...> handles;
    barrier_type barrier;
    std::array<detail::RaceSlot<barrier_type>, sizeof...(Fs)> slots{};
    bool spawn_failed = false;
    error_code spawn_error{};
    auto spawn_one = [&]<std::size_t Index>() {
        auto spawned =
            detail::spawn_select_branch(std::move(std::get<Index>(pending)));
        if (!spawned) {
            spawn_failed = true;
            spawn_error = spawned.error();
            return false;
        }
        std::get<Index>(handles) = std::move(*spawned);
        barrier.children[Index] =
            &std::get<Index>(handles).handle().promise().control();
        slots[Index].barrier = &barrier;
        slots[Index].index = Index;
        barrier.contexts[Index] = &slots[Index];
        barrier.callbacks[Index] = &detail::race_child_done<barrier_type>;
        return true;
    };
    [&]<std::size_t... Indices>(std::index_sequence<Indices...>) {
        ((void)(!spawn_failed && spawn_one.template operator()<Indices>()), ...);
    }(std::index_sequence_for<Fs...>{});
    if (spawn_failed) {
        co_return result_type{fail(spawn_error)};
    }
    auto barrier_result = co_await detail::BarrierWait{barrier};
    if (!barrier_result) {
        co_return result_type{fail(barrier_result.error())};
    }
    const std::size_t winner = barrier.winner.load(std::memory_order_acquire);
    if (winner == sizeof...(Fs)) {
        co_return result_type{
            fail(std::make_error_code(std::errc::state_not_recoverable))};
    }
    std::optional<variant_type> out;
    error_code fill_error{};
    if (!detail::fill_variant<variant_type, detail::select_stored_t<Fs>...>(
            winner, out, handles, fill_error,
            std::index_sequence_for<Fs...>{})) {
        co_return result_type{fail(fill_error)};
    }
    co_return std::move(*out);
}

} // namespace muxio
