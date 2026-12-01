#pragma once

#include <concepts>
#include <coroutine>
#include <expected>
#include <functional>
#include <mutex>
#include <optional>
#include <type_traits>
#include <utility>

#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/sync/once.hpp>

namespace muxio::sync {

/// Shared, lazily initialized value. Exactly one factory runs at a time;
/// successful values are cached forever, while errors permit a later retry.
/// Cooperative cancellation unwinds the initializer's claim on return of an
/// operation error. An abruptly aborted initializer releases its claim during
/// frame teardown. Returned references do not synchronize mutations of T and
/// cannot outlive this Lazy. T must be a value type; Lazy<void> is not supported.
///
/// The error domain is explicit and defaults to `muxio::error_code`. Custom
/// error types must be constructible from `muxio::error_code` so the runtime's
/// cancellation and state failures use the same single error layer.
template <typename T, LazyError E = error_code>
    requires LazyValue<T>
class Lazy {
public:
    using Reference = std::reference_wrapper<T>;
    using ConstReference = std::reference_wrapper<const T>;
    using Result = expected<Reference, E>;

    Lazy() = default;
    Lazy(const Lazy&) = delete;
    Lazy& operator=(const Lazy&) = delete;

    [[nodiscard]] bool initialized() const noexcept { return once_.initialized(); }
    [[nodiscard]] bool running() const noexcept { return once_.running(); }

    [[nodiscard]] auto get() noexcept -> expected<Reference, E> {
        std::lock_guard lock{value_mutex_};
        if (!value_) {
            return fail_as<E>(std::make_error_code(std::errc::operation_in_progress));
        }
        return Reference{*value_};
    }

    [[nodiscard]] auto get() const noexcept -> expected<ConstReference, E> {
        std::lock_guard lock{value_mutex_};
        if (!value_) {
            return fail_as<E>(std::make_error_code(std::errc::operation_in_progress));
        }
        return ConstReference{*value_};
    }

    // Own the closure in the lazy coroutine frame before initial_suspend.
    // Factories have an explicit boundary: they return either task<T> for a
    // non-failing initializer or task<expected<T, E>> for one using the same
    // error domain as the Lazy. Other awaitable/result shapes are rejected at
    // compile time.
    template <typename Factory>
        requires LazyFactory<Factory, T, E>
    [[nodiscard]] auto get_or_init(Factory factory) -> task<Result> {
        auto cancellation = co_await cancellation_point();
        if (!cancellation) {
            co_return fail_as<E>(std::move(cancellation).error());
        }
        while (!initialized()) {
            auto checkpoint = co_await cancellation_point();
            if (!checkpoint) {
                co_return fail_as<E>(std::move(checkpoint).error());
            }
            if (!once_.claim()) {
                auto waited = co_await once_.wait();
                if (!waited) {
                    co_return fail_as<E>(std::move(waited).error());
                }
                continue;
            }

            ClaimGuard guard{once_};
            using FactoryTask = std::remove_cvref_t<decltype(std::invoke(factory))>;
            if constexpr (std::same_as<FactoryTask, task<expected<T, E>>>) {
                auto result = co_await std::invoke(factory);
                if (!result) {
                    once_.abort();
                    guard.disarm();
                    co_return fail(std::move(result).error());
                }
                // The factory may have handled a cancellation error itself. Do
                // not publish a value while this unmasked operation is still
                // cancelled; ClaimGuard aborts exactly once on early return.
                auto published = co_await cancellation_point();
                if (!published) {
                    co_return fail_as<E>(std::move(published).error());
                }
                {
                    std::lock_guard lock{value_mutex_};
                    value_.emplace(std::move(*result));
                }
            } else {
                auto value = co_await std::invoke(factory);
                // A task<T> factory is infallible; cancellation is checked
                // before publication so the claim is still rolled back.
                auto published = co_await cancellation_point();
                if (!published) {
                    co_return fail_as<E>(std::move(published).error());
                }
                {
                    std::lock_guard lock{value_mutex_};
                    value_.emplace(std::move(value));
                }
            }
            once_.complete();
            guard.disarm();
            co_return Result{Reference{*value_}};
        }
        co_return Result{Reference{*value_}};
    }

private:
    class ClaimGuard {
    public:
        explicit ClaimGuard(OnceFlag& once) noexcept : once_(&once) {}
        ClaimGuard(const ClaimGuard&) = delete;
        ClaimGuard& operator=(const ClaimGuard&) = delete;
        ~ClaimGuard() {
            if (once_ != nullptr) {
                once_->abort();
            }
        }
        void disarm() noexcept { once_ = nullptr; }

    private:
        OnceFlag* once_;
    };

    OnceFlag once_{};
    mutable std::mutex value_mutex_{};
    std::optional<T> value_{};
};

} // namespace muxio::sync
