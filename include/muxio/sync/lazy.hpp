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
template <typename T>
    requires LazyValue<T>
class Lazy {
public:
    using Reference = std::reference_wrapper<T>;
    using Result = expected<Reference, error_code>;

    Lazy() = default;
    Lazy(const Lazy&) = delete;
    Lazy& operator=(const Lazy&) = delete;

    [[nodiscard]] bool initialized() const noexcept { return once_.initialized(); }
    [[nodiscard]] bool running() const noexcept { return once_.running(); }

    [[nodiscard]] auto get() noexcept -> expected<Reference, error_code> {
        std::lock_guard lock{value_mutex_};
        if (!value_) {
            return fail(std::errc::operation_in_progress);
        }
        return Reference{*value_};
    }

    [[nodiscard]] auto get() const noexcept -> expected<std::reference_wrapper<const T>, error_code> {
        std::lock_guard lock{value_mutex_};
        if (!value_) {
            return fail(std::errc::operation_in_progress);
        }
        return std::reference_wrapper<const T>{*value_};
    }

    // Own the closure in the lazy coroutine frame before initial_suspend.
    // Factories have an explicit boundary: they return either task<T> for a
    // non-failing initializer or task<expected<T, error_code>> for one using the runtime's
    // error_code API. Other awaitable/result shapes are rejected at compile time.
    template <typename Factory>
        requires LazyFactory<Factory, T>
    [[nodiscard]] auto get_or_init(Factory factory) -> task<Result> {
        MUXIO_CO_TRY(co_await cancellation_point());
        while (!initialized()) {
            MUXIO_CO_TRY(co_await cancellation_point());
            if (!once_.claim()) {
                MUXIO_CO_TRY(co_await once_.wait());
                continue;
            }

            ClaimGuard guard{once_};
            using FactoryTask = std::remove_cvref_t<decltype(std::invoke(factory))>;
            if constexpr (std::same_as<FactoryTask, task<expected<T, error_code>>>) {
                auto result = co_await std::invoke(factory);
                if (!result) {
                    once_.abort();
                    guard.disarm();
                    co_return fail(result.error());
                }
                // The factory may have handled a cancellation error itself. Do
                // not publish a value while this unmasked operation is still
                // cancelled; ClaimGuard aborts exactly once on early return.
                MUXIO_CO_TRY(co_await cancellation_point());
                {
                    std::lock_guard lock{value_mutex_};
                    value_.emplace(std::move(*result));
                }
            } else {
                auto value = co_await std::invoke(factory);
                // A task<T> factory is infallible; cancellation is checked
                // before publication so the claim is still rolled back.
                MUXIO_CO_TRY(co_await cancellation_point());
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
