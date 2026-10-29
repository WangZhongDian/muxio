#pragma once

#include <concepts>
#include <coroutine>
#include <expected>
#include <functional>
#include <optional>
#include <type_traits>
#include <utility>

#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/sync/once.hpp>

namespace muxio::sync {

template <typename F, typename... Args>
concept AsyncInitializer = requires(F&& factory, Args&&... args) {
    { std::invoke(std::forward<F>(factory), std::forward<Args>(args)...) }
        -> muxio::Awaitable;
};

/// Shared, lazily initialized value. Exactly one factory runs at a time;
/// successful values are cached forever, while errors permit a later retry.
/// Lazy and all awaiting tasks must belong to the same executor.
template <typename T>
class Lazy {
public:
    using Reference = std::reference_wrapper<T>;
    using Result = expected<Reference>;

    Lazy() = default;
    Lazy(const Lazy&) = delete;
    Lazy& operator=(const Lazy&) = delete;

    [[nodiscard]] bool initialized() const noexcept { return once_.initialized(); }
    [[nodiscard]] bool running() const noexcept { return once_.running(); }

    [[nodiscard]] auto get() noexcept -> expected<Reference> {
        if (!value_) {
            return fail(std::errc::operation_in_progress);
        }
        return Reference{*value_};
    }

    [[nodiscard]] auto get() const noexcept -> expected<std::reference_wrapper<const T>> {
        if (!value_) {
            return fail(std::errc::operation_in_progress);
        }
        return std::reference_wrapper<const T>{*value_};
    }

    template <AsyncInitializer<> Factory>
    [[nodiscard]] auto get_or_init(Factory&& factory) -> task<Reference> {
        while (!initialized()) {
            if (!once_.claim()) {
                co_await once_.wait();
                continue;
            }

            ClaimGuard guard{once_};
            auto result = co_await std::invoke(std::forward<Factory>(factory));
            using ResultType = std::remove_cvref_t<decltype(result)>;
            static_assert(std::same_as<typename ResultType::value_type, T>,
                          "Lazy factory must produce task<T>");
            if (!result) {
                once_.abort();
                guard.disarm();
                co_return fail(result.error());
            }
            if constexpr (std::is_void_v<T>) {
                static_assert(!std::is_void_v<T>, "Lazy<void> is not supported");
            } else {
                value_.emplace(std::move(*result));
            }
            once_.complete();
            guard.disarm();
            co_return Reference{*value_};
        }
        co_return Reference{*value_};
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
    std::optional<T> value_{};
};

} // namespace muxio::sync
