#pragma once

#include <type_traits>

#include <muxio/core/config.hpp>

namespace muxio {

/// The wake-up licence handed to I/O drivers, timers and channels.
///
/// Exactly two pointers, trivially copyable, allocation free. A `Waker` may be
/// copied freely and `wake()` may be called any number of times (idempotent);
/// the scheduler re-checks state on every poll.
struct Waker {
    void* ctx_ = nullptr;
    void (*wake_fn_)(void*) noexcept = nullptr;

    constexpr Waker() noexcept = default;

    constexpr Waker(void* ctx, void (*fn)(void*) noexcept) noexcept
        : ctx_(ctx), wake_fn_(fn) {}

    void wake() const noexcept {
        if (wake_fn_ != nullptr) {
            wake_fn_(ctx_);
        }
    }

    [[nodiscard]] constexpr explicit operator bool() const noexcept {
        return wake_fn_ != nullptr;
    }
};

static_assert(sizeof(Waker) == 2 * sizeof(void*), "Waker must be exactly two pointers");
static_assert(std::is_trivially_copyable_v<Waker>, "Waker must be trivially copyable");

} // namespace muxio
