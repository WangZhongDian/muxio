#pragma once

#include <chrono>
#include <cstdint>
#include <thread>

#include <muxio/core/config.hpp>

namespace muxio {

/// Monotonic clock. Everything in the scheduler speaks nanoseconds since an
/// arbitrary epoch so that timer comparisons are plain integer compares.
struct Clock {
    using time_point = std::chrono::steady_clock::time_point;

    [[nodiscard]] static auto now_ns() noexcept -> std::uint64_t {
        return static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now().time_since_epoch())
                .count());
    }

    [[nodiscard]] static auto now() noexcept -> time_point {
        return std::chrono::steady_clock::now();
    }

    static void sleep_until_ns(std::uint64_t ns) noexcept {
        std::this_thread::sleep_until(time_point{std::chrono::nanoseconds{ns}});
    }
};

} // namespace muxio
