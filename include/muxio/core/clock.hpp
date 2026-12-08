#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <thread>

#include <muxio/core/config.hpp>

namespace muxio {

/// Time source used by every timer and sleep awaiter.
///
/// Runtime installs a system clock by default. A ManualClock can be supplied
/// through `Runtime::set_clock` to drive deterministic simulation tests: the
/// event loop then advances the clock only when the executor has no runnable
/// work left, which makes retries, timeouts and lease renewals resolve in
/// microseconds of wall time with a fixed ordering.
class ClockSource {
public:
    ClockSource() noexcept = default;
    ClockSource(const ClockSource&) = delete;
    ClockSource& operator=(const ClockSource&) = delete;
    virtual ~ClockSource() = default;

    [[nodiscard]] virtual auto now_ns() const noexcept -> std::uint64_t = 0;
    virtual void sleep_until_ns(std::uint64_t ns) noexcept = 0;
    /// Virtual sources never block: the executor moves time instead. The mode
    /// must remain stable while installed in a Runtime, including run sessions.
    [[nodiscard]] virtual bool virtual_time() const noexcept { return false; }
    /// Jump forward to `ns`. Only called on a virtual source with no runnable
    /// work; implementations must ignore requests in the past.
    virtual void advance_to(std::uint64_t ns) noexcept { (void)ns; }
};

/// Monotonic wall-clock helpers. These stay explicitly real-time even when a
/// runtime uses a ManualClock: benchmarks and latency measurements must not be
/// affected by simulation time.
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

/// Monotonic steady_clock source. Everything in the scheduler speaks
/// nanoseconds since an arbitrary epoch so timer comparisons are integer
/// compares.
class SystemClock final : public ClockSource {
public:
    [[nodiscard]] auto now_ns() const noexcept -> std::uint64_t override {
        return Clock::now_ns();
    }

    void sleep_until_ns(std::uint64_t ns) noexcept override {
        Clock::sleep_until_ns(ns);
    }
};

[[nodiscard]] inline auto default_clock() noexcept -> SystemClock& {
    static SystemClock clock;
    return clock;
}

/// Deterministic clock for Mock Clock tests. It starts at `start_ns` (zero by
/// default) and never advances on its own; the runtime jumps forward to the
/// next armed deadline whenever it runs out of runnable tasks.
class ManualClock final : public ClockSource {
public:
    explicit ManualClock(std::uint64_t start_ns = 0) noexcept : now_ns_(start_ns) {}

    [[nodiscard]] auto now_ns() const noexcept -> std::uint64_t override {
        return now_ns_.load(std::memory_order_relaxed);
    }

    /// Time is driven by the executor; a real wait would break determinism.
    void sleep_until_ns(std::uint64_t) noexcept override {}

    [[nodiscard]] bool virtual_time() const noexcept override { return true; }

    void advance_to(std::uint64_t ns) noexcept override {
        std::uint64_t current = now_ns_.load(std::memory_order_relaxed);
        while (current < ns &&
               !now_ns_.compare_exchange_weak(current, ns, std::memory_order_release,
                                              std::memory_order_relaxed)) {
        }
    }

    void advance(std::chrono::nanoseconds delta) noexcept {
        if (delta.count() > 0) {
            advance_to(now_ns() + static_cast<std::uint64_t>(delta.count()));
        }
    }

    void set_ns(std::uint64_t ns) noexcept {
        now_ns_.store(ns, std::memory_order_release);
    }

private:
    std::atomic<std::uint64_t> now_ns_;
};

} // namespace muxio
