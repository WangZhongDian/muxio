#pragma once

#include <atomic>
#include <optional>
#include <thread>

#include <muxio/io/backend/readiness/readiness.hpp>
#include <muxio/runtime/event_loop.hpp>

namespace muxio::io::detail {
class WatchBackend {
public:
    explicit WatchBackend(unsigned) noexcept {}
    [[nodiscard]] static status<error_code> supported(pal::HandleKind) noexcept { return {}; }
    [[nodiscard]] status<error_code> setup(EventLoop& events, pal::NativeHandle) noexcept {
        return events.driver().admission();
    }
    [[nodiscard]] status<error_code> begin_poll(EventLoop& events) noexcept {
        if (!submitted_.load(std::memory_order_acquire)) return {};
        // Only a target CQE wakes a submitted request. done also fences that
        // callback's last TaskControl access, before this node can be reused.
        while (!request_.done.load(std::memory_order_acquire)) std::this_thread::yield();
        submitted_.store(false, std::memory_order_release);
        if (auto error = events.io_error(); error) return fail(error);
        if (request_.result < 0)
            return fail(error_code{-request_.result, std::generic_category()});
        return {};
    }
    void close() noexcept {}
    void cancel(EventLoop& events) noexcept {
        // Driver admission/cancellation serializes even an inactive request.
        (void)events.driver().cancel(&request_);
    }
    void retire(EventLoop& events) noexcept {
        if (!submitted_.load(std::memory_order_acquire)) return;
        cancel(events);
        while (!request_.done.load(std::memory_order_acquire)) {
            if (!events.background()) (void)events.poll_inline();
            else std::this_thread::yield();
        }
    }
    void drain(EventLoop& events) noexcept { retire(events); }
    void teardown(EventLoop&) noexcept {}
    [[nodiscard]] expected<std::optional<ReadyEvents>, error_code> poll(
        EventLoop& events, pal::NativeHandle native, unsigned mask, Waker waker) noexcept {
        auto ready = probe_watch(native, mask);
        if (!ready) return fail(ready.error());
        if (static_cast<unsigned>(*ready) != 0) return *ready;
        if (!muxio::detail::poll_budget_consume()) { waker.wake(); return std::nullopt; }
        request_.waker = waker;
        auto submitted = events.driver().submit(&request_, [native, mask](io_uring_sqe& sqe) noexcept {
            sqe.opcode = IORING_OP_POLL_ADD;
            sqe.fd = native;
            sqe.poll32_events = static_cast<unsigned short>(poll_interest(mask));
        });
        if (!submitted) return fail(submitted.error());
        submitted_.store(true, std::memory_order_release);
        return std::nullopt;
    }
    void release() noexcept { submitted_.store(false, std::memory_order_release); }
private:
    uring::Request request_{};
    std::atomic<bool> submitted_{false};
};
} // namespace muxio::io::detail
