#pragma once

#if defined(_WIN32)
#include <atomic>
#include <optional>
#include <thread>

#include <muxio/io/backend/iocp/readiness.hpp>
#include <muxio/runtime/event_loop.hpp>

namespace muxio::io::detail {
class WatchBackend {
public:
    explicit WatchBackend(unsigned) noexcept {}
    [[nodiscard]] static status<error_code> supported(pal::HandleKind kind) noexcept {
        if (kind != pal::HandleKind::socket) return fail(std::errc::operation_not_supported);
        return {};
    }
    [[nodiscard]] status<error_code> setup(EventLoop& events, pal::NativeHandle) noexcept {
        if (auto admitted = events.driver().admission(); !admitted) return admitted;
        if (auto reserved = events.watch_poller().reserve(); !reserved) return reserved;
        reserved_ = true;
        return {};
    }
    [[nodiscard]] status<error_code> begin_poll(EventLoop& events) noexcept {
        if (!submitted_.load(std::memory_order_acquire)) return {};
        while (!request_.done.load(std::memory_order_acquire)) std::this_thread::yield();
        submitted_.store(false, std::memory_order_release);
        if (auto error = events.io_error(); error) return fail(error);
        if (request_.error) return fail(request_.error);
        return {};
    }
    void close() noexcept {}
    void cancel(EventLoop& events) noexcept { events.watch_poller().cancel(request_); }
    void retire(EventLoop& events) noexcept {
        if (!submitted_.load(std::memory_order_acquire)) return;
        cancel(events);
        while (!request_.done.load(std::memory_order_acquire)) std::this_thread::yield();
    }
    void drain(EventLoop& events) noexcept { retire(events); }
    void teardown(EventLoop& events) noexcept {
        if (reserved_) { events.watch_poller().unreserve(); reserved_ = false; }
    }
    [[nodiscard]] expected<std::optional<ReadyEvents>, error_code> poll(
        EventLoop& events, pal::NativeHandle native, unsigned mask, Waker waker) noexcept {
        auto ready = probe_watch(native, mask);
        if (!ready) return fail(ready.error());
        if (static_cast<unsigned>(*ready) != 0) return *ready;
        if (!muxio::detail::poll_budget_consume()) { waker.wake(); return std::nullopt; }
        auto submitted = events.watch_poller().submit(request_, native, mask, waker);
        if (!submitted) return fail(submitted.error());
        submitted_.store(true, std::memory_order_release);
        return std::nullopt;
    }
    void release() noexcept { submitted_.store(false, std::memory_order_release); }
private:
    WatchRequest request_{};
    std::atomic<bool> submitted_{false};
    bool reserved_ = false;
};
} // namespace muxio::io::detail
#endif
