#pragma once

#include <optional>
#include <utility>

#include <muxio/io/backend/readiness/readiness.hpp>
#include <muxio/runtime/event_loop.hpp>

namespace muxio::io::detail {
class WatchBackend {
public:
    explicit WatchBackend(unsigned allowed) noexcept {
        registration_.borrowed = true;
        registration_.allowed_mask = allowed;
    }
    [[nodiscard]] static status<error_code> supported(pal::HandleKind) noexcept { return {}; }
    [[nodiscard]] status<error_code> setup(EventLoop& events, pal::NativeHandle native) noexcept {
        if (auto added = events.register_io(&registration_, native); !added) return added;
        events.wait_io_setup(registration_);
        if (auto error = registration_.error(); error) return fail(error);
        return {};
    }
    [[nodiscard]] status<error_code> begin_poll(EventLoop&) noexcept { return {}; }
    void close() noexcept { registration_.notify_closed(); }
    void retire(EventLoop& events) noexcept {
        // Always go through the loop's idempotent remove fence: reading
        // registered/command_done_ here races an in-flight reactor add/remove.
        if (registration_.registered.load(std::memory_order_acquire) ||
            !registration_.command_done_.load(std::memory_order_acquire))
            events.remove_io(&registration_);
    }
    void drain(EventLoop&) noexcept {}
    void teardown(EventLoop&) noexcept {}

    [[nodiscard]] expected<std::optional<ReadyEvents>, error_code> poll(
        EventLoop&, pal::NativeHandle native, unsigned mask, Waker waker) noexcept {
        registration_.lock();
        registration_.combined_mask = 0;
        registration_.combined_waker = {};
        if (registration_.submit_error) {
            const auto error = registration_.submit_error;
            registration_.unlock();
            return fail(error);
        }
        // Probe and arm under the callback lock: an ET notification cannot be
        // lost, nor can stale latches stand in for third-party driver I/O.
        auto ready = probe_watch(native, mask);
        if (ready && static_cast<unsigned>(*ready) == 0) {
            if (muxio::detail::poll_budget_consume()) {
                registration_.combined_waker = waker;
                registration_.combined_mask = mask;
            } else waker.wake();
        }
        registration_.unlock();
        if (!ready) return fail(ready.error());
        if (static_cast<unsigned>(*ready) != 0) return *ready;
        return std::nullopt;
    }
    void cancel(EventLoop&) noexcept {
        registration_.lock();
        registration_.combined_mask = 0;
        std::exchange(registration_.combined_waker, Waker{}).wake();
        registration_.unlock();
    }
    void release() noexcept {
        registration_.lock();
        registration_.combined_mask = 0;
        registration_.combined_waker = {};
        registration_.unlock();
    }
private:
    IoRegistration registration_{};
};
} // namespace muxio::io::detail
