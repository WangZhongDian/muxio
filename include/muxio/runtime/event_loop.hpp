#pragma once

#include <atomic>
#include <cstdint>
#include <thread>

#include <muxio/core/clock.hpp>
#include <muxio/core/error.hpp>
#include <muxio/runtime/execution_context.hpp>
#include <muxio/sched/queue.hpp>
#include <muxio/sched/timer.hpp>
#if defined(__linux__)
#  include <muxio/io/backend/epoll/driver.hpp>
#endif

namespace muxio {

/// The only owner of the timer heap and platform I/O driver. Command nodes are
/// embedded in their registrations: no submission allocation and no temporary
/// command can be reclaimed while the reactor still references it.
class EventLoop {
public:
    EventLoop() noexcept = default;
    EventLoop(const EventLoop&) = delete;
    EventLoop& operator=(const EventLoop&) = delete;
    ~EventLoop() { stop(); }

    void add_timer(TimerEntry* entry) noexcept {
        if (t_reactor_thread) {
            timers_.push(entry);
            return;
        }
        entry->remove_command_ = false;
        entry->command_done_.store(false, std::memory_order_relaxed);
        timer_commands_.push(entry);
        notify();
    }

    void remove_timer(TimerEntry* entry) noexcept {
        if (t_reactor_thread || !thread_.joinable()) {
            ReactorScope scope;
            retire_commands(*entry);
            timers_.remove(entry);
            return;
        }
        // A frame can be cancelled before its asynchronous add was processed.
        // Retire that add before reusing the same intrusive command link.
        wait(*entry);
        entry->remove_command_ = true;
        entry->command_done_.store(false, std::memory_order_relaxed);
        timer_commands_.push(entry);
        notify();
        wait(*entry);
    }

#if defined(__linux__)
    [[nodiscard]] status<error_code> submit_io(IoRegistration* registration, pal::NativeSocket fd,
                                   IoEvent event) noexcept {
        if (t_reactor_thread) {
            return driver_.submit(registration, fd, event);
        }
        registration->fd = fd;
        registration->command_event_ = event;
        registration->remove_command_ = false;
        registration->command_done_.store(false, std::memory_order_relaxed);
        io_commands_.push(registration);
        notify();
        return {};
    }

    void remove_io(IoRegistration* registration) noexcept {
        if (t_reactor_thread || !thread_.joinable()) {
            ReactorScope scope;
            retire_commands(*registration);
            driver_.remove(registration);
            return;
        }
        wait(*registration);
        registration->remove_command_ = true;
        registration->command_done_.store(false, std::memory_order_relaxed);
        io_commands_.push(registration);
        notify();
        wait(*registration);
    }
#endif

    [[nodiscard]] status<error_code> start(bool background) noexcept {
        if (thread_.joinable()) {
            return {};
        }
#if defined(__linux__)
        // Publish the wake descriptor before producers can submit commands. An
        // early notify must not disappear while the reactor opens its driver.
        if (auto result = driver_.open(); !result) {
            return result;
        }
#endif
        io_error_ = {};
        stopping_.store(false, std::memory_order_relaxed);
        if (!background) {
            return {};
        }
        thread_ = std::thread{[this]() noexcept {
            ReactorScope scope;
            while (!stopping_.load(std::memory_order_acquire)) {
                (void)poll();
            }
        }};
        return {};
    }

    void stop() noexcept {
        stopping_.store(true, std::memory_order_release);
        notify();
        if (thread_.joinable()) {
            thread_.join();
        }
    }

    [[nodiscard]] error_code io_error() const noexcept { return io_error_; }

    [[nodiscard]] status<error_code> poll_inline() noexcept {
        ReactorScope scope;
        process_commands();
#if defined(__linux__)
        const auto result = driver_.wait(0);
        process_commands();
#endif
        timers_.fire_expired(Clock::now_ns());
#if defined(__linux__)
        return record_result(result);
#else
        return {};
#endif
    }

    [[nodiscard]] status<error_code> wait_inline() noexcept {
        ReactorScope scope;
        return poll();
    }

    /// Shared eventfd wake for foreign scheduler publications. The runnable is
    /// already in RuntimeContext's MPSC lane; this write only wakes the reactor.
    void notify_external() noexcept { notify(); }

private:
    template <detail::MpscNode Entry>
    void retire_commands(Entry& entry) noexcept {
        // Local cancellation can run before the next inline poll. Unlink its
        // queued add before the node (and its coroutine frame) can be reclaimed.
        // The caller owns the reactor here; waiting for another consumer would
        // deadlock when no background reactor exists.
        while (!entry.command_done_.load(std::memory_order_acquire)) {
            process_commands();
        }
    }

    template <detail::MpscNode Entry>
    static void wait(Entry& entry) noexcept {
        // The acknowledgement is a lifetime fence, not a scheduling primitive.
        while (!entry.command_done_.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }

    void notify() noexcept {
#if defined(__linux__)
        driver_.notify();
#endif
    }

    void process_commands() noexcept {
        for (;;) {
            TimerEntry* entry = timer_commands_.pop();
            if (entry == nullptr) {
                break;
            }
            if (entry->remove_command_) {
                timers_.remove(entry);
            } else {
                timers_.push(entry);
            }
            entry->command_done_.store(true, std::memory_order_release);
        }
#if defined(__linux__)
        for (;;) {
            IoRegistration* registration = io_commands_.pop();
            if (registration == nullptr) {
                break;
            }
            if (registration->remove_command_) {
                driver_.remove(registration);
                // Commands are consumed only outside driver_.wait(): that call
                // synchronously retires every registration in its event batch.
                // Removal can therefore acknowledge reclamation immediately,
                // without allocating storage or waiting for another poll.
            } else if (auto result = driver_.submit(registration, registration->fd,
                                                    registration->command_event_);
                       !result) {
                registration->submit_error = result.error();
                if (registration->command_event_ == IoEvent::readable) {
                    registration->read_waker.wake();
                } else {
                    registration->write_waker.wake();
                }
            }
            registration->command_done_.store(true, std::memory_order_release);
        }
#endif
    }

    [[nodiscard]] status<error_code> poll() noexcept {
        process_commands();
        const std::uint64_t now = Clock::now_ns();
        int timeout_ms = -1;
        if (!timers_.empty()) {
            const std::uint64_t next = timers_.next_deadline_ns();
            if (next <= now) {
                timeout_ms = 0;
            } else {
                const std::uint64_t ns = next - now;
                const std::uint64_t ms = (ns + 999'999) / 1'000'000;
                constexpr auto max_ms = static_cast<std::uint64_t>(0x7fffffff);
                timeout_ms = static_cast<int>(ms > max_ms ? max_ms : ms);
            }
        }
#if defined(__linux__)
        const auto result = driver_.wait(timeout_ms);
        process_commands();
        timers_.fire_expired(Clock::now_ns());
        return record_result(result);
#else
        if (timeout_ms < 0) {
            timeout_ms = 1;
        }
        Clock::sleep_until_ns(now + static_cast<std::uint64_t>(timeout_ms) * 1'000'000);
        return {};
#endif
    }

    [[nodiscard]] status<error_code> record_result(status<error_code> result) noexcept {
        if (!result) {
            io_error_ = result.error();
            stopping_.store(true, std::memory_order_release);
        }
        return result;
    }

    TimerQueue timers_{};
#if defined(__linux__)
    EpollDriver driver_{};
#endif
    detail::MpscQueue<TimerEntry> timer_commands_{};
    detail::MpscQueue<IoRegistration> io_commands_{};
    std::thread thread_{};
    std::atomic<bool> stopping_{false};
    error_code io_error_{};
};

} // namespace muxio
