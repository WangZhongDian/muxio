#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <memory>
#include <thread>
#include <utility>

#include <muxio/core/clock.hpp>
#include <muxio/core/error.hpp>
#include <muxio/pal/thread.hpp>
#include <muxio/pal/handle.hpp>
#if defined(_WIN32)
#  include <muxio/io/backend/iocp/poller.hpp>
#endif
#include <muxio/runtime/execution_context.hpp>
#include <muxio/sched/queue.hpp>
#include <muxio/sched/timer.hpp>
#include <muxio/io/backend/driver.hpp>

namespace muxio {

namespace detail {
/// Borrowed registrations retain this identity, never a bare Runtime address.
/// Only setup/reset/teardown acquire the gate; ordinary waits do not.
struct BorrowedFdClaim {
    BorrowedFdClaim* next = nullptr;
    pal::NativeHandle handle = pal::invalid_handle;
};
struct BorrowedIoLifetime {
    std::mutex mutex{};
    EventLoop* events = nullptr;
    BorrowedFdClaim* claims = nullptr;
};
}

/// The only owner of the timer heap and platform I/O driver. Command nodes are
/// embedded in their registrations: no submission allocation and no temporary
/// command can be reclaimed while the reactor still references it.
class EventLoop {
public:
    EventLoop() noexcept : borrowed_(std::make_shared<detail::BorrowedIoLifetime>()) {
        borrowed_->events = this;
    }

    [[nodiscard]] const std::shared_ptr<detail::BorrowedIoLifetime>&
    borrowed_lifetime() const noexcept { return borrowed_; }
    EventLoop(const EventLoop&) = delete;
    EventLoop& operator=(const EventLoop&) = delete;
    ~EventLoop() { stop(); }

    /// Timers are compared against the runtime's installable time source.
    void set_clock(ClockSource* clock) noexcept {
        clock_ = clock != nullptr ? clock : &default_clock();
    }
    [[nodiscard]] ClockSource& clock() const noexcept { return *clock_; }
    [[nodiscard]] bool virtual_time() const noexcept { return clock_->virtual_time(); }

    using FailureFn = void (*)(void*) noexcept;
    void set_failure_handler(FailureFn failure, void* context) noexcept {
        failure_fn_ = failure;
        failure_context_ = context;
    }

    void add_timer(TimerEntry* entry) noexcept {
        timers_.push(entry);
        // The reactor may be parked until a later deadline; wake it so the new
        // deadline is observed. Removal never notifies or waits.
        if (!t_reactor_thread && thread_.joinable()) {
            notify();
        }
    }

    void remove_timer(TimerEntry* entry) noexcept { timers_.remove(entry); }

#if defined(MUXIO_IO_REGISTRATIONS)
    [[nodiscard]] status<error_code> register_io(IoRegistration* registration,
                                                  pal::NativeSocket fd) noexcept {
#if defined(MUXIO_IO_COMMANDS)
        if (t_event_consumer == this) {
            return driver_.add(registration, fd);
        }
        // Serialize producers per node: a single intrusive MPSC link cannot be
        // enqueued twice while an earlier command still owns it. Never hold the
        // node lock while calling set_error (which locks the same node).
        for (;;) {
            registration->lock();
            if (registration->command_done_.load(std::memory_order_relaxed)) {
                registration->fd = fd;
                registration->remove_command_ = false;
                registration->submit_error = {};
                registration->command_done_.store(false, std::memory_order_release);
                io_commands_.push(registration);
                registration->unlock();
                break;
            }
            registration->unlock();
            wait(*registration);
        }
        notify();
        // Local historically publishes setup/errors synchronously. Retain that
        // contract while acquiring real per-loop consumer ownership.
        if (!background_) {
            wait(*registration);
            if (auto error = registration->error(); error) return fail(error);
        }
        return {};
#else
        // A backend without queued registrations owns its own retirement fence.
        return driver_.add(registration, fd);
#endif
    }

    void remove_io(IoRegistration* registration) noexcept {
#if defined(MUXIO_IO_COMMANDS)
        if (t_event_consumer == this) {
            retire_commands(*registration);
            driver_.remove(registration);
            return;
        }
        // Drain any previously queued add, then enqueue one idempotent remove.
        // The node lock prevents two concurrent removers from pushing the same
        // intrusive node twice; a second remover observes registered == false
        // once the first remove retires and returns without re-enqueuing.
        for (;;) {
            wait(*registration);
            registration->lock();
            if (!registration->command_done_.load(std::memory_order_relaxed)) {
                registration->unlock();
                continue;
            }
            if (!registration->registered.load(std::memory_order_acquire)) {
                registration->unlock();
                return;
            }
            registration->remove_command_ = true;
            registration->command_done_.store(false, std::memory_order_release);
            io_commands_.push(registration);
            registration->unlock();
            break;
        }
        notify();
        wait(*registration);
#else
        driver_.remove(registration);
#endif
    }
#endif

#if defined(MUXIO_IO_COMMANDS)
    void wait_io_setup(IoRegistration& registration) noexcept { wait(registration); }
#endif

    [[nodiscard]] status<error_code> start(bool background) noexcept {
        if (thread_.joinable()) {
            return {};
        }
#if defined(MUXIO_HAS_IO_DRIVER)
        // Publish the wake descriptor before producers can submit commands. An
        // early notify must not disappear while the reactor opens its driver.
        if (auto result = driver_.open(); !result) {
            return result;
        }
#endif
        background_ = background;
        stopping_.store(false, std::memory_order_relaxed);
        if (!background) {
            return {};
        }
        auto started = thread_.start([](void* context) noexcept {
            auto* self = static_cast<EventLoop*>(context);
            // Only the background reactor thread itself is an inline driver
            // consumer on a background loop. Worker poll_inline() scopes must
            // never touch driver_ or bypass io_commands_ concurrently with it.
            auto* previous_consumer = std::exchange(t_event_consumer, self);
            ConsumerScope scope{*self};
            while (!self->stopping_.load(std::memory_order_acquire)) {
                (void)self->poll();
            }
            t_event_consumer = previous_consumer;
        }, this);
        return started;
    }

    void stop() noexcept {
        std::lock_guard lifetime_lock{borrowed_->mutex};
        stopping_.store(true, std::memory_order_release);
        notify();
        if (thread_.joinable()) {
            thread_.join();
        }
#if defined(MUXIO_IO_COMMANDS)
        // Abandon commands that were queued after the reactor's last poll.
        while (IoRegistration* registration = io_commands_.pop()) {
            registration->command_done_.store(true, std::memory_order_release);
        }
#endif
#if defined(_WIN32)
        watch_poller_.stop();
#endif
#if defined(MUXIO_HAS_IO_DRIVER)
        driver_.detach_all();
#endif
        borrowed_->events = nullptr;
    }

#if defined(_WIN32)
    [[nodiscard]] io::detail::WatchPoller& watch_poller() noexcept { return watch_poller_; }
#endif

    [[nodiscard]] error_code io_error() const noexcept {
        return failed_.load(std::memory_order_acquire) ? io_error_ : error_code{};
    }

#if defined(MUXIO_TEST_FAULTS)
    /// Test-only reactor fault injection; the kernel driver remains valid so
    /// cancellation retirement is exercised rather than simulated completion.
    void fail_next_poll(std::errc error) noexcept {
        injected_error_.store(static_cast<int>(error), std::memory_order_release);
        notify();
    }
#endif

    [[nodiscard]] status<error_code> poll_inline() noexcept {
        ConsumerScope scope{*this, true};
        if (!scope.active()) { notify(); return {}; }
        process_commands();
        check_injected_failure();
#if defined(MUXIO_IO_REGISTRATIONS)
        if (auto error = io_error(); error) {
            fire_timers();
            return fail(error);
        }
#endif
#if defined(MUXIO_HAS_IO_DRIVER)
        const auto result = driver_.wait(0);
        if (!result) (void)record_result(result);
        process_commands();
        fire_timers();
        return record_result(result);
#else
        fire_timers();
        return {};
#endif
    }

    [[nodiscard]] status<error_code> wait_inline() noexcept {
        ConsumerScope scope{*this};
        if (!clock_->virtual_time()) {
            return poll();
        }
        // Virtual time: collect already-ready completions, then move the clock
        // to the next armed deadline if one exists. If no timer is pending the
        // runtime is waiting for real I/O, so fall back to a blocking poll.
        process_commands();
#if defined(MUXIO_HAS_IO_DRIVER)
        const auto result = driver_.wait(0);
        if (!result) (void)record_result(result);
        process_commands();
        fire_timers();
        if (!result) {
            return record_result(result);
        }
#endif
        if (!advance_virtual_time()) {
            return poll();
        }
        return {};
    }

    using IdlePredicate = bool (*)(void*) noexcept;

    /// Advance a virtual clock to its earliest pending deadline and fire every
    /// timer that became due. Returns false when no timer is pending or when
    /// `idle` reports that the executor still has work to run. Called by the
    /// executor only when it has no runnable work left, which is what keeps the
    /// simulation deterministic.
    bool advance_virtual_time(IdlePredicate idle = nullptr,
                              void* context = nullptr) noexcept {
        if (!clock_->virtual_time()) {
            return false;
        }
        if (timers_.next_deadline_ns() == UINT64_MAX) {
            return false;
        }
        std::lock_guard lock{virtual_mutex_};
        // The reactor takes this same mutex while firing timer callbacks, so a
        // callback that detaches a timer and wakes its task has finished
        // publishing that wake before we can read the deadline. Re-checking
        // idleness here (not only before the lock) closes the window where a
        // cancel's cleanup poll was queued after the caller's first check.
        if (idle != nullptr && !idle(context)) {
            return false;
        }
        const std::uint64_t deadline = timers_.next_deadline_ns();
        if (deadline == UINT64_MAX) {
            return false;
        }
        clock_->advance_to(deadline);
        timers_.fire_expired(clock_->now_ns());
        return true;
    }

    /// Shared eventfd wake for foreign scheduler publications. The runnable is
    /// already in RuntimeContext's MPSC lane; this write only wakes the reactor.
    void notify_external() noexcept { notify(); }

#if defined(MUXIO_HAS_IO_DRIVER)
    [[nodiscard]] backend_driver& driver() noexcept { return driver_; }

    /// True when a dedicated reactor thread runs poll(); the Local policy polls
    /// inline on the worker, so a cancellation can drive completions itself.
    [[nodiscard]] bool background() const noexcept { return thread_.joinable(); }
#endif

private:
    // One per-loop Local consumer owns kernel batches and command retirement.
    // Background reactors retain their existing exclusive-consumer fast path.
    class ConsumerScope {
    public:
        explicit ConsumerScope(EventLoop& loop, bool try_only = false) noexcept
            : previous_(t_event_consumer) {
            if (!loop.background_) {
                if (previous_ != &loop) {
                    lock_ = std::unique_lock<std::mutex>{loop.consumer_mutex_, std::defer_lock};
                    if (try_only) (void)lock_.try_lock();
                    else lock_.lock();
                    active_ = lock_.owns_lock();
                }
                if (active_) t_event_consumer = &loop;
            } else {
                // Background loops have exactly one kernel consumer: the reactor
                // thread (which sets t_event_consumer itself in start()).
                active_ = true;
            }
        }
        ~ConsumerScope() { if (active_) t_event_consumer = previous_; }
        [[nodiscard]] bool active() const noexcept { return active_; }
    private:
        EventLoop* previous_;
        bool active_ = true;
        std::unique_lock<std::mutex> lock_{};
        ReactorScope reactor_{};
    };

#if defined(MUXIO_IO_COMMANDS)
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
    void wait(Entry& entry) noexcept {
        local_requests_.fetch_add(1, std::memory_order_acq_rel);
        notify();
        // Local may be idle, so a foreign teardown can become the consumer.
        // notify-before-lock plus local_requests_ prevents a second blocking
        // poll from overtaking this request after its first wake is consumed.
        while (!entry.command_done_.load(std::memory_order_acquire)) {
            if (!background_) {
                notify();
                ConsumerScope scope{*this};
                process_commands();
            } else {
                std::this_thread::yield();
            }
        }
        local_requests_.fetch_sub(1, std::memory_order_release);
    }

#endif

    /// Timer callbacks may enqueue work (especially cancellation cleanup).
    /// Taking the virtual-time mutex makes the whole fire visible to an
    /// advancing executor before it can read the next deadline.
    void fire_timers() noexcept {
        if (!clock_->virtual_time()) {
            timers_.fire_expired(clock_->now_ns());
            return;
        }
        std::lock_guard lock{virtual_mutex_};
        timers_.fire_expired(clock_->now_ns());
    }

    void notify() noexcept {
        if (failed_.load(std::memory_order_acquire)) fault_cv_.notify_all();
#if defined(MUXIO_HAS_IO_DRIVER)
        driver_.notify();
#endif
    }

    void process_commands() noexcept {
#if defined(MUXIO_IO_COMMANDS)
        for (;;) {
            IoRegistration* registration = io_commands_.pop();
            if (registration == nullptr) {
                break;
            }
            bool is_remove = false;
            int command_fd = -1;
            registration->lock();
            is_remove = registration->remove_command_;
            command_fd = registration->fd;
            registration->unlock();
            if (is_remove) {
                driver_.remove(registration);
                // Commands are consumed only outside driver_.wait(): that call
                // synchronously retires every registration in its event batch.
                // Removal can therefore acknowledge reclamation immediately,
                // without allocating storage or waiting for another poll.
            } else if (auto result = driver_.add(registration, command_fd); !result) {
                registration->set_error(result.error());
                registration->notify_error();
            }
            registration->command_done_.store(true, std::memory_order_release);
        }
#endif
    }

    [[nodiscard]] status<error_code> poll() noexcept {
        process_commands();
        check_injected_failure();
#if defined(MUXIO_IO_REGISTRATIONS)
        if (auto error = io_error(); error) {
            fire_timers();
            // Keep servicing removal acknowledgements after the kernel poller
            // fails. A bounded wait also covers notifications racing entry.
            std::unique_lock lock{fault_mutex_};
            if (!stopping_.load(std::memory_order_acquire)) {
                fault_cv_.wait_for(lock, std::chrono::milliseconds{1});
            }
            return fail(error);
        }
#endif
        const std::uint64_t now = clock_->now_ns();
        int timeout_ms = -1;
        const std::uint64_t next = timers_.next_deadline_ns();
        if (next != UINT64_MAX) {
            if (clock_->virtual_time()) {
                // The executor is the only clock driver; the reactor must not
                // block on a deadline expressed in virtual time.
                timeout_ms = 1;
            } else if (next <= now) {
                timeout_ms = 0;
            } else {
                const std::uint64_t ns = next - now;
                const std::uint64_t ms = (ns + 999'999) / 1'000'000;
                constexpr auto max_ms = static_cast<std::uint64_t>(0x7fffffff);
                timeout_ms = static_cast<int>(ms > max_ms ? max_ms : ms);
            }
        }
#if defined(MUXIO_HAS_IO_DRIVER)
        if (local_requests_.load(std::memory_order_acquire) != 0) timeout_ms = 0;
        const auto result = driver_.wait(timeout_ms);
        if (!result) (void)record_result(result);
        process_commands();
        fire_timers();
        return record_result(result);
#else
        if (timeout_ms < 0) {
            timeout_ms = 1;
        }
        if (clock_->virtual_time()) {
            Clock::sleep_until_ns(Clock::now_ns() +
                                  static_cast<std::uint64_t>(timeout_ms) * 1'000'000);
        } else {
            clock_->sleep_until_ns(now + static_cast<std::uint64_t>(timeout_ms) * 1'000'000);
        }
        return {};
#endif
    }

    [[nodiscard]] status<error_code> record_result(status<error_code> result) noexcept {
        if (!result && !failed_.load(std::memory_order_relaxed)) {
            io_error_ = result.error();
            failed_.store(true, std::memory_order_release);
            driver_.fail_all(io_error_);
#if defined(_WIN32)
            watch_poller_.fail_all(io_error_);
#endif
            if (failure_fn_ != nullptr) failure_fn_(failure_context_);
            timers_.fail_all(io_error_);
        }
        return result;
    }

    void check_injected_failure() noexcept {
#if defined(MUXIO_TEST_FAULTS)
        if (const int error = injected_error_.exchange(0, std::memory_order_acq_rel);
            error != 0) {
            (void)record_result(fail(error_code{error, std::generic_category()}));
        }
#endif
    }

#if defined(_WIN32)
    io::detail::WatchPoller watch_poller_{};
#endif
    std::shared_ptr<detail::BorrowedIoLifetime> borrowed_;
    std::mutex consumer_mutex_{};
    std::atomic<unsigned> local_requests_{0};
    bool background_ = false;
    TimerShards timers_{};
    ClockSource* clock_ = &default_clock();
    std::mutex virtual_mutex_{};
#if defined(MUXIO_HAS_IO_DRIVER)
    backend_driver driver_{};
#endif
#if defined(MUXIO_IO_COMMANDS)
    detail::MpscQueue<IoRegistration> io_commands_{};
#endif
    detail::NativeThread thread_{};
    std::atomic<bool> stopping_{false};
    error_code io_error_{};
    std::atomic<bool> failed_{false};
    FailureFn failure_fn_ = nullptr;
    void* failure_context_ = nullptr;
    std::mutex fault_mutex_{};
    std::condition_variable fault_cv_{};
#if defined(MUXIO_TEST_FAULTS)
    std::atomic<int> injected_error_{0};
#endif
};

} // namespace muxio
