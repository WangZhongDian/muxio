#pragma once

#include <atomic>
#include <coroutine>
#include <memory>
#include <mutex>
#include <utility>

#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/io/backend/readiness.hpp>
#include <muxio/pal/handle.hpp>
#include <muxio/runtime/context.hpp>

#if defined(MUXIO_IO_REGISTRATIONS)
#  include <muxio/io/backend/readiness/fd_watch.hpp>
#elif defined(MUXIO_IO_URING)
#  include <muxio/io/backend/uring/fd_watch.hpp>
#elif defined(MUXIO_IO_IOCP)
#  include <muxio/io/backend/iocp/fd_watch.hpp>
#endif

namespace muxio::io::detail {

/// Independent from SocketState: this state never owns the native handle.
class WatchState {
public:
    WatchState(pal::NativeHandle native, Interest interest, pal::HandleKind kind) noexcept
        : handle(native), allowed(static_cast<unsigned>(interest)), kind(kind), backend(allowed) {}
    ~WatchState() { reset(); }

    [[nodiscard]] status<error_code> setup(EventLoop& events) noexcept {
        const auto& identity = events.borrowed_lifetime();
        // Published identity/error never change. Established ordinary waits
        // acquire no Runtime-global gate and issue no registration syscall.
        if (setup_done.load(std::memory_order_acquire)) {
            if (lifetime != identity) return fail(std::errc::operation_not_permitted);
            return setup_error ? status<error_code>{fail(setup_error)} : status<error_code>{};
        }
        // Lock order: setup -> lifetime -> operation -> backend. Callbacks
        // acquire only backend locks, never the lifetime/operation gates.
        std::lock_guard setup_lock{setup_mutex};
        if (lifetime && lifetime != identity) return fail(std::errc::operation_not_permitted);
        if (!lifetime) lifetime = identity;
        std::lock_guard lifetime_lock{lifetime->mutex};
        std::lock_guard operation_lock{operation};
        if (closed) return fail(std::errc::operation_canceled);
        if (!valid_interest(allowed) ||
            (kind != pal::HandleKind::native && kind != pal::HandleKind::socket))
            return fail(std::errc::invalid_argument);
        if (!pal::valid_handle(handle.load(std::memory_order_relaxed), kind))
            return fail(std::errc::bad_file_descriptor);
        if (auto supported = backend.supported(kind); !supported) return supported;
        if (lifetime->events == nullptr) return fail(std::errc::operation_not_permitted);
        if (auto error = events.io_error(); error) return fail(error);
        for (auto* other = lifetime->claims; other != nullptr; other = other->next) {
            if (other->handle == handle.load(std::memory_order_relaxed))
                return fail(std::errc::operation_in_progress);
        }
        claim.handle = handle.load(std::memory_order_relaxed);
        claim.next = lifetime->claims;
        lifetime->claims = &claim;
        claimed = true;
        if (auto added = backend.setup(events, claim.handle); !added) setup_error = added.error();
        setup_done.store(true, std::memory_order_release);
        if (setup_error) { unclaim(); return fail(setup_error); }
        return {};
    }

    void reset() noexcept {
        std::lock_guard setup_lock{setup_mutex};
        std::unique_lock<std::mutex> lifetime_lock;
        if (lifetime) lifetime_lock = std::unique_lock<std::mutex>{lifetime->mutex};
        EventLoop* events = lifetime ? lifetime->events : nullptr;
        {
            std::lock_guard operation_lock{operation};
            if (closed) return;
            closed = true;
            handle.store(pal::invalid_handle, std::memory_order_release);
            backend.close();
        }
        // No operation lock while draining: ring cancellation/backpressure may
        // itself deliver callbacks. The lifetime gate pins the EventLoop.
        if (events != nullptr) {
            backend.retire(*events);
            backend.teardown(*events);
        }
        unclaim();
    }

    // Requires the lifetime gate, or an unbound state.
    void unclaim() noexcept {
        if (!claimed) return;
        auto** link = &lifetime->claims;
        while (*link != nullptr && *link != &claim) link = &(*link)->next;
        if (*link == &claim) *link = claim.next;
        claim.next = nullptr;
        claimed = false;
    }

    std::atomic<pal::NativeHandle> handle{pal::invalid_handle};
    const unsigned allowed;
    const pal::HandleKind kind;
    std::mutex operation{};
    bool closed = false;
    bool busy = false;
    WatchBackend backend;
private:
    std::mutex setup_mutex{};
    std::shared_ptr<muxio::detail::BorrowedIoLifetime> lifetime{};
    muxio::detail::BorrowedFdClaim claim{};
    bool claimed = false;
    error_code setup_error{};
    std::atomic<bool> setup_done{false};
};

class WatchAwaiter {
public:
    WatchAwaiter(std::shared_ptr<WatchState> state, Interest interest) noexcept
        : state_(std::move(state)), mask_(static_cast<unsigned>(interest)) {
        cancellation_.ctx = this;
        cancellation_.fn = [](muxio::detail::CancellationNode* node) noexcept {
            static_cast<WatchAwaiter*>(node->ctx)->cancel();
        };
    }
    WatchAwaiter(const WatchAwaiter&) = delete;
    WatchAwaiter& operator=(const WatchAwaiter&) = delete;
    ~WatchAwaiter() { release(); }
    [[nodiscard]] bool await_ready() const noexcept { return false; }

    template <SocketPromise Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        runtime_ = h.promise().runtime();
        control_ = &h.promise().control();
        waker_ = h.promise().waker();
        events_ = &runtime_->events();
        if (!state_) return suspend_unless(finish(fail(std::errc::bad_file_descriptor)));
        if (!valid_interest(mask_) || (mask_ & ~state_->allowed) != 0 ||
            !valid_interest(state_->allowed) ||
            (state_->kind != pal::HandleKind::native && state_->kind != pal::HandleKind::socket))
            return suspend_unless(finish(fail(std::errc::invalid_argument)));
        if (control_->cancellation_pending())
            return suspend_unless(finish(fail(std::errc::operation_canceled)));
        if (auto setup = state_->setup(*events_); !setup)
            return suspend_unless(finish(fail(setup.error())));
        {
            std::lock_guard lock{state_->operation};
            if (state_->closed) return suspend_unless(finish(fail(std::errc::operation_canceled)));
            if (state_->busy) return suspend_unless(finish(fail(std::errc::operation_in_progress)));
            state_->busy = true;
            owned_ = true;
        }
        if (!h.promise().cancellation_root().arm(cancellation_))
            return suspend_unless(finish(fail(std::errc::operation_canceled)));
        return suspend_unless(poll());
    }

    [[nodiscard]] expected<ReadyEvents, error_code> await_resume() noexcept {
        release();
        return std::move(result_);
    }

private:
    bool suspend_unless(bool ready) noexcept {
        if (!ready) control_->set_resume_poll(this, [](void* context) noexcept {
            return static_cast<WatchAwaiter*>(context)->poll();
        });
        return !ready;
    }
    bool finish(expected<ReadyEvents, error_code> result) noexcept {
        end_wait();
        result_ = std::move(result);
        completed_ = true;
        if (!muxio::detail::poll_budget_consume()) { waker_.wake(); return false; }
        return true;
    }
    void start_wait() noexcept {
#if MUXIO_DIAGNOSTICS
        if (!waiting_) {
            waiting_ = true;
            runtime_->record_readiness_wait(1);
            control_->diagnostics.update_wait(diagnostics::WaitKind::readiness,
                pal::handle_bits(state_->handle.load(std::memory_order_relaxed)));
        }
#endif
    }
    void end_wait() noexcept {
#if MUXIO_DIAGNOSTICS
        if (waiting_) {
            waiting_ = false;
            runtime_->record_readiness_wait(-1);
            control_->diagnostics.update_wait(diagnostics::WaitKind::none, 0);
        }
#endif
    }

    bool poll() noexcept {
        if (completed_) return true;
        std::lock_guard operation_lock{state_->operation};
        // Completion backends join the final wake fence before inspecting
        // cancellation/reset/error or reusing their intrusive request.
        auto retired = state_->backend.begin_poll(*events_);
        if (auto error = events_->io_error(); error) return finish(fail(error));
        if (state_->closed || cancelled_ || control_->cancellation_pending())
            return finish(fail(std::errc::operation_canceled));
        if (!retired) return finish(fail(retired.error()));
        auto ready = state_->backend.poll(*events_,
            state_->handle.load(std::memory_order_relaxed), mask_, waker_);
        if (!ready) {
            if (ready.error() == std::errc::interrupted) {
                (void)muxio::detail::poll_budget_consume();
                waker_.wake();
                return false;
            }
            return finish(fail(ready.error()));
        }
        if (*ready) return finish(**ready);
        start_wait();
        return false;
    }

    void cancel() noexcept {
        {
            std::lock_guard lock{state_->operation};
            cancelled_ = true;
            if (completed_) return;
        }
        state_->backend.cancel(*events_);
    }

    void release() noexcept {
        // Stored awaiters may outlive both await_resume and their TaskControl.
        // CancellationNode retains its owner after disarm: all cleanup must
        // be one-shot, not merely the final control access.
        if (released_) return;
        released_ = true;
        (void)cancellation_.disarm();
        if (owned_) {
            state_->backend.drain(*events_);
            std::lock_guard lock{state_->operation};
            state_->backend.release();
            state_->busy = false;
            owned_ = false;
        }
        end_wait();
        if (auto* control = std::exchange(control_, nullptr); control != nullptr)
            control->clear_resume_poll(this);
    }

    std::shared_ptr<WatchState> state_;
    unsigned mask_;
    RuntimeContext* runtime_ = nullptr;
    EventLoop* events_ = nullptr;
    muxio::detail::TaskControl* control_ = nullptr;
    Waker waker_{};
    muxio::detail::CancellationNode cancellation_{};
    expected<ReadyEvents, error_code> result_ = fail(std::errc::operation_in_progress);
    bool owned_ = false;
    bool released_ = false;
    bool completed_ = false;
    bool cancelled_ = false;
#if MUXIO_DIAGNOSTICS
    bool waiting_ = false;
#endif
};
} // namespace muxio::io::detail
