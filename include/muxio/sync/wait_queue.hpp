#pragma once

#include <atomic>
#include <cassert>
#include <concepts>
#include <coroutine>
#include <cstddef>
#include <type_traits>
#include <utility>

#include <muxio/core/budget.hpp>
#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>
#include <muxio/core/waker.hpp>
#include <muxio/coro/task.hpp>

namespace muxio::sync::detail {

enum class WaitState : unsigned char {
    idle,
    registering,
    waiting,
    acquired,
    granted,
    cancelled,
    completed,
};

struct WaitLink {
    WaitLink* prev = this;
    WaitLink* next = this;
};

/// Intrusive, frame-owned waiter. The primitive's lock protects links, state
/// and Waker publication. wake_in_flight is the separate lifetime fence: a
/// notifier reserves it under that lock before exporting any raw Waker.
struct WaitNode : WaitLink {
    Waker waker{};
    WaitState state = WaitState::idle;
    bool linked = false;
    std::atomic<bool> registration_in_flight{false};
    std::atomic<bool> wake_in_flight{false};

    void wait_for_registration() const noexcept {
        while (registration_in_flight.load(std::memory_order_acquire)) {
        }
    }

    void wait_for_wake() const noexcept {
        // Do not use atomic::notify after clearing this flag: the acquire load
        // may let the other thread destroy the node immediately. There must be
        // no further node access after the notifier's release store.
        while (wake_in_flight.load(std::memory_order_acquire)) {
        }
    }
};

/// All operations, including operations on a detached snapshot, require the
/// same primitive lock. Sentinel links allow erase(node) to unlink a waiter
/// from either the live queue or a notifier's stack-owned snapshot in O(1).
class WaitQueue {
public:
    WaitQueue() noexcept = default;
    WaitQueue(const WaitQueue&) = delete;
    WaitQueue& operator=(const WaitQueue&) = delete;
    ~WaitQueue() { assert(empty()); }

    [[nodiscard]] bool empty() const noexcept { return anchor_.next == &anchor_; }

    [[nodiscard]] std::size_t size() const noexcept {
        std::size_t count = 0;
        for (auto* link = anchor_.next; link != &anchor_; link = link->next) {
            ++count;
        }
        return count;
    }

    void push_back(WaitNode& node) noexcept {
        assert(!node.linked);
        node.prev = anchor_.prev;
        node.next = &anchor_;
        anchor_.prev->next = &node;
        anchor_.prev = &node;
        node.linked = true;
    }

    static void erase(WaitNode& node) noexcept {
        if (!node.linked) {
            return;
        }
        node.prev->next = node.next;
        node.next->prev = node.prev;
        node.prev = &node;
        node.next = &node;
        node.linked = false;
    }

    [[nodiscard]] WaitNode& front() const noexcept {
        assert(!empty());
        return *static_cast<WaitNode*>(anchor_.next);
    }

    void pop_front() noexcept { erase(front()); }

    /// Snapshot only the callers present at this exact notification point.
    void take_all(WaitQueue& source) noexcept {
        assert(this != &source && empty());
        if (source.empty()) {
            return;
        }
        anchor_.next = source.anchor_.next;
        anchor_.prev = source.anchor_.prev;
        anchor_.next->prev = &anchor_;
        anchor_.prev->next = &anchor_;
        source.anchor_.next = &source.anchor_;
        source.anchor_.prev = &source.anchor_;
    }

private:
    WaitLink anchor_{};
};

/// A single notifier's reservation. capture() runs under the owner lock;
/// wake() runs outside it. Cancellation and ordinary completion/destruction
/// must fence on the node before allowing its frame or task to be reclaimed.
/// Wakers must enqueue, not synchronously resume/destroy the awaiting frame:
/// inline resumption would wait on its own reservation. Supporting that needs
/// an independent task retain/release API, not an in-frame fence.
class WakeTicket {
public:
    WakeTicket() noexcept = default;
    WakeTicket(const WakeTicket&) = delete;
    WakeTicket& operator=(const WakeTicket&) = delete;
    ~WakeTicket() { assert(node_ == nullptr); }

    void capture(WaitNode& node) noexcept {
        assert(node_ == nullptr && node.state == WaitState::granted);
        assert(!node.wake_in_flight.load(std::memory_order_relaxed));
        node.wake_in_flight.store(true, std::memory_order_relaxed);
        waker_ = node.waker;
        node_ = &node;
    }

    void wake() noexcept {
        auto* node = std::exchange(node_, nullptr);
        if (node == nullptr) {
            return;
        }
        const auto waker = waker_;
        waker_ = {};
        waker.wake();
        // LAST node access: cancellation/completion may destroy it immediately.
        node->wake_in_flight.store(false, std::memory_order_release);
    }

private:
    WaitNode* node_ = nullptr;
    Waker waker_{};
};

class WakeBatch {
public:
    static constexpr std::size_t capacity = 64;

    [[nodiscard]] bool full() const noexcept { return count_ == capacity; }

    void push(WaitNode& node) noexcept {
        assert(!full());
        tickets_[count_++].capture(node);
    }

    void wake_all() noexcept {
        const auto count = std::exchange(count_, 0);
        for (std::size_t i = 0; i < count; ++i) {
            tickets_[i].wake();
        }
    }

private:
    WakeTicket tickets_[capacity]{};
    std::size_t count_ = 0;
};

template <typename T>
concept WaiterClass = std::is_class_v<T>;

template <typename T>
concept WaiterCancellationPromise = requires(T& promise, muxio::detail::CancellationNode& node) {
    { promise.cancellation_root().arm(node) } -> std::same_as<bool>;
};

/// Registration, cancellation and resource authorization are serialized by the
/// owner lock. Cancellation also waits outside that lock for exported Wakers.
/// Requires CancellationNode::disarm() to join any active callback, and task
/// reclamation to run cleanup/destructors before freeing the Waker's target.
template <WaiterClass Derived, WaiterClass Owner>
class WaitAwaitableBase {
public:
    using CancelFunction = void (*)(Owner&, WaitNode&) noexcept;

    WaitAwaitableBase(Owner& owner, CancelFunction cancel) noexcept
        : owner_(owner), cancel_(cancel) {}
    WaitAwaitableBase(const WaitAwaitableBase&) = delete;
    WaitAwaitableBase& operator=(const WaitAwaitableBase&) = delete;

    [[nodiscard]] bool await_ready() noexcept {
        // Acquisition here is speculative. Always enter promise-aware
        // await_suspend so an immediately available resource cannot bypass a
        // sticky cancellation request. Accepted fast paths still return false
        // from await_suspend and incur no scheduler hop.
        (void)static_cast<Derived*>(this)->try_acquire();
        return false;
    }

    template <typename Promise>
        requires PromiseWithWaker<Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        // Initialize before publishing a callback or queue entry. The callback
        // and enqueue_or_acquire never access this Waker until registration.
        node_.waker = h.promise().waker();
        auto* const node = &node_;
        node->registration_in_flight.store(true, std::memory_order_relaxed);
        if (!static_cast<Derived*>(this)->begin_registration()) {
            cancel_(owner_, node_);
            // No callback was armed, so rejection must not suspend. LAST node
            // access on this path; await_resume reports operation_canceled.
            node->registration_in_flight.store(false, std::memory_order_release);
            return false;
        }
        if constexpr (WaiterCancellationPromise<Promise>) {
            cancellation_.ctx = this;
            cancellation_.fn = [](muxio::detail::CancellationNode* cancellation) noexcept {
                auto* self = static_cast<WaitAwaitableBase*>(cancellation->ctx);
                // Published before arm() and immutable thereafter. Save before
                // unregistering/rollback, which may select another coroutine.
                const Waker wake = self->node_.waker;
                self->cancel_(self->owner_, self->node_);
                // No owner lock is held. Join registration and any notifier's
                // exported Waker before granting cooperative resumption.
                self->node_.wait_for_registration();
                self->node_.wait_for_wake();
                // LAST awaiter access is above. CancellationNode::disarm joins
                // this callback, and Waker only enqueues (never resumes inline).
                wake.wake();
            };
            if (!h.promise().cancellation_root().arm(cancellation_)) {
                cancel_(owner_, node_);
                // Cancellation won before registration. Return directly to
                // await_resume, which reports the rolled-back authorization as
                // operation_canceled; no callback exists to wake a suspension.
                // LAST node access on this path.
                node->registration_in_flight.store(false, std::memory_order_release);
                return false;
            }
        }

        const bool suspend = !static_cast<Derived*>(this)->enqueue_or_acquire();
#if MUXIO_DIAGNOSTICS
        if constexpr (requires { h.promise().control().diagnostics; }) {
            if (suspend) {
                h.promise().control().diagnostics.update_wait(
                    diagnostics::WaitKind::synchronization,
                    reinterpret_cast<std::uintptr_t>(&owner_));
            }
        }
#endif
        // Callback/completion/destruction fences this registration tail. LAST
        // node access: after this store a different worker may destroy it.
        node->registration_in_flight.store(false, std::memory_order_release);
        if (!suspend && !muxio::detail::poll_budget_consume()) {
            // The resource is already acquired. Keep it, but return to the
            // scheduler behind other runnable work instead of letting an
            // always-ready loop monopolize this worker.
            h.promise().waker().wake();
            return true;
        }
        return suspend;
    }

    [[nodiscard]] status<error_code> await_resume() noexcept {
        // disarm joins callbacks without the owner lock. Once joined, complete
        // either consumes an authorization or reports cancellation, never a
        // successful guard for a resource already rolled back.
        (void)cancellation_.disarm();
        node_.wait_for_registration();
        node_.wait_for_wake();
        // A request may have arrived after arm() but before callback delivery.
        // pending() respects the core's task-local shield; disarm() returning
        // false alone is NOT cancellation (shielded arm() does not link).
        if (cancellation_.owner != nullptr && cancellation_.owner->pending()) {
            cancel_(owner_, node_);
        }
        if (!static_cast<Derived*>(this)->complete()) {
            return fail(std::errc::operation_canceled);
        }
        return {};
    }

    ~WaitAwaitableBase() {
        (void)cancellation_.disarm();
        cancel_(owner_, node_);
        node_.wait_for_registration();
        node_.wait_for_wake();
    }

protected:
    Owner& owner_;
    WaitNode node_{};

private:
    CancelFunction cancel_;
    muxio::detail::CancellationNode cancellation_{};
};

} // namespace muxio::sync::detail
