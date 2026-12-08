#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <vector>

#include <muxio/runtime/context.hpp>
#include <muxio/sched/queue.hpp>

namespace muxio {

/// Zero-worker policy: all tasks, timers and I/O are driven by the thread that
/// calls Runtime::block_on. Foreign threads use RuntimeContext's MPSC lane and
/// eventfd notification; they never access the owner-only local queue.
class LocalScheduler {
public:
    static constexpr bool background_events = false;

    void schedule(Runnable* r) noexcept { queue_.push(r); }

    /// Only the owner queue exists for Local; exposed for RuntimeMetrics.
    [[nodiscard]] std::vector<std::size_t> queue_depths() const {
        return {queue_.size()};
    }

    void run(RuntimeContext& runtime) noexcept {
        RuntimeScope runtime_scope{&runtime};
        WorkerScope worker_scope{this, 0};
        // This thread is the sole reactor for Local: task suspension and
        // cancellation may update registrations directly, before the next poll.
        ReactorScope reactor_scope;
        while (!runtime.quiescent()) {
            // A backend fault broadcasts cancellation; keep polling runnable
            // cleanup until every accepted task and request has retired.
            (void)runtime.events().poll_inline();
            Runnable* r = queue_.pop();
            if (r == nullptr) {
                r = runtime.next_external();
#if MUXIO_DIAGNOSTICS
                if (r != nullptr) {
                    runtime.record_external_run();
                }
#endif
            }
            if (r != nullptr) {
                runtime.execute(r);
                continue;
            }
            (void)runtime.events().wait_inline();
        }
    }

private:
    detail::IntrusiveQueue queue_{};
};

} // namespace muxio
