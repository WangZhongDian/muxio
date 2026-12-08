#pragma once

#include <atomic>

#include <muxio/core/config.hpp>

namespace muxio {

#if MUXIO_DIAGNOSTICS
namespace detail { struct TaskDiagnostics; }
#endif

/// Type-erased intrusive unit of work understood by every scheduler. The node
/// lives in a coroutine frame; queue links never require a separate allocation.
struct Runnable {
#if MUXIO_DIAGNOSTICS
    detail::TaskDiagnostics* diagnostics_ = nullptr;
#endif
    std::atomic<Runnable*> next_{nullptr};
    void (*run_fn_)(Runnable*) noexcept = nullptr;
    /// Set by the cooperative-budget path and consumed by the scheduling
    /// policy. A fair re-entry must not reuse the per-worker LIFO slot; it goes
    /// behind other runnable work so a synchronous fast-path loop cannot starve
    /// its peers.
    std::atomic<bool> fair_{false};

    void run() noexcept { run_fn_(this); }
};

} // namespace muxio
