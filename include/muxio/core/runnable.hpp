#pragma once

#include <muxio/core/config.hpp>

namespace muxio {

/// Type-erased, intrusive unit of work understood by the scheduler.
///
/// A `Runnable` is embedded directly inside a coroutine frame (or a reaper),
/// so enqueuing never allocates. `next_` is the intrusive link used by the
/// run queue.
struct Runnable {
    Runnable* next_ = nullptr;
    void (*run_fn_)(Runnable*) noexcept = nullptr;

    void run() noexcept { run_fn_(this); }
};

} // namespace muxio
