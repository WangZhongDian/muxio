#pragma once

#include <atomic>

#include <muxio/core/config.hpp>

namespace muxio {

/// Type-erased intrusive unit of work understood by every scheduler. The node
/// lives in a coroutine frame; queue links never require a separate allocation.
struct Runnable {
    std::atomic<Runnable*> next_{nullptr};
    void (*run_fn_)(Runnable*) noexcept = nullptr;

    void run() noexcept { run_fn_(this); }
};

} // namespace muxio
