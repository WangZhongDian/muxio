#pragma once

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

#include <muxio/core/config.hpp>
#include <muxio/runtime/diagnostics.hpp>

namespace muxio {

struct SlowPollInfo {
    std::uint64_t elapsed_ns = 0;
    std::size_t worker = 0;
    /// Captured before run(): the task may self-destroy during this poll.
    diagnostics::TaskSnapshot task{};
};

/// Invoked on the worker thread, without allocation, when a single poll exceeds
/// the configured threshold. Keep the hook tiny; it must not block.
using SlowPollHook = void (*)(void* context, const SlowPollInfo& info) noexcept;

/// Per-worker counters. Each slot has a single writer (its worker) while being
/// read by Runtime::metrics(), so the hot path never contends on a shared
/// cache line. Relaxed operations are enough: the snapshot is diagnostic.
struct WorkerMetrics {
    std::uint64_t polls = 0;
    std::uint64_t poll_time_ns = 0;
    std::uint64_t poll_time_ns_max = 0;
    std::uint64_t steals = 0;
    std::uint64_t external_runs = 0;
    std::uint64_t budget_yields = 0;
    std::uint64_t slow_polls = 0;
    std::size_t queue_depth = 0;
    // Signed because an operation can start and finish on different workers.
    std::int64_t readiness_io_balance = 0;
};

/// Point-in-time snapshot of the runtime's observability counters. Aggregate
/// fields are summed across workers; `workers` retains the per-worker detail.
struct RuntimeMetrics {
    std::uint64_t tasks_spawned = 0;
    std::uint64_t tasks_completed = 0;
    std::size_t active_tasks = 0;
    std::size_t ready_runnables = 0;
    /// Approximate outstanding epoll/kqueue socket waits, not completion requests.
    std::size_t pending_readiness_io = 0;

    std::uint64_t polls = 0;
    std::uint64_t poll_time_ns_total = 0;
    std::uint64_t poll_time_ns_max = 0;
    std::uint64_t steals = 0;
    std::uint64_t external_injections = 0;
    std::uint64_t budget_yields = 0;
    std::uint64_t slow_polls = 0;

    std::vector<WorkerMetrics> workers;
    /// Approximate queue depth per worker, filled when the scheduler exposes it.
    std::vector<std::size_t> worker_queue_depths;
    /// False means diagnostic counters were not collected, not measured zero.
    bool diagnostics_enabled = diagnostics::enabled;
};

namespace detail {

#if MUXIO_DIAGNOSTICS
/// One per-worker counter block. Kept on its own cache line so concurrent
/// workers never invalidate each other's counters.
struct alignas(cache_line_size) WorkerMetricsSlot {
    std::atomic<std::uint64_t> polls{0};
    std::atomic<std::uint64_t> poll_time_ns{0};
    std::atomic<std::uint64_t> poll_time_ns_max{0};
    std::atomic<std::uint64_t> steals{0};
    std::atomic<std::uint64_t> external_runs{0};
    std::atomic<std::uint64_t> budget_yields{0};
    std::atomic<std::uint64_t> slow_polls{0};
    std::atomic<std::int64_t> readiness_io_balance{0};
};

static_assert(sizeof(WorkerMetricsSlot) == cache_line_size);

class RuntimeMetricsState {
public:
    void set_worker_count(std::size_t count) {
        if (count <= slot_count_) {
            return;
        }
        slots_ = std::make_unique<WorkerMetricsSlot[]>(count);
        slot_count_ = count;
    }

    [[nodiscard]] std::size_t slot_count() const noexcept { return slot_count_; }

    /// Hot-path record: one relaxed store per field, owner thread only.
    void record_poll(std::size_t worker, std::uint64_t elapsed_ns) noexcept {
        auto* slot = at(worker);
        if (slot == nullptr) {
            return;
        }
        slot->polls.fetch_add(1, std::memory_order_relaxed);
        slot->poll_time_ns.fetch_add(elapsed_ns, std::memory_order_relaxed);
        auto previous = slot->poll_time_ns_max.load(std::memory_order_relaxed);
        while (elapsed_ns > previous &&
               !slot->poll_time_ns_max.compare_exchange_weak(
                   previous, elapsed_ns, std::memory_order_relaxed,
                   std::memory_order_relaxed)) {
        }
    }

    void record_slow_poll(std::size_t worker) noexcept {
        if (auto* slot = at(worker); slot != nullptr) {
            slot->slow_polls.fetch_add(1, std::memory_order_relaxed);
        }
    }

    void record_steal(std::size_t worker) noexcept {
        if (auto* slot = at(worker); slot != nullptr) {
            slot->steals.fetch_add(1, std::memory_order_relaxed);
        }
    }

    void record_external_run(std::size_t worker) noexcept {
        if (auto* slot = at(worker); slot != nullptr) {
            slot->external_runs.fetch_add(1, std::memory_order_relaxed);
        }
    }

    void record_budget_yield(std::size_t worker) noexcept {
        if (auto* slot = at(worker); slot != nullptr) {
            slot->budget_yields.fetch_add(1, std::memory_order_relaxed);
        }
    }

    void record_readiness_wait(std::size_t worker, std::int64_t delta) noexcept {
        if (auto* slot = at(worker); slot != nullptr) {
            slot->readiness_io_balance.fetch_add(delta, std::memory_order_relaxed);
        }
    }

    void set_slow_poll(std::uint64_t threshold_ns, SlowPollHook hook,
                       void* context) noexcept {
        slow_poll_threshold_ns = threshold_ns;
        slow_poll_hook = hook;
        slow_poll_context = context;
    }

    [[nodiscard]] RuntimeMetrics snapshot() const noexcept {
        RuntimeMetrics out;
        std::int64_t readiness_io = 0;
        out.workers.resize(slot_count_);
        for (std::size_t i = 0; i < slot_count_; ++i) {
            const auto& slot = slots_[i];
            auto& worker = out.workers[i];
            worker.polls = slot.polls.load(std::memory_order_relaxed);
            worker.poll_time_ns = slot.poll_time_ns.load(std::memory_order_relaxed);
            worker.poll_time_ns_max =
                slot.poll_time_ns_max.load(std::memory_order_relaxed);
            worker.steals = slot.steals.load(std::memory_order_relaxed);
            worker.external_runs =
                slot.external_runs.load(std::memory_order_relaxed);
            worker.budget_yields =
                slot.budget_yields.load(std::memory_order_relaxed);
            worker.slow_polls = slot.slow_polls.load(std::memory_order_relaxed);
            worker.readiness_io_balance = slot.readiness_io_balance.load(std::memory_order_relaxed);
            readiness_io += worker.readiness_io_balance;

            out.polls += worker.polls;
            out.poll_time_ns_total += worker.poll_time_ns;
            out.poll_time_ns_max =
                std::max(out.poll_time_ns_max, worker.poll_time_ns_max);
            out.steals += worker.steals;
            out.external_injections += worker.external_runs;
            out.budget_yields += worker.budget_yields;
            out.slow_polls += worker.slow_polls;
        }
        out.pending_readiness_io = readiness_io > 0 ? static_cast<std::size_t>(readiness_io) : 0;
        return out;
    }

    std::uint64_t slow_poll_threshold_ns = 0;
    SlowPollHook slow_poll_hook = nullptr;
    void* slow_poll_context = nullptr;

private:
    [[nodiscard]] WorkerMetricsSlot* at(std::size_t index) noexcept {
        return index < slot_count_ ? &slots_[index] : nullptr;
    }

    std::unique_ptr<WorkerMetricsSlot[]> slots_{};
    std::size_t slot_count_ = 0;
};

#else

/// No slots, atomics, hook storage or runtime enablement branch in production.
class RuntimeMetricsState {
public:
    void set_worker_count(std::size_t) noexcept {}
    void record_budget_yield(std::size_t) noexcept {}
    void record_steal(std::size_t) noexcept {}
    void record_external_run(std::size_t) noexcept {}
    void record_readiness_wait(std::size_t, std::int64_t) noexcept {}
    void set_slow_poll(std::uint64_t, SlowPollHook, void*) noexcept {}
    [[nodiscard]] auto snapshot() const noexcept -> RuntimeMetrics { return {}; }
};

#endif

} // namespace detail

} // namespace muxio
