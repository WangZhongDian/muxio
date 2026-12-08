#include <muxio/muxio.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <thread>

namespace mx = muxio;
using namespace std::chrono_literals;

static int failures = 0;
#define CHECK(condition)                                                       \
    do {                                                                       \
        if (!(condition)) {                                                    \
            std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__,        \
                         #condition);                                          \
            ++failures;                                                        \
        }                                                                      \
    } while (false)

namespace {

// Gate each worker once, after its first empty-ready check and before its epoch
// snapshot. No worker can consume the publication while another is still gated.
struct ParkingGate {
    std::atomic<unsigned int> arrived{0};
    std::atomic<bool> released{false};

    static void enter(void* context, std::size_t index) noexcept {
        auto& self = *static_cast<ParkingGate*>(context);
        const unsigned int bit = 1U << index;
        if ((self.arrived.fetch_or(bit, std::memory_order_acq_rel) & bit) != 0) {
            return;
        }
        while (!self.released.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }
};

static bool wait_for_return(const std::atomic<bool>& returned) {
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (!returned.load(std::memory_order_acquire)) {
        if (std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
        std::this_thread::sleep_for(1ms);
    }
    return true;
}

static mx::task<mx::status<mx::error_code>> waiting_root(
    mx::sync::Event& event, std::atomic<bool>& progressed) {
    auto result = co_await event.wait();
    if (result) {
        progressed.store(true, std::memory_order_release);
    }
    co_return result;
}

static mx::task<void> submitted_child(
    mx::sync::Event& event, std::atomic<bool>& progressed) {
    progressed.store(true, std::memory_order_release);
    event.set();
    co_return {};
}

// Only used after the gate/progress deadline has already failed. Repeated exact
// scheduler wakes let the old broken handshake drain safely, without turning a
// stranded runnable into a passing test. A second bound also covers exit bugs.
static void rescue(mx::DefaultRuntime& runtime, mx::sync::Event& event,
                   const std::atomic<bool>& returned) {
    event.set();
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (!returned.load(std::memory_order_acquire)) {
        if (std::chrono::steady_clock::now() >= deadline) {
            std::fprintf(stderr, "scheduler parking rescue timed out\n");
            std::fflush(nullptr);
            std::_Exit(1);
        }
        runtime.scheduler().wake();
        std::this_thread::sleep_for(1ms);
    }
}

static bool run_session(mx::DefaultRuntime& runtime, std::size_t workers,
                        int repetition, bool external_submission) {
    ParkingGate gate;
    mx::sync::Event event;
    std::atomic<bool> root_progress{false};
    std::atomic<bool> child_progress{false};
    std::atomic<bool> returned{false};
    bool root_ok = false;
    runtime.scheduler().set_test_parking_hook(&ParkingGate::enter, &gate);
    std::thread runner{[&] {
        root_ok = runtime.block_on(waiting_root(event, root_progress)).has_value();
        returned.store(true, std::memory_order_release);
    }};

    const unsigned int all_workers = (1U << workers) - 1U;
    const auto gate_deadline = std::chrono::steady_clock::now() + 5s;
    while (gate.arrived.load(std::memory_order_acquire) != all_workers &&
           !returned.load(std::memory_order_acquire) &&
           std::chrono::steady_clock::now() < gate_deadline) {
        std::this_thread::sleep_for(1ms);
    }
    const bool gated = gate.arrived.load(std::memory_order_acquire) == all_workers;
    CHECK(gated);
    if (!gated) {
        gate.released.store(true, std::memory_order_release);
        if (!returned.load(std::memory_order_acquire)) {
            rescue(runtime, event, returned);
        }
        runner.join();
        runtime.scheduler().set_test_parking_hook(nullptr);
        CHECK(root_ok);
        return false;
    }

    // All workers are stopped at the former race point, including the one that
    // suspended the root and retired its execute() wake. The foreign producer
    // completes ready accounting, queue publication AND epoch increment before
    // any worker may take its epoch snapshot. There are no timers/rescue wakes.
    bool admitted = true;
    if (external_submission) {
        admitted = runtime.handle().spawn_detached(
            submitted_child(event, child_progress)).has_value();
    } else {
        event.set();
    }
    gate.released.store(true, std::memory_order_release);

    const bool returned_before_rescue = wait_for_return(returned);
    const bool progress_before_rescue = root_progress.load(std::memory_order_acquire) &&
        (!external_submission || child_progress.load(std::memory_order_acquire));
    std::printf("parking workers=%zu session=%d source=%s "
                "task_progress_before_rescue=%d returned_before_rescue=%d\n",
                workers, repetition, external_submission ? "submission" : "wake",
                progress_before_rescue, returned_before_rescue);
    std::fflush(stdout);
    CHECK(admitted);
    CHECK(progress_before_rescue);
    CHECK(returned_before_rescue);
    if (!returned_before_rescue) {
        rescue(runtime, event, returned);
    }
    runner.join();
    runtime.scheduler().set_test_parking_hook(nullptr);
    CHECK(root_ok);
    CHECK(runtime.metrics().active_tasks == 0);
    CHECK(runtime.metrics().ready_runnables == 0);
    return admitted && progress_before_rescue && returned_before_rescue && root_ok;
}

} // namespace

int main() {
    for (std::size_t workers : {1U, 4U}) {
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = workers}};
        // Reuse the persistent peers and reopen external admission each time.
        for (int repetition = 0; repetition != 4; ++repetition) {
            if (!run_session(runtime, workers, repetition, false) ||
                !run_session(runtime, workers, repetition, true)) {
                return 1;
            }
        }
    }
    std::printf("SCHEDULER PARKING TESTS: %d failure(s)\n", failures);
    return failures == 0 ? 0 : 1;
}
