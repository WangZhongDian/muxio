#include <muxio/muxio.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>

namespace mx = muxio;

static int failures = 0;
#define CHECK(value)                                                            \
    do {                                                                        \
        if (!(value)) {                                                         \
            std::printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #value);        \
            ++failures;                                                         \
        }                                                                       \
    } while (false)

namespace {

struct BudgetState {
    mx::sync::Mutex mutex;
    std::atomic<bool> peer_started{false};
    std::atomic<int> observed_peer_at{-1};
};

mx::task<void> peer_task(BudgetState& state) {
    state.peer_started.store(true, std::memory_order_release);
    co_return {};
}

/// Acquires and releases an uncontended mutex 2,000 times. Without the
/// cooperative budget this whole loop runs inside a single poll and the peer
/// task cannot execute until it is done.
mx::task<int> mutex_hog(BudgetState& state) {
    int observed = -1;
    for (int i = 0; i < 2000; ++i) {
        auto guard = co_await state.mutex.lock();
        if (!guard) {
            co_return -2;
        }
        if (observed < 0 && state.peer_started.load(std::memory_order_acquire)) {
            observed = i;
        }
        guard->unlock();
    }
    co_return observed;
}

mx::task<mx::expected<bool, mx::error_code>> starve_case(BudgetState& state) {
    auto hog_admission = mx::spawn(mutex_hog(state));
    if (!hog_admission) co_return mx::fail(hog_admission.error());
    auto hog = std::move(*hog_admission);
    auto peer_admission = mx::spawn(peer_task(state));
    if (!peer_admission) {
        if (hog.valid()) hog.cancel();
        if (hog.valid()) (void)co_await hog;
        co_return mx::fail(peer_admission.error());
    }
    auto peer = std::move(*peer_admission);
    auto hog_result = co_await std::move(hog);
    co_await std::move(peer);
    if (hog_result < 0) {
        co_return false;
    }
    co_return true;
}

/// A cancellation point resumes inline. A tight loop over it must also be
/// bounded by the cooperative budget.
mx::task<bool> cancellation_point_hog() {
    for (int i = 0; i < 2000; ++i) {
        auto point = co_await mx::cancellation_point();
        if (!point) {
            co_return false;
        }
    }
    co_return true;
}

mx::task<mx::status<mx::error_code>> unbounded_producer(
    mx::channel::unbounded_mpsc::Sender<int> sender, int count) {
    for (int index = 0; index < count; ++index) {
        auto sent = co_await sender.send(index);
        if (!sent) {
            co_return mx::fail(sent.error());
        }
    }
    co_return mx::status<mx::error_code>{};
}

/// Every unbounded send is a synchronous-ready await; the budget path keeps the
/// granted send, re-enters the scheduler and must not lose or duplicate values.
mx::task<mx::expected<long long, mx::error_code>> unbounded_case() {
    auto made = mx::channel::make_unbounded<int>();
    if (!made) {
        co_return mx::fail(made.error());
    }
    auto producer_handle_admission = mx::spawn(unbounded_producer(std::move(made->sender), 600));
    if (!producer_handle_admission) co_return mx::fail(producer_handle_admission.error());
    auto producer_handle = std::move(*producer_handle_admission);
    long long sum = 0;
    for (int index = 0; index < 600; ++index) {
        auto value = co_await made->receiver.recv();
        if (!value) {
            co_return mx::fail(value.error());
        }
        sum += *value;
    }
    auto produced = co_await std::move(producer_handle);
    if (!produced) {
        co_return mx::fail(produced.error());
    }
    co_return sum;
}

template <typename Runtime>
bool run_local_checks() {
    {
        BudgetState state;
        mx::LocalRuntime runtime;
        auto result = runtime.block_on(starve_case(state));
        CHECK(result.has_value());
        CHECK(result && *result);
        CHECK(state.peer_started.load(std::memory_order_acquire));
        // The peer ran between two polls of the hog, so the hog observed it
        // before finishing its 2,000 acquisitions.
        auto metrics = runtime.metrics();
        CHECK(metrics.budget_yields > 0);
    }
    {
        mx::LocalRuntime runtime;
        auto result = runtime.block_on(cancellation_point_hog());
        CHECK(result && *result);
        auto metrics = runtime.metrics();
        CHECK(metrics.budget_yields > 0);
    }
    {
        mx::LocalRuntime runtime;
        auto result = runtime.block_on(unbounded_case());
        CHECK(result.has_value());
        CHECK(result && *result == 600LL * 599LL / 2LL);
        auto metrics = runtime.metrics();
        CHECK(metrics.budget_yields > 0);
        CHECK(metrics.tasks_completed == metrics.tasks_spawned);
    }
    return failures == 0;
}

template <typename Runtime>
bool run_work_stealing_checks() {
    BudgetState state;
    Runtime runtime{mx::WorkStealingOptions{.worker_threads = 2}};
    auto result = runtime.block_on(starve_case(state));
    CHECK(result.has_value());
    CHECK(result && *result);
    CHECK(state.peer_started.load(std::memory_order_acquire));
    auto metrics = runtime.metrics();
    CHECK(metrics.budget_yields > 0);
    return failures == 0;
}

} // namespace

int main() {
    CHECK(run_local_checks<mx::LocalRuntime>());
    CHECK(run_work_stealing_checks<mx::DefaultRuntime>());
    if (failures == 0) {
        std::puts("ALL BUDGET TESTS PASSED");
        return 0;
    }
    return 1;
}
