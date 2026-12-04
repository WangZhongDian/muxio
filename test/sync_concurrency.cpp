#include <muxio/muxio.hpp>

#include <array>
#include <atomic>
#include <concepts>
#include <coroutine>
#include <cstddef>
#include <cstdio>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>

namespace mx = muxio;

namespace {

constexpr int repetitions = 5;
constexpr int race_iterations = 100;
constexpr std::size_t wake_batch_size = 160; // Deliberately exceeds two 64-node batches.
bool external_event_producer = false; // Set before starting each runtime, never by workers.

#define REQUIRE(condition)                                                     \
    do {                                                                       \
        if (!(condition)) {                                                    \
            std::fprintf(stderr, "FAIL %s:%d: %s\n",                           \
                         __FILE__, __LINE__, #condition);                       \
            co_return false;                                                   \
        }                                                                      \
    } while (false)

bool is_error(const mx::error_code& error, std::errc expected) noexcept {
    return error == std::make_error_code(expected);
}

// Observe the PUBLIC awaiter protocol, not the instant before co_await. When
// registered is set, await_suspend has finished enqueueing (or acquiring).
// Save external pointers before delegating: another worker can resume/destroy
// the awaiting frame as soon as the underlying await_suspend publishes it.
// A gap hook deliberately exercises notification between ready and registration.
template <mx::Awaiter A>
struct ObservedWait {
    A& inner;
    mx::sync::Event* registered = nullptr;
    void (*gap)(void*) noexcept = nullptr;
    void* gap_context = nullptr;

    bool await_ready() noexcept {
        const bool ready = inner.await_ready();
        if (ready && registered != nullptr) {
            registered->set();
        }
        return ready;
    }

    template <mx::PromiseWithWaker P>
    bool await_suspend(std::coroutine_handle<P> handle) noexcept {
        auto* const signal = registered;
        if (gap != nullptr) {
            gap(gap_context);
        }
        const bool suspended = inner.await_suspend(handle);
        if (signal != nullptr) {
            signal->set();
        }
        return suspended;
    }

    auto await_resume() noexcept { return inner.await_resume(); }
};

template <std::size_t N>
    requires (N > 0)
mx::task<mx::status<mx::error_code>> join_all(std::array<mx::JoinHandle<mx::status<mx::error_code>>, N>& tasks) {
    mx::error_code first_error;
    for (auto& task : tasks) {
        auto result = co_await task;
        if (!result && !first_error) {
            first_error = result.error();
        }
    }
    if (first_error) {
        co_return mx::fail(first_error);
    }
    co_return {};
}

struct MutexState {
    std::atomic<int> active{0};
    std::atomic<int> completed{0};
    std::atomic<bool> overlap{false};
};

mx::task<mx::status<mx::error_code>> mutex_contender(mx::sync::Mutex& mutex, MutexState& state,
                               mx::sync::Event& registered) {
    mx::sync::Mutex::Awaitable wait{mutex};
    ObservedWait observed{wait, &registered};
    auto&& _muxio_try_100 = co_await observed;
    if (!_muxio_try_100) co_return mx::fail(std::move(_muxio_try_100).error());
    mx::sync::MutexGuard guard{mutex};
    if (state.active.fetch_add(1) != 0) {
        state.overlap.store(true);
    }
    auto&& _muxio_try_105 = co_await mx::yield_now();
    if (!_muxio_try_105) co_return mx::fail(std::move(_muxio_try_105).error());
    if (state.active.load() != 1) {
        state.overlap.store(true);
    }
    state.active.fetch_sub(1);
    state.completed.fetch_add(1);
    co_return {};
}

mx::task<mx::expected<bool, mx::error_code>> mutex_exclusion() {
    mx::sync::Mutex mutex;
    MutexState state;
    auto held = mutex.try_lock();
    auto&& _muxio_try_118 = held;
    if (!_muxio_try_118) co_return mx::fail(std::move(_muxio_try_118).error());
    std::array<mx::JoinHandle<mx::status<mx::error_code>>, 16> tasks;
    std::array<mx::sync::Event, 16> registered;
    for (std::size_t i = 0; i < tasks.size(); ++i) {
        auto admission = mx::spawn(mutex_contender(mutex, state, registered[i]));
        if (!admission) {
            for (auto& accepted : tasks) {
                if (accepted.valid()) accepted.cancel();
            }
            for (auto& accepted : tasks) {
                if (accepted.valid()) (void)co_await accepted;
            }
            co_return mx::fail(admission.error());
        }
        tasks[i] = std::move(*admission);
        auto&& _muxio_try_125 = co_await registered[i].wait();
        if (!_muxio_try_125) co_return mx::fail(std::move(_muxio_try_125).error());
    }
    auto unavailable = mutex.try_lock();
    const bool held_excludes = !unavailable &&
        is_error(unavailable.error(), std::errc::resource_unavailable_try_again);
    held->unlock();
    auto&& _muxio_try_131 = co_await join_all(tasks);
    if (!_muxio_try_131) co_return mx::fail(std::move(_muxio_try_131).error());
    REQUIRE(held_excludes && !state.overlap.load());
    REQUIRE(state.active.load() == 0 && state.completed.load() == 16);
    auto final_guard = mutex.try_lock();
    auto&& _muxio_try_135 = final_guard;
    if (!_muxio_try_135) co_return mx::fail(std::move(_muxio_try_135).error());
    auto moved = std::move(*final_guard);
    REQUIRE(!final_guard->owns_lock() && moved.owns_lock());
    moved.unlock();
    moved.unlock(); // Explicit unlock is idempotent.
    auto reacquired = co_await mutex.lock();
    auto&& _muxio_try_141 = reacquired;
    if (!_muxio_try_141) co_return mx::fail(std::move(_muxio_try_141).error());
    co_return reacquired->owns_lock();
}

mx::task<mx::status<mx::error_code>> mutex_record_waiter(mx::sync::Mutex& mutex,
                                   mx::sync::Event& registered,
                                   std::array<int, 8>& order,
                                   std::atomic<int>& next, int id) {
    mx::sync::Mutex::Awaitable wait{mutex};
    ObservedWait observed{wait, &registered};
    auto&& _muxio_try_151 = co_await observed;
    if (!_muxio_try_151) co_return mx::fail(std::move(_muxio_try_151).error());
    mx::sync::MutexGuard guard{mutex};
    order[static_cast<std::size_t>(next.fetch_add(1))] = id;
    auto&& _muxio_try_154 = co_await mx::yield_now();
    if (!_muxio_try_154) co_return mx::fail(std::move(_muxio_try_154).error());
    co_return {};
}

mx::task<mx::expected<bool, mx::error_code>> mutex_fifo_no_lost_wait() {
    mx::sync::Mutex mutex;
    auto held = mutex.try_lock();
    auto&& _muxio_try_161 = held;
    if (!_muxio_try_161) co_return mx::fail(std::move(_muxio_try_161).error());
    std::array<int, 8> order{};
    std::atomic<int> next{0};
    std::array<mx::sync::Event, 8> registered;
    std::array<mx::JoinHandle<mx::status<mx::error_code>>, 8> tasks;
    for (std::size_t i = 0; i < tasks.size(); ++i) {
        auto admission = mx::spawn(mutex_record_waiter(
            mutex, registered[i], order, next, static_cast<int>(i)));
        if (!admission) {
            for (auto& accepted : tasks) {
                if (accepted.valid()) accepted.cancel();
            }
            for (auto& accepted : tasks) {
                if (accepted.valid()) (void)co_await accepted;
            }
            co_return mx::fail(admission.error());
        }
        tasks[i] = std::move(*admission);
        // The holder prevents acquisition; this signal proves FIFO enqueue,
        // unlike a signal before calling lock() or relying on spawn order.
        auto&& _muxio_try_173 = co_await registered[i].wait();
        if (!_muxio_try_173) co_return mx::fail(std::move(_muxio_try_173).error());
    }
    held->unlock();
    auto&& _muxio_try_176 = co_await join_all(tasks);
    if (!_muxio_try_176) co_return mx::fail(std::move(_muxio_try_176).error());
    REQUIRE(next.load() == static_cast<int>(tasks.size()));
    for (std::size_t i = 0; i < order.size(); ++i) {
        REQUIRE(order[i] == static_cast<int>(i));
    }
    co_return true;
}

mx::task<mx::status<mx::error_code>> mutex_cancel_waiter(mx::sync::Mutex& mutex,
                                   mx::sync::Event& registered,
                                   std::atomic<int>& acquired) {
    mx::sync::Mutex::Awaitable wait{mutex};
    ObservedWait observed{wait, &registered};
    auto&& _muxio_try_189 = co_await observed;
    if (!_muxio_try_189) co_return mx::fail(std::move(_muxio_try_189).error());
    mx::sync::MutexGuard guard{mutex};
    acquired.fetch_add(1);
    co_return {};
}

mx::task<mx::expected<bool, mx::error_code>> mutex_cancel_no_lost_wait() {
    int cancellation_wins = 0;
    int completion_wins = 0;
    for (int iteration = 0; iteration < race_iterations; ++iteration) {
        mx::sync::Mutex mutex;
        mx::sync::Event cancelled_registered;
        mx::sync::Event survivor_registered;
        std::atomic<int> candidate_acquired{0};
        std::atomic<int> survivor_acquired{0};
        auto held = mutex.try_lock();
        auto&& _muxio_try_205 = held;
        if (!_muxio_try_205) co_return mx::fail(std::move(_muxio_try_205).error());
        auto candidate_admission = mx::spawn(mutex_cancel_waiter(
            mutex, cancelled_registered, candidate_acquired));
        if (!candidate_admission) co_return mx::fail(candidate_admission.error());
        auto candidate = std::move(*candidate_admission);
        auto&& _muxio_try_210 = co_await cancelled_registered.wait();
        if (!_muxio_try_210) co_return mx::fail(std::move(_muxio_try_210).error());
        auto survivor_admission = mx::spawn(mutex_cancel_waiter(
            mutex, survivor_registered, survivor_acquired));
        if (!survivor_admission) {
            if (candidate.valid()) candidate.cancel();
            if (candidate.valid()) (void)co_await candidate;
            co_return mx::fail(survivor_admission.error());
        }
        auto survivor = std::move(*survivor_admission);
        auto&& _muxio_try_215 = co_await survivor_registered.wait();
        if (!_muxio_try_215) co_return mx::fail(std::move(_muxio_try_215).error());
        mx::status<mx::error_code> cancelled_result;
        if (iteration % 2 == 0) {
            candidate.cancel();
            cancelled_result = co_await candidate;
            // Cancellation has finished before the owner hands off ownership.
            held->unlock();
        } else {
            held->unlock();
            candidate.cancel(); // Race a granted waiter/completing owner.
            cancelled_result = co_await candidate;
        }
        auto&& _muxio_try_227 = co_await survivor;
        if (!_muxio_try_227) co_return mx::fail(std::move(_muxio_try_227).error());
        const bool cancelled = !cancelled_result &&
            is_error(cancelled_result.error(), std::errc::operation_canceled);
        REQUIRE(cancelled_result.has_value() || cancelled);
        cancellation_wins += cancelled;
        completion_wins += cancelled_result.has_value();
        REQUIRE(survivor_acquired.load() == 1);
        REQUIRE(candidate_acquired.load() >= 0 && candidate_acquired.load() <= 1);
        if (iteration % 2 == 0) {
            REQUIRE(cancelled && candidate_acquired.load() == 0);
        }
        if (cancelled_result) {
            REQUIRE(candidate_acquired.load() == 1);
        }
        // Join waits for cooperative error propagation and guard unwinding.
        auto final_guard = mutex.try_lock();
        auto&& _muxio_try_243 = final_guard;
        if (!_muxio_try_243) co_return mx::fail(std::move(_muxio_try_243).error());
        REQUIRE(final_guard->owns_lock());
    }
    std::fprintf(stderr, "EVIDENCE mutex races=%d cancelled=%d completed=%d\n",
                 race_iterations, cancellation_wins, completion_wins);
    co_return true;
}

mx::task<mx::status<mx::error_code>> mutex_counter_worker(mx::sync::Mutex& mutex,
                                    std::atomic<int>& counter) {
    for (int i = 0; i < 100; ++i) {
        auto acquired = co_await mutex.lock();
        auto&& _muxio_try_255 = acquired;
        if (!_muxio_try_255) co_return mx::fail(std::move(_muxio_try_255).error());
        auto guard = std::move(*acquired);
        const int previous = counter.load(std::memory_order_relaxed);
        auto&& _muxio_try_258 = co_await mx::yield_now();
        if (!_muxio_try_258) co_return mx::fail(std::move(_muxio_try_258).error());
        // Atomic storage makes a broken lock a failed count, not test-code UB.
        counter.store(previous + 1, std::memory_order_relaxed);
    }
    co_return {};
}

mx::task<mx::expected<bool, mx::error_code>> mutex_no_lost_updates() {
    mx::sync::Mutex mutex;
    std::atomic<int> counter{0};
    std::array<mx::JoinHandle<mx::status<mx::error_code>>, 8> tasks;
    for (auto& task : tasks) {
        auto admission = mx::spawn(mutex_counter_worker(mutex, counter));
        if (!admission) {
            for (auto& accepted : tasks) {
                if (accepted.valid()) accepted.cancel();
            }
            for (auto& accepted : tasks) {
                if (accepted.valid()) (void)co_await accepted;
            }
            co_return mx::fail(admission.error());
        }
        task = std::move(*admission);
    }
    auto&& _muxio_try_274 = co_await join_all(tasks);
    if (!_muxio_try_274) co_return mx::fail(std::move(_muxio_try_274).error());
    REQUIRE(counter.load() == 800);
    co_return true;
}

struct SemaphoreState {
    std::atomic<int> active{0};
    std::atomic<int> maximum{0};
    std::atomic<int> completed{0};
    std::atomic<int> entered{0};
    mx::sync::Event two_entered;
    mx::sync::Event release;
};

mx::task<mx::status<mx::error_code>> semaphore_permit_worker(mx::sync::Semaphore& semaphore,
                                       SemaphoreState& state) {
    auto acquired = co_await semaphore.acquire();
    auto&& _muxio_try_291 = acquired;
    if (!_muxio_try_291) co_return mx::fail(std::move(_muxio_try_291).error());
    auto permit = std::move(*acquired);
    const int active = state.active.fetch_add(1) + 1;
    int maximum = state.maximum.load();
    while (maximum < active &&
           !state.maximum.compare_exchange_weak(maximum, active)) {
    }
    if (state.entered.fetch_add(1) + 1 == 2) {
        state.two_entered.set();
    }
    auto&& _muxio_try_301 = co_await state.release.wait();
    if (!_muxio_try_301) co_return mx::fail(std::move(_muxio_try_301).error());
    state.active.fetch_sub(1);
    state.completed.fetch_add(1);
    co_return {};
}

mx::task<mx::expected<bool, mx::error_code>> semaphore_permits_and_cancellation() {
    mx::sync::Semaphore semaphore{2};
    auto first = semaphore.try_acquire();
    auto&& _muxio_try_310 = first;
    if (!_muxio_try_310) co_return mx::fail(std::move(_muxio_try_310).error());
    auto second = semaphore.try_acquire();
    auto&& _muxio_try_312 = second;
    if (!_muxio_try_312) co_return mx::fail(std::move(_muxio_try_312).error());
    auto exhausted = semaphore.try_acquire();
    REQUIRE(!exhausted &&
        is_error(exhausted.error(), std::errc::resource_unavailable_try_again));
    REQUIRE(semaphore.available() == 0);
    mx::sync::Permit moved{std::move(*first)};
    REQUIRE(first->count() == 0 && moved.count() == 1);
    *second = std::move(moved); // Releases its old permit exactly once.
    REQUIRE(moved.count() == 0 && second->count() == 1);
    REQUIRE(semaphore.available() == 1);
    second->release();
    second->release();
    REQUIRE(semaphore.available() == 2);

    SemaphoreState state;
    std::array<mx::JoinHandle<mx::status<mx::error_code>>, 24> tasks;
    for (auto& task : tasks) {
        auto admission = mx::spawn(semaphore_permit_worker(semaphore, state));
        if (!admission) {
            for (auto& accepted : tasks) {
                if (accepted.valid()) accepted.cancel();
            }
            for (auto& accepted : tasks) {
                if (accepted.valid()) (void)co_await accepted;
            }
            co_return mx::fail(admission.error());
        }
        task = std::move(*admission);
    }
    auto&& _muxio_try_333 = co_await state.two_entered.wait();
    if (!_muxio_try_333) co_return mx::fail(std::move(_muxio_try_333).error());
    const bool permits_held = state.active.load() == 2 && semaphore.available() == 0;
    state.release.set();
    auto&& _muxio_try_336 = co_await join_all(tasks);
    if (!_muxio_try_336) co_return mx::fail(std::move(_muxio_try_336).error());
    REQUIRE(permits_held && state.maximum.load() == 2);
    REQUIRE(state.active.load() == 0 && state.completed.load() == 24);
    REQUIRE(semaphore.available() == 2);

    // Cancellation while a task OWNS a permit: Event::wait reports the request,
    // The explicit error return releases the permit through RAII before join.
    mx::sync::Event registered;
    mx::sync::Event owns_permit;
    mx::sync::Event never_release;
    std::atomic<int> acquired{0};
    auto owner_task = [&]() -> mx::task<mx::status<mx::error_code>> {
        mx::sync::Semaphore::Awaitable wait{semaphore};
        ObservedWait observed{wait, &registered};
        auto&& _muxio_try_350 = co_await observed;
        if (!_muxio_try_350) co_return mx::fail(std::move(_muxio_try_350).error());
        mx::sync::Permit permit{semaphore, 1};
        acquired.fetch_add(1);
        owns_permit.set();
        auto&& _muxio_try_354 = co_await never_release.wait();
        if (!_muxio_try_354) co_return mx::fail(std::move(_muxio_try_354).error());
        co_return {};
    };
    auto owner_admission = mx::spawn(owner_task());
    if (!owner_admission) co_return mx::fail(owner_admission.error());
    auto owner = std::move(*owner_admission);
    auto&& _muxio_try_360 = co_await owns_permit.wait();
    if (!_muxio_try_360) co_return mx::fail(std::move(_muxio_try_360).error());
    owner.cancel();
    auto stopped = co_await owner;
    REQUIRE(!stopped &&
            is_error(stopped.error(), std::errc::operation_canceled));
    REQUIRE(acquired.load() == 1 && semaphore.available() == 2);
    co_return true;
}

mx::task<mx::status<mx::error_code>> semaphore_registered_waiter(mx::sync::Semaphore& semaphore,
                                          mx::sync::Event& registered,
                                          std::atomic<int>& acquired) {
    mx::sync::Semaphore::Awaitable wait{semaphore};
    ObservedWait observed{wait, &registered};
    auto&& _muxio_try_374 = co_await observed;
    if (!_muxio_try_374) co_return mx::fail(std::move(_muxio_try_374).error());
    mx::sync::Permit permit{semaphore, 1};
    acquired.fetch_add(1);
    co_return {}; // Returns the one permit; successful acquire is not consumption.
}

mx::task<mx::expected<bool, mx::error_code>> semaphore_cancel_grant_race() {
    int cancellation_wins = 0;
    int completion_wins = 0;
    int acquired_before_cancel = 0;
    for (int iteration = 0; iteration < race_iterations; ++iteration) {
        mx::sync::Semaphore semaphore{0};
        mx::sync::Event candidate_registered;
        mx::sync::Event survivor_registered;
        std::atomic<int> candidate_acquired{0};
        std::atomic<int> survivor_acquired{0};
        auto candidate_admission = mx::spawn(semaphore_registered_waiter(
            semaphore, candidate_registered, candidate_acquired));
        if (!candidate_admission) co_return mx::fail(candidate_admission.error());
        auto candidate = std::move(*candidate_admission);
        auto&& _muxio_try_394 = co_await candidate_registered.wait();
        if (!_muxio_try_394) co_return mx::fail(std::move(_muxio_try_394).error());
        auto survivor_admission = mx::spawn(semaphore_registered_waiter(
            semaphore, survivor_registered, survivor_acquired));
        if (!survivor_admission) {
            if (candidate.valid()) candidate.cancel();
            if (candidate.valid()) (void)co_await candidate;
            co_return mx::fail(survivor_admission.error());
        }
        auto survivor = std::move(*survivor_admission);
        auto&& _muxio_try_399 = co_await survivor_registered.wait();
        if (!_muxio_try_399) co_return mx::fail(std::move(_muxio_try_399).error());
        mx::status<mx::error_code> candidate_result;
        if (iteration % 2 == 0) {
            candidate.cancel();
            candidate_result = co_await candidate;
            semaphore.release();
        } else {
            semaphore.release(); // Hand to the FIFO candidate before cancel.
            candidate.cancel();
            candidate_result = co_await candidate;
        }
        auto&& _muxio_try_410 = co_await survivor;
        if (!_muxio_try_410) co_return mx::fail(std::move(_muxio_try_410).error());
        const bool cancelled = !candidate_result &&
            is_error(candidate_result.error(), std::errc::operation_canceled);
        REQUIRE(candidate_result.has_value() || cancelled);
        cancellation_wins += cancelled;
        completion_wins += candidate_result.has_value();
        acquired_before_cancel += cancelled && candidate_acquired.load() == 1;
        REQUIRE(survivor_acquired.load() == 1);
        REQUIRE(candidate_acquired.load() >= 0 && candidate_acquired.load() <= 1);
        if (iteration % 2 == 0) {
            REQUIRE(cancelled && candidate_acquired.load() == 0);
        }
        if (candidate_result) {
            REQUIRE(candidate_acquired.load() == 1);
        }
        // Total acquisitions can be TWO when completion beats cancellation.
        // Conservation, not a fixed acquisition count, detects double refunds.
        REQUIRE(semaphore.available() == 1);
        auto permit = semaphore.try_acquire();
        auto&& _muxio_try_429 = permit;
        if (!_muxio_try_429) co_return mx::fail(std::move(_muxio_try_429).error());
        REQUIRE(permit->count() == 1 && semaphore.available() == 0);
        auto extra = semaphore.try_acquire();
        REQUIRE(!extra &&
            is_error(extra.error(), std::errc::resource_unavailable_try_again));
        permit->release();
        REQUIRE(semaphore.available() == 1);
    }
    std::fprintf(stderr,
        "EVIDENCE semaphore races=%d cancelled=%d completed=%d acquired_then_cancelled=%d\n",
        race_iterations, cancellation_wins, completion_wins, acquired_before_cancel);
    co_return true;
}

struct RwState {
    std::atomic<int> readers{0};
    std::atomic<int> writers{0};
    std::atomic<int> writes{0};
    std::atomic<bool> invalid{false};
};

mx::task<mx::status<mx::error_code>> rw_reader(mx::sync::RwLock& lock, RwState& state) {
    for (int iteration = 0; iteration < 32; ++iteration) {
        auto acquired = co_await lock.read_lock();
        auto&& _muxio_try_453 = acquired;
        if (!_muxio_try_453) co_return mx::fail(std::move(_muxio_try_453).error());
        auto guard = std::move(*acquired);
        state.readers.fetch_add(1);
        if (state.writers.load() != 0) {
            state.invalid.store(true);
        }
        auto&& _muxio_try_459 = co_await mx::yield_now();
        if (!_muxio_try_459) co_return mx::fail(std::move(_muxio_try_459).error());
        if (state.writers.load() != 0) {
            state.invalid.store(true);
        }
        state.readers.fetch_sub(1);
    }
    co_return {};
}

mx::task<mx::status<mx::error_code>> rw_writer(mx::sync::RwLock& lock, RwState& state) {
    for (int iteration = 0; iteration < 32; ++iteration) {
        auto acquired = co_await lock.write_lock();
        auto&& _muxio_try_471 = acquired;
        if (!_muxio_try_471) co_return mx::fail(std::move(_muxio_try_471).error());
        auto guard = std::move(*acquired);
        const int old_writers = state.writers.fetch_add(1);
        if (old_writers != 0 || state.readers.load() != 0) {
            state.invalid.store(true);
        }
        auto&& _muxio_try_477 = co_await mx::yield_now();
        if (!_muxio_try_477) co_return mx::fail(std::move(_muxio_try_477).error());
        if (state.readers.load() != 0 || state.writers.load() != 1) {
            state.invalid.store(true);
        }
        state.writes.fetch_add(1);
        state.writers.fetch_sub(1);
    }
    co_return {};
}

mx::task<mx::status<mx::error_code>> rw_overlapping_reader(mx::sync::RwLock& lock,
                                     mx::sync::Event& entered,
                                     mx::sync::Event& release) {
    auto acquired = co_await lock.read_lock();
    auto&& _muxio_try_491 = acquired;
    if (!_muxio_try_491) co_return mx::fail(std::move(_muxio_try_491).error());
    auto guard = std::move(*acquired);
    entered.set();
    auto&& _muxio_try_494 = co_await release.wait();
    if (!_muxio_try_494) co_return mx::fail(std::move(_muxio_try_494).error());
    co_return {};
}

struct ReaderBatch {
    std::atomic<std::size_t> attempting{0};
    std::atomic<std::size_t> entered{0};
    mx::sync::Event all_attempting;
    mx::sync::Event all_entered;
    mx::sync::Event release;
};

mx::task<mx::status<mx::error_code>> rw_batch_reader(mx::sync::RwLock& lock, ReaderBatch& batch) {
    // read_lock is entered by symmetric transfer, with no scheduler-yielding
    // suspension before its enqueue. At most four workers can be in that gap.
    // When all 160 arrive under a held writer, at least 156 are registered:
    // this forces the >64 wake path without asserting individual FIFO order.
    if (batch.attempting.fetch_add(1) + 1 == wake_batch_size) {
        batch.all_attempting.set();
    }
    auto acquired = co_await lock.read_lock();
    auto&& _muxio_try_515 = acquired;
    if (!_muxio_try_515) co_return mx::fail(std::move(_muxio_try_515).error());
    auto guard = std::move(*acquired);
    if (batch.entered.fetch_add(1) + 1 == wake_batch_size) {
        batch.all_entered.set();
    }
    auto&& _muxio_try_520 = co_await batch.release.wait();
    if (!_muxio_try_520) co_return mx::fail(std::move(_muxio_try_520).error());
    co_return {};
}

mx::task<mx::expected<bool, mx::error_code>> rwlock_read_write_exclusion() {
    mx::sync::RwLock lock;
    RwState state;
    std::array<mx::JoinHandle<mx::status<mx::error_code>>, 32> mixed;
    for (std::size_t i = 0; i < mixed.size(); ++i) {
        auto admission = i % 4 == 0 ? mx::spawn(rw_writer(lock, state))
                              : mx::spawn(rw_reader(lock, state));
        if (!admission) {
            for (auto& accepted : mixed) {
                if (accepted.valid()) accepted.cancel();
            }
            for (auto& accepted : mixed) {
                if (accepted.valid()) (void)co_await accepted;
            }
            co_return mx::fail(admission.error());
        }
        mixed[i] = std::move(*admission);
    }
    auto&& _muxio_try_534 = co_await join_all(mixed);
    if (!_muxio_try_534) co_return mx::fail(std::move(_muxio_try_534).error());
    REQUIRE(!state.invalid.load() && state.writes.load() == 8 * 32);
    REQUIRE(state.readers.load() == 0 && state.writers.load() == 0);

    // Preserve the two independent entered signals: neither reader waits for
    // a signal that only it could set, and both retain their read guards.
    mx::sync::Event first_entered;
    mx::sync::Event second_entered;
    mx::sync::Event release;
    auto first_admission = mx::spawn(rw_overlapping_reader(lock, first_entered, release));
    if (!first_admission) co_return mx::fail(first_admission.error());
    auto first = std::move(*first_admission);
    auto&& _muxio_try_546 = co_await first_entered.wait();
    if (!_muxio_try_546) co_return mx::fail(std::move(_muxio_try_546).error());
    auto second_admission = mx::spawn(rw_overlapping_reader(lock, second_entered, release));
    if (!second_admission) {
        if (first.valid()) first.cancel();
        if (first.valid()) (void)co_await first;
        co_return mx::fail(second_admission.error());
    }
    auto second = std::move(*second_admission);
    auto&& _muxio_try_550 = co_await second_entered.wait();
    if (!_muxio_try_550) co_return mx::fail(std::move(_muxio_try_550).error());
    auto blocked_writer = lock.try_write_lock();
    const bool readers_share = !blocked_writer &&
        is_error(blocked_writer.error(), std::errc::resource_unavailable_try_again);
    release.set();
    auto&& _muxio_try_555 = co_await first;
    if (!_muxio_try_555) co_return mx::fail(std::move(_muxio_try_555).error());
    auto&& _muxio_try_556 = co_await second;
    if (!_muxio_try_556) co_return mx::fail(std::move(_muxio_try_556).error());
    REQUIRE(readers_share);

    auto held_writer = co_await lock.write_lock();
    auto&& _muxio_try_560 = held_writer;
    if (!_muxio_try_560) co_return mx::fail(std::move(_muxio_try_560).error());
    ReaderBatch batch;
    std::array<mx::JoinHandle<mx::status<mx::error_code>>, wake_batch_size> readers;
    for (auto& task : readers) {
        auto admission = mx::spawn(rw_batch_reader(lock, batch));
        if (!admission) {
            for (auto& accepted : readers) {
                if (accepted.valid()) accepted.cancel();
            }
            for (auto& accepted : readers) {
                if (accepted.valid()) (void)co_await accepted;
            }
            co_return mx::fail(admission.error());
        }
        task = std::move(*admission);
    }
    auto&& _muxio_try_568 = co_await batch.all_attempting.wait();
    if (!_muxio_try_568) co_return mx::fail(std::move(_muxio_try_568).error());
    REQUIRE(batch.entered.load() == 0);
    held_writer->unlock();
    auto&& _muxio_try_571 = co_await batch.all_entered.wait();
    if (!_muxio_try_571) co_return mx::fail(std::move(_muxio_try_571).error());
    auto still_blocked = lock.try_write_lock();
    const bool all_share = !still_blocked &&
        is_error(still_blocked.error(), std::errc::resource_unavailable_try_again);
    batch.release.set();
    auto&& _muxio_try_576 = co_await join_all(readers);
    if (!_muxio_try_576) co_return mx::fail(std::move(_muxio_try_576).error());
    REQUIRE(all_share && batch.entered.load() == wake_batch_size);
    auto final_writer = lock.try_write_lock();
    auto&& _muxio_try_579 = final_writer;
    if (!_muxio_try_579) co_return mx::fail(std::move(_muxio_try_579).error());
    auto blocked_reader = lock.try_read_lock();
    REQUIRE(!blocked_reader &&
        is_error(blocked_reader.error(), std::errc::resource_unavailable_try_again));
    std::fprintf(stderr, "EVIDENCE rwlock mixed_sections=1024 reader_wake_batch=%zu\n",
                 wake_batch_size);
    co_return true;
}

mx::task<mx::status<mx::error_code>> rw_once_writer(mx::sync::RwLock& lock) {
    auto guard = co_await lock.write_lock();
    auto&& _muxio_try_590 = guard;
    if (!_muxio_try_590) co_return mx::fail(std::move(_muxio_try_590).error());
    co_return {};
}

mx::task<mx::expected<bool, mx::error_code>> rwlock_cancelled_writer_does_not_block_readers() {
    for (int iteration = 0; iteration < 64; ++iteration) {
        mx::sync::RwLock lock;
        auto held = co_await lock.read_lock();
        auto&& _muxio_try_598 = held;
        if (!_muxio_try_598) co_return mx::fail(std::move(_muxio_try_598).error());
        auto candidate_admission = mx::spawn(rw_once_writer(lock));
        if (!candidate_admission) co_return mx::fail(candidate_admission.error());
        auto candidate = std::move(*candidate_admission);
        // A queued writer excludes NEW readers, while the original reader
        // prevents acquisition. This public-state predicate proves enqueue.
        for (;;) {
            auto probe = lock.try_read_lock();
            if (!probe) {
                REQUIRE(is_error(probe.error(), std::errc::resource_unavailable_try_again));
                break;
            }
            probe->unlock();
            auto&& _muxio_try_611 = co_await mx::yield_now();
            if (!_muxio_try_611) co_return mx::fail(std::move(_muxio_try_611).error());
        }
        mx::sync::Event entered;
        mx::sync::Event release;
        auto reader_admission = mx::spawn(rw_overlapping_reader(lock, entered, release));
        if (!reader_admission) {
            if (candidate.valid()) candidate.cancel();
            if (candidate.valid()) (void)co_await candidate;
            co_return mx::fail(reader_admission.error());
        }
        auto reader = std::move(*reader_admission);
        candidate.cancel();
        auto cancelled = co_await candidate;
        REQUIRE(!cancelled &&
                is_error(cancelled.error(), std::errc::operation_canceled));
        // Last queued-writer cancellation must unblock readers EVEN while
        // the original reader still owns its guard.
        auto&& _muxio_try_624 = co_await entered.wait();
        if (!_muxio_try_624) co_return mx::fail(std::move(_muxio_try_624).error());
        release.set();
        auto&& _muxio_try_626 = co_await reader;
        if (!_muxio_try_626) co_return mx::fail(std::move(_muxio_try_626).error());
        held->unlock();
        auto final_writer = lock.try_write_lock();
        auto&& _muxio_try_629 = final_writer;
        if (!_muxio_try_629) co_return mx::fail(std::move(_muxio_try_629).error());
    }
    co_return true;
}

mx::task<mx::status<mx::error_code>> event_counter(mx::sync::Event& event,
                             mx::sync::Event& registered,
                             std::atomic<int>& count) {
    auto wait = event.wait();
    ObservedWait observed{wait, &registered};
    auto&& _muxio_try_639 = co_await observed;
    if (!_muxio_try_639) co_return mx::fail(std::move(_muxio_try_639).error());
    count.fetch_add(1);
    co_return {};
}

void event_pulse(void* context) noexcept {
    auto& event = *static_cast<mx::sync::Event*>(context);
    event.set();
    event.reset();
}

mx::task<mx::expected<bool, mx::error_code>> event_set_reset_and_cancel() {
    mx::sync::Event event;
    std::atomic<int> count{0};
    std::array<mx::sync::Event, wake_batch_size> registered;
    std::array<mx::JoinHandle<mx::status<mx::error_code>>, wake_batch_size> tasks;
    for (std::size_t i = 0; i < tasks.size(); ++i) {
        auto admission = mx::spawn(event_counter(event, registered[i], count));
        if (!admission) {
            for (auto& accepted : tasks) {
                if (accepted.valid()) accepted.cancel();
            }
            for (auto& accepted : tasks) {
                if (accepted.valid()) (void)co_await accepted;
            }
            co_return mx::fail(admission.error());
        }
        tasks[i] = std::move(*admission);
        auto&& _muxio_try_659 = co_await registered[i].wait();
        if (!_muxio_try_659) co_return mx::fail(std::move(_muxio_try_659).error());
    }
    // Cancel and join known registered waiters BEFORE broadcasting. The 144
    // survivors still require three wake batches; cancelled waits must have
    // been unlinked before set() takes its notification snapshot.
    for (std::size_t i = 0; i < tasks.size(); i += 10) {
        tasks[i].cancel();
        auto result = co_await tasks[i];
        REQUIRE(!result &&
                is_error(result.error(), std::errc::operation_canceled));
    }
    event.set();
    event.set(); // Repeated set cannot duplicate deliveries.
    event.reset(); // Previously selected waiters stay selected.
    for (std::size_t i = 0; i < tasks.size(); ++i) {
        if (i % 10 != 0) {
            auto&& _muxio_try_675 = co_await tasks[i];
            if (!_muxio_try_675) co_return mx::fail(std::move(_muxio_try_675).error());
        }
    }
    REQUIRE(count.load() == 144 && !event.is_set());

    mx::sync::Event reset_registered;
    auto after_reset_admission = mx::spawn(event_counter(event, reset_registered, count));
    if (!after_reset_admission) co_return mx::fail(after_reset_admission.error());
    auto after_reset = std::move(*after_reset_admission);
    auto&& _muxio_try_684 = co_await reset_registered.wait();
    if (!_muxio_try_684) co_return mx::fail(std::move(_muxio_try_684).error());
    REQUIRE(!after_reset.done() && count.load() == 144);
    event.set();
    auto&& _muxio_try_687 = co_await after_reset;
    if (!_muxio_try_687) co_return mx::fail(std::move(_muxio_try_687).error());
    auto&& _muxio_try_769 = co_await event.wait(); // Manual reset leaves it set.
    if (!_muxio_try_769) co_return mx::fail(std::move(_muxio_try_769).error());
    REQUIRE(count.load() == 145 && event.is_set());

    event.reset();
    auto gap_wait = event.wait();
    ObservedWait gap{gap_wait, nullptr, &event_pulse, &event};
    auto&& _muxio_try_694 = co_await gap;
    if (!_muxio_try_694) co_return mx::fail(std::move(_muxio_try_694).error());
    REQUIRE(!event.is_set()); // A set/reset pulse during registration was observed.

    int cancelled_count = 0;
    int completed_count = 0;
    for (int iteration = 0; iteration < 64; ++iteration) {
        mx::sync::Event raced;
        mx::sync::Event ready;
        std::atomic<int> delivered{0};
        auto waiter_admission = mx::spawn(event_counter(raced, ready, delivered));
        if (!waiter_admission) co_return mx::fail(waiter_admission.error());
        auto waiter = std::move(*waiter_admission);
        auto&& _muxio_try_706 = co_await ready.wait();
        if (!_muxio_try_706) co_return mx::fail(std::move(_muxio_try_706).error());
        raced.set();
        waiter.cancel();
        auto result = co_await waiter;
        const bool cancelled = !result &&
            is_error(result.error(), std::errc::operation_canceled);
        REQUIRE(result || cancelled);
        REQUIRE(delivered.load() >= 0 && delivered.load() <= 1);
        if (result) {
            REQUIRE(delivered.load() == 1);
        }
        cancelled_count += cancelled;
        completed_count += result.has_value();
    }

    if (external_event_producer) {
        mx::sync::Event external;
        std::atomic<int> external_count{0};
        std::array<mx::sync::Event, wake_batch_size> ready;
        std::array<mx::JoinHandle<mx::status<mx::error_code>>, wake_batch_size> waiting;
        for (std::size_t i = 0; i < waiting.size(); ++i) {
            auto admission = mx::spawn(event_counter(external, ready[i], external_count));
            if (!admission) {
                if (after_reset.valid()) after_reset.cancel();
                for (auto& accepted : tasks) {
                    if (accepted.valid()) accepted.cancel();
                }
                for (auto& accepted : waiting) {
                    if (accepted.valid()) accepted.cancel();
                }
                if (after_reset.valid()) (void)co_await after_reset;
                for (auto& accepted : tasks) {
                    if (accepted.valid()) (void)co_await accepted;
                }
                for (auto& accepted : waiting) {
                    if (accepted.valid()) (void)co_await accepted;
                }
                co_return mx::fail(admission.error());
            }
            waiting[i] = std::move(*admission);
            auto&& _muxio_try_730 = co_await ready[i].wait();
            if (!_muxio_try_730) co_return mx::fail(std::move(_muxio_try_730).error());
        }
        // Only WorkStealing is asked to accept cross-thread producer wakeups.
        // std::thread joined on every path preserves Event lifetime.
        std::thread producer{[&external]() noexcept { external.set(); }};
        auto&& _muxio_try_735 = co_await join_all(waiting);
        if (!_muxio_try_735) co_return mx::fail(std::move(_muxio_try_735).error());
        producer.join();
        REQUIRE(external_count.load() == static_cast<int>(wake_batch_size));
    }
    std::fprintf(stderr,
        "EVIDENCE event batch=%zu cancelled=16 set_cancel_races=64 race_cancelled=%d "
        "race_completed=%d external_batch=%zu\n",
        wake_batch_size, cancelled_count, completed_count,
        external_event_producer ? wake_batch_size : std::size_t{0});
    co_return true;
}

mx::task<mx::status<mx::error_code>> once_registered_waiter(mx::sync::OnceFlag& once,
                                     mx::sync::Event& registered) {
    mx::sync::OnceFlag::Awaitable wait{once};
    ObservedWait observed{wait, &registered};
    auto&& _muxio_try_751 = co_await observed;
    if (!_muxio_try_751) co_return mx::fail(std::move(_muxio_try_751).error());
    co_return {};
}

struct OnceGap {
    mx::sync::OnceFlag& once;
    bool reclaimed = false;
};

void once_abort_and_reclaim(void* context) noexcept {
    auto& state = *static_cast<OnceGap*>(context);
    state.once.abort();
    state.reclaimed = state.once.claim();
}

mx::task<mx::expected<bool, mx::error_code>> once_complete_abort_and_retry() {
    for (int iteration = 0; iteration < 32; ++iteration) {
        mx::sync::OnceFlag once;
        auto&& _muxio_try_857 = co_await once.wait(); // No running attempt: immediately ready.
        if (!_muxio_try_857) co_return mx::fail(std::move(_muxio_try_857).error());
        REQUIRE(once.claim() && !once.claim() && once.running());
        auto early_waiter_admission = mx::spawn(once.wait());
        if (!early_waiter_admission) co_return mx::fail(early_waiter_admission.error());
        auto early_waiter = std::move(*early_waiter_admission);
        once.abort(); // May precede ANY registration: do not claim again yet.
        auto&& _muxio_try_775 = co_await early_waiter;
        if (!_muxio_try_775) co_return mx::fail(std::move(_muxio_try_775).error());
        REQUIRE(!once.running() && !once.initialized());
        REQUIRE(once.claim());

        // Precisely put abort+retry BETWEEN await_ready and await_suspend.
        // A generation recheck must release the old-attempt wait even though
        // the retry is already running; it must not join the new attempt.
        OnceGap state{once};
        mx::sync::OnceFlag::Awaitable inner{once};
        ObservedWait gap{inner, nullptr, &once_abort_and_reclaim, &state};
        auto&& _muxio_try_785 = co_await gap;
        if (!_muxio_try_785) co_return mx::fail(std::move(_muxio_try_785).error());
        REQUIRE(state.reclaimed && once.running() && !once.initialized());

        mx::sync::Event cancelled_registered;
        auto cancelled_waiter_admission = mx::spawn(once_registered_waiter(once, cancelled_registered));
        if (!cancelled_waiter_admission) co_return mx::fail(cancelled_waiter_admission.error());
        auto cancelled_waiter = std::move(*cancelled_waiter_admission);
        auto&& _muxio_try_792 = co_await cancelled_registered.wait();
        if (!_muxio_try_792) co_return mx::fail(std::move(_muxio_try_792).error());
        cancelled_waiter.cancel();
        auto stopped = co_await cancelled_waiter;
        REQUIRE(!stopped &&
            is_error(stopped.error(), std::errc::operation_canceled));
        REQUIRE(once.running()); // Waiter cancellation must not abort the owner.

        mx::sync::Event abort_registered;
        auto abort_waiter_admission = mx::spawn(once_registered_waiter(once, abort_registered));
        if (!abort_waiter_admission) co_return mx::fail(abort_waiter_admission.error());
        auto abort_waiter = std::move(*abort_waiter_admission);
        auto&& _muxio_try_803 = co_await abort_registered.wait();
        if (!_muxio_try_803) co_return mx::fail(std::move(_muxio_try_803).error());
        once.abort();
        auto&& _muxio_try_805 = co_await abort_waiter;
        if (!_muxio_try_805) co_return mx::fail(std::move(_muxio_try_805).error());
        REQUIRE(!once.initialized() && !once.running() && once.claim());
        mx::sync::Event complete_registered;
        auto complete_waiter_admission = mx::spawn(once_registered_waiter(once, complete_registered));
        if (!complete_waiter_admission) co_return mx::fail(complete_waiter_admission.error());
        auto complete_waiter = std::move(*complete_waiter_admission);
        auto&& _muxio_try_811 = co_await complete_registered.wait();
        if (!_muxio_try_811) co_return mx::fail(std::move(_muxio_try_811).error());
        once.complete();
        auto&& _muxio_try_813 = co_await complete_waiter;
        if (!_muxio_try_813) co_return mx::fail(std::move(_muxio_try_813).error());
        auto&& _muxio_try_814 = co_await once.wait();
        if (!_muxio_try_814) co_return mx::fail(std::move(_muxio_try_814).error());
        REQUIRE(once.initialized() && !once.running() && !once.claim());
    }
    co_return true;
}

struct LazyState {
    std::atomic<int> calls{0};
    std::atomic<int> attempts{0};
    std::atomic<int> values{0};
    std::atomic<int*> address{nullptr};
    std::atomic<bool> invalid{false};
    mx::sync::Event started;
    mx::sync::Event all_attempting;
    mx::sync::Event release;
};

mx::task<int> lazy_value_factory(LazyState& state, int value) {
    state.calls.fetch_add(1);
    state.started.set();
    co_await state.release.wait();
    co_return value;
}

mx::task<mx::status<mx::error_code>> lazy_reader(mx::sync::Lazy<int>& lazy, LazyState& state) {
    if (state.attempts.fetch_add(1) + 1 == 32) {
        state.all_attempting.set();
    }
    // Non-coroutine closure returns the factory task; Lazy must own this
    // temporary closure across its lazy initial_suspend.
    auto result = co_await lazy.get_or_init([&state]() {
        return lazy_value_factory(state, 42);
    });
    auto&& _muxio_try_847 = result;
    if (!_muxio_try_847) co_return mx::fail(std::move(_muxio_try_847).error());
    int* const address = &result->get();
    int* expected = nullptr;
    if (!state.address.compare_exchange_strong(expected, address) && expected != address) {
        state.invalid.store(true);
    }
    if (*address != 42) {
        state.invalid.store(true);
    }
    state.values.fetch_add(1);
    co_return {};
}

mx::task<mx::expected<bool, mx::error_code>> lazy_single_initializer() {
    mx::sync::Lazy<int> lazy;
    LazyState state;
    auto initial = lazy.get();
    REQUIRE(!initial && is_error(initial.error(), std::errc::operation_in_progress));
    std::array<mx::JoinHandle<mx::status<mx::error_code>>, 32> tasks;
    for (auto& task : tasks) {
        auto admission = mx::spawn(lazy_reader(lazy, state));
        if (!admission) {
            for (auto& accepted : tasks) {
                if (accepted.valid()) accepted.cancel();
            }
            for (auto& accepted : tasks) {
                if (accepted.valid()) (void)co_await accepted;
            }
            co_return mx::fail(admission.error());
        }
        task = std::move(*admission);
    }
    auto&& _muxio_try_871 = co_await state.started.wait();
    if (!_muxio_try_871) co_return mx::fail(std::move(_muxio_try_871).error());
    auto&& _muxio_try_872 = co_await state.all_attempting.wait();
    if (!_muxio_try_872) co_return mx::fail(std::move(_muxio_try_872).error());
    const bool single_running = state.calls.load() == 1 &&
                               lazy.running() && !lazy.initialized();
    auto pending = lazy.get();
    const bool not_published = !pending &&
        is_error(pending.error(), std::errc::operation_in_progress);
    state.release.set();
    auto&& _muxio_try_879 = co_await join_all(tasks);
    if (!_muxio_try_879) co_return mx::fail(std::move(_muxio_try_879).error());
    REQUIRE(single_running && not_published && !state.invalid.load());
    REQUIRE(state.calls.load() == 1 && state.values.load() == 32);
    auto cached = lazy.get();
    auto&& _muxio_try_883 = cached;
    if (!_muxio_try_883) co_return mx::fail(std::move(_muxio_try_883).error());
    const auto& const_lazy = lazy;
    auto const_cached = const_lazy.get();
    auto&& _muxio_try_886 = const_cached;
    if (!_muxio_try_886) co_return mx::fail(std::move(_muxio_try_886).error());
    REQUIRE(&cached->get() == state.address.load());
    REQUIRE(&const_cached->get() == state.address.load() && cached->get() == 42);
    REQUIRE(lazy.initialized() && !lazy.running());
    auto again = co_await lazy.get_or_init([&state]() {
        return lazy_value_factory(state, -1);
    });
    auto&& _muxio_try_893 = again;
    if (!_muxio_try_893) co_return mx::fail(std::move(_muxio_try_893).error());
    REQUIRE(again->get() == 42 && state.calls.load() == 1);
    co_return true;
}

mx::task<mx::expected<int, mx::error_code>> fail_lazy_factory() {
    co_return mx::fail(std::errc::invalid_argument);
}

mx::task<int> immediate_lazy_factory(int value) {
    co_return value;
}

mx::task<mx::expected<bool, mx::error_code>> lazy_failure_retries() {
    mx::sync::Lazy<int> lazy;
    auto failed = co_await lazy.get_or_init([]() { return fail_lazy_factory(); });
    REQUIRE(!failed && is_error(failed.error(), std::errc::invalid_argument));
    REQUIRE(!lazy.initialized() && !lazy.running());
    auto empty = lazy.get();
    REQUIRE(!empty && is_error(empty.error(), std::errc::operation_in_progress));
    auto succeeded = co_await lazy.get_or_init([]() { return immediate_lazy_factory(7); });
    auto&& _muxio_try_914 = succeeded;
    if (!_muxio_try_914) co_return mx::fail(std::move(_muxio_try_914).error());
    REQUIRE(succeeded->get() == 7 && lazy.initialized());

    // Cooperative cancellation returns the factory's wait error and releases
    // the initialization claim while unwinding. Join waits for that cleanup;
    // cancel() alone is only a request, not evidence that cleanup has finished.
    for (int iteration = 0; iteration < 32; ++iteration) {
        mx::sync::Lazy<int> retry;
        LazyState state;
        auto initializer_admission = mx::spawn(retry.get_or_init([&state]() {
            return lazy_value_factory(state, -1);
        }));
        if (!initializer_admission) co_return mx::fail(initializer_admission.error());
        auto initializer = std::move(*initializer_admission);
        auto&& _muxio_try_928 = co_await state.started.wait();
        if (!_muxio_try_928) co_return mx::fail(std::move(_muxio_try_928).error());
        initializer.cancel();
        auto stopped = co_await initializer;
        REQUIRE(!stopped &&
            is_error(stopped.error(), std::errc::operation_canceled));
        REQUIRE(!retry.running() && !retry.initialized() && state.calls.load() == 1);
        auto recovered = co_await retry.get_or_init([]() {
            return immediate_lazy_factory(9);
        });
        auto&& _muxio_try_937 = recovered;
        if (!_muxio_try_937) co_return mx::fail(std::move(_muxio_try_937).error());
        REQUIRE(recovered->get() == 9 && retry.initialized() && !retry.running());
    }
    co_return true;
}

struct StickyCancelState {
    mx::sync::Mutex mutex;
    mx::sync::Semaphore semaphore{1};
    mx::sync::RwLock rwlock;
    mx::sync::Event ready_event;
    mx::sync::OnceFlag initialized_once;
    mx::sync::Lazy<int> cached;
    mx::sync::Mutex cleanup_mutex;
    mx::sync::Event cancellation_gate;
    mx::sync::Event cancellation_registered;
    mx::sync::Event cleanup_registered;
    mx::sync::Event cleanup_gate;
    mx::sync::Event cleanup_gate_registered;
    mx::sync::Event join_registered;
    std::atomic<int> rejections{0};
    std::atomic<int> unexpected_factory_calls{0};
    std::atomic<int> synchronous_cleanup{0};
    std::atomic<int> asynchronous_cleanup{0};
    std::atomic<bool> child_exited{false};
    std::atomic<bool> join_returned{false};
};

mx::task<mx::expected<bool, mx::error_code>> sticky_cancel_worker(StickyCancelState& state) {
    auto wait = state.cancellation_gate.wait();
    ObservedWait registered{wait, &state.cancellation_registered};
    auto interrupted = co_await registered;
    REQUIRE(!interrupted && is_error(interrupted.error(), std::errc::operation_canceled));

    // Handle, rather than propagate, the first cancellation. The request is
    // sticky: ready fast paths must not subsequently mint guards or return a
    // cached value. Each failed speculative acquisition must roll itself back.
    mx::sync::OnceFlag idle_once;
    for (int attempt = 0; attempt < 3; ++attempt) {
        auto checkpoint = co_await mx::cancellation_point();
        REQUIRE(!checkpoint && is_error(checkpoint.error(), std::errc::operation_canceled));
        auto mutex = co_await state.mutex.lock();
        REQUIRE(!mutex && is_error(mutex.error(), std::errc::operation_canceled));
        auto permit = co_await state.semaphore.acquire();
        REQUIRE(!permit && is_error(permit.error(), std::errc::operation_canceled));
        REQUIRE(state.semaphore.available() == 1);
        auto read = co_await state.rwlock.read_lock();
        REQUIRE(!read && is_error(read.error(), std::errc::operation_canceled));
        auto write = co_await state.rwlock.write_lock();
        REQUIRE(!write && is_error(write.error(), std::errc::operation_canceled));
        auto event = co_await state.ready_event.wait();
        REQUIRE(!event && is_error(event.error(), std::errc::operation_canceled));
        auto once = co_await state.initialized_once.wait();
        REQUIRE(!once && is_error(once.error(), std::errc::operation_canceled));
        auto idle = co_await idle_once.wait();
        REQUIRE(!idle && is_error(idle.error(), std::errc::operation_canceled));
        auto cached = co_await state.cached.get_or_init([&state]() {
            state.unexpected_factory_calls.fetch_add(1);
            return immediate_lazy_factory(-1);
        });
        REQUIRE(!cached && is_error(cached.error(), std::errc::operation_canceled));
        REQUIRE(state.unexpected_factory_calls.load() == 0);
        state.rejections.fetch_add(8);
    }

    {
        auto shield = co_await mx::cancellation_shield();
        auto&& _muxio_try_1004 = co_await mx::cancellation_point();
        if (!_muxio_try_1004) co_return mx::fail(std::move(_muxio_try_1004).error());
        // Synchronous cleanup APIs and RAII remain usable; those APIs have no
        // promise context and are not themselves cooperative cancellation points.
        {
            auto mutex = state.mutex.try_lock();
            auto&& _muxio_try_1009 = mutex;
            if (!_muxio_try_1009) co_return mx::fail(std::move(_muxio_try_1009).error());
            REQUIRE(mutex->owns_lock());
        }
        {
            auto permit = state.semaphore.try_acquire();
            auto&& _muxio_try_1014 = permit;
            if (!_muxio_try_1014) co_return mx::fail(std::move(_muxio_try_1014).error());
            REQUIRE(permit->count() == 1 && state.semaphore.available() == 0);
        }
        {
            auto read = state.rwlock.try_read_lock();
            auto&& _muxio_try_1019 = read;
            if (!_muxio_try_1019) co_return mx::fail(std::move(_muxio_try_1019).error());
            REQUIRE(read->owns_lock());
        }
        {
            auto write = state.rwlock.try_write_lock();
            auto&& _muxio_try_1024 = write;
            if (!_muxio_try_1024) co_return mx::fail(std::move(_muxio_try_1024).error());
            REQUIRE(write->owns_lock());
        }
        auto cached = state.cached.get();
        auto&& _muxio_try_1028 = cached;
        if (!_muxio_try_1028) co_return mx::fail(std::move(_muxio_try_1028).error());
        REQUIRE(cached->get() == 73 && state.ready_event.is_set());
        REQUIRE(state.initialized_once.initialized() && !idle_once.running());
        state.synchronous_cleanup.store(1);

        // The same ready asynchronous operations succeed while shielded, even
        // though cancellation remains pending in the task-local control.
        {
            auto mutex = co_await state.mutex.lock();
            auto&& _muxio_try_1037 = mutex;
            if (!_muxio_try_1037) co_return mx::fail(std::move(_muxio_try_1037).error());
            REQUIRE(mutex->owns_lock());
        }
        {
            auto permit = co_await state.semaphore.acquire();
            auto&& _muxio_try_1042 = permit;
            if (!_muxio_try_1042) co_return mx::fail(std::move(_muxio_try_1042).error());
            REQUIRE(permit->count() == 1);
        }
        {
            auto read = co_await state.rwlock.read_lock();
            auto&& _muxio_try_1047 = read;
            if (!_muxio_try_1047) co_return mx::fail(std::move(_muxio_try_1047).error());
            REQUIRE(read->owns_lock());
        }
        {
            auto write = co_await state.rwlock.write_lock();
            auto&& _muxio_try_1052 = write;
            if (!_muxio_try_1052) co_return mx::fail(std::move(_muxio_try_1052).error());
            REQUIRE(write->owns_lock());
        }
        auto&& _muxio_try_1055 = co_await state.ready_event.wait();
        if (!_muxio_try_1055) co_return mx::fail(std::move(_muxio_try_1055).error());
        auto&& _muxio_try_1056 = co_await state.initialized_once.wait();
        if (!_muxio_try_1056) co_return mx::fail(std::move(_muxio_try_1056).error());
        auto&& _muxio_try_1057 = co_await idle_once.wait();
        if (!_muxio_try_1057) co_return mx::fail(std::move(_muxio_try_1057).error());
        auto initialized = co_await state.cached.get_or_init([&state]() {
            state.unexpected_factory_calls.fetch_add(1);
            return immediate_lazy_factory(-1);
        });
        auto&& _muxio_try_1062 = initialized;
        if (!_muxio_try_1062) co_return mx::fail(std::move(_muxio_try_1062).error());
        REQUIRE(initialized->get() == 73 && state.unexpected_factory_calls.load() == 0);
        auto&& _muxio_try_1064 = co_await mx::yield_now();
        if (!_muxio_try_1064) co_return mx::fail(std::move(_muxio_try_1064).error());

        // Both cleanup waits really suspend. The coordinator holds the mutex
        // and leaves the gate unset until a JoinHandle waiter is registered.
        mx::sync::Mutex::Awaitable cleanup_lock{state.cleanup_mutex};
        ObservedWait cleanup_wait{cleanup_lock, &state.cleanup_registered};
        auto&& _muxio_try_1070 = co_await cleanup_wait;
        if (!_muxio_try_1070) co_return mx::fail(std::move(_muxio_try_1070).error());
        mx::sync::MutexGuard cleanup_guard{state.cleanup_mutex};
        auto gate = state.cleanup_gate.wait();
        ObservedWait cleanup_gate{gate, &state.cleanup_gate_registered};
        auto&& _muxio_try_1074 = co_await cleanup_gate;
        if (!_muxio_try_1074) co_return mx::fail(std::move(_muxio_try_1074).error());
        state.asynchronous_cleanup.store(1);
    }

    // Destroying the shield does not clear the sticky request. The task can
    // nevertheless handle it deliberately and return its actual success value.
    auto pending = co_await mx::cancellation_point();
    REQUIRE(!pending && is_error(pending.error(), std::errc::operation_canceled));
    auto still_cancelled = co_await state.ready_event.wait();
    REQUIRE(!still_cancelled &&
            is_error(still_cancelled.error(), std::errc::operation_canceled));
    state.child_exited.store(true);
    co_return true;
}

mx::task<mx::status<mx::error_code>> observe_cleanup_join(mx::JoinHandle<mx::expected<bool, mx::error_code>>& child,
                                    StickyCancelState& state) {
    auto join = child.operator co_await();
    ObservedWait observed{join, &state.join_registered};
    auto result = co_await observed;
    state.join_returned.store(true); // Record even an incorrectly early error.
    auto&& _muxio_try_1095 = result;
    if (!_muxio_try_1095) co_return mx::fail(std::move(_muxio_try_1095).error());
    if (!*result) {
        co_return mx::fail(std::errc::state_not_recoverable);
    }
    co_return {};
}

mx::task<mx::expected<bool, mx::error_code>> sticky_cancel_sync_cleanup() {
    StickyCancelState state;
    state.ready_event.set();
    REQUIRE(state.initialized_once.claim());
    state.initialized_once.complete();
    auto initialized = co_await state.cached.get_or_init([]() {
        return immediate_lazy_factory(73);
    });
    auto&& _muxio_try_1110 = initialized;
    if (!_muxio_try_1110) co_return mx::fail(std::move(_muxio_try_1110).error());
    auto cleanup_holder = state.cleanup_mutex.try_lock();
    auto&& _muxio_try_1112 = cleanup_holder;
    if (!_muxio_try_1112) co_return mx::fail(std::move(_muxio_try_1112).error());

    auto child_admission = mx::spawn(sticky_cancel_worker(state));
    if (!child_admission) co_return mx::fail(child_admission.error());
    auto child = std::move(*child_admission);
    auto&& _muxio_try_1117 = co_await state.cancellation_registered.wait();
    if (!_muxio_try_1117) co_return mx::fail(std::move(_muxio_try_1117).error());
    child.cancel();
    auto&& _muxio_try_1119 = co_await state.cleanup_registered.wait();
    if (!_muxio_try_1119) co_return mx::fail(std::move(_muxio_try_1119).error());
    REQUIRE(state.rejections.load() == 24 && state.synchronous_cleanup.load() == 1);
    REQUIRE(state.asynchronous_cleanup.load() == 0 && !state.child_exited.load());
    child.cancel(); // Repeated cancellation cannot interrupt shielded cleanup.
    auto joining_admission = mx::spawn(observe_cleanup_join(child, state));
    if (!joining_admission) {
        cleanup_holder->unlock();
        state.cleanup_gate.set();
        if (child.valid()) child.cancel();
        if (child.valid()) (void)co_await child;
        co_return mx::fail(joining_admission.error());
    }
    auto joining = std::move(*joining_admission);
    auto&& _muxio_try_1126 = co_await state.join_registered.wait();
    if (!_muxio_try_1126) co_return mx::fail(std::move(_muxio_try_1126).error());
    REQUIRE(!state.join_returned.load());

    cleanup_holder->unlock();
    auto&& _muxio_try_1130 = co_await state.cleanup_gate_registered.wait();
    if (!_muxio_try_1130) co_return mx::fail(std::move(_muxio_try_1130).error());
    REQUIRE(state.asynchronous_cleanup.load() == 0 && !state.join_returned.load());
    state.cleanup_gate.set();
    auto&& _muxio_try_1133 = co_await joining;
    if (!_muxio_try_1133) co_return mx::fail(std::move(_muxio_try_1133).error());
    REQUIRE(state.join_returned.load() && state.child_exited.load());
    REQUIRE(state.asynchronous_cleanup.load() == 1 && state.semaphore.available() == 1);
    REQUIRE(state.unexpected_factory_calls.load() == 0);
    auto mutex = state.mutex.try_lock();
    auto&& _muxio_try_1138 = mutex;
    if (!_muxio_try_1138) co_return mx::fail(std::move(_muxio_try_1138).error());
    auto writer = state.rwlock.try_write_lock();
    auto&& _muxio_try_1140 = writer;
    if (!_muxio_try_1140) co_return mx::fail(std::move(_muxio_try_1140).error());
    auto cleanup = state.cleanup_mutex.try_lock();
    auto&& _muxio_try_1142 = cleanup;
    if (!_muxio_try_1142) co_return mx::fail(std::move(_muxio_try_1142).error());
    std::fprintf(stderr,
        "EVIDENCE sticky_cancel ready_rejections=24 sync_cleanup=1 async_cleanup=1 join_waited=1\n");
    co_return true;
}

using CaseFunction = mx::task<mx::expected<bool, mx::error_code>> (*)();
struct TestCase {
    std::string_view name;
    CaseFunction run;
};

constexpr std::array cases{
    TestCase{"mutex_exclusion", &mutex_exclusion},
    TestCase{"mutex_cancel_no_lost_wait", &mutex_cancel_no_lost_wait},
    TestCase{"mutex_fifo_no_lost_wait", &mutex_fifo_no_lost_wait},
    TestCase{"mutex_no_lost_updates", &mutex_no_lost_updates},
    TestCase{"semaphore_permits_and_cancellation", &semaphore_permits_and_cancellation},
    TestCase{"semaphore_cancel_grant_race", &semaphore_cancel_grant_race},
    TestCase{"rwlock_read_write_exclusion", &rwlock_read_write_exclusion},
    TestCase{"rwlock_cancelled_writer_does_not_block_readers", &rwlock_cancelled_writer_does_not_block_readers},
    TestCase{"event_set_reset_and_cancel", &event_set_reset_and_cancel},
    TestCase{"once_complete_abort_and_retry", &once_complete_abort_and_retry},
    TestCase{"lazy_single_initializer", &lazy_single_initializer},
    TestCase{"lazy_failure_retries", &lazy_failure_retries},
    TestCase{"sticky_cancel_sync_cleanup", &sticky_cancel_sync_cleanup},
};

template <mx::Scheduler S>
bool run_case(std::size_t workers, std::string_view scheduler, const TestCase& test) {
    for (int iteration = 0; iteration < repetitions; ++iteration) {
        std::fprintf(stderr, "BEGIN scheduler=%.*s case=%.*s repeat=%d/%d\n",
            static_cast<int>(scheduler.size()), scheduler.data(),
            static_cast<int>(test.name.size()), test.name.data(), iteration + 1, repetitions);
        auto result = [&]() {
            if constexpr (std::same_as<S, mx::LocalScheduler>) {
                mx::LocalRuntime runtime;
                return runtime.block_on(test.run());
            } else {
                mx::Runtime<S> runtime{mx::WorkStealingOptions{.worker_threads = workers}};
                return runtime.block_on(test.run());
            }
        }();
        if (!result || !*result) {
            if (!result) {
                std::fprintf(stderr, "ERROR category=%s code=%d message=%s\n",
                    result.error().category().name(), result.error().value(),
                    result.error().message().c_str());
            }
            std::fprintf(stderr, "RESULT scheduler=%.*s case=%.*s status=FAIL repeat=%d\n",
                static_cast<int>(scheduler.size()), scheduler.data(),
                static_cast<int>(test.name.size()), test.name.data(), iteration + 1);
            return false;
        }
        std::fprintf(stderr, "END scheduler=%.*s case=%.*s repeat=%d status=PASS\n",
            static_cast<int>(scheduler.size()), scheduler.data(),
            static_cast<int>(test.name.size()), test.name.data(), iteration + 1);
    }
    std::printf("RESULT scheduler=%.*s case=%.*s status=PASS repeats=%d\n",
        static_cast<int>(scheduler.size()), scheduler.data(),
        static_cast<int>(test.name.size()), test.name.data(), repetitions);
    std::fflush(stdout);
    return true;
}

void usage(const char* program) {
    std::fprintf(stderr, "Usage: %s [--scheduler=local|1|4|all] [--case=name|all]\n", program);
    for (const auto& test : cases) {
        std::fprintf(stderr, "  %.*s\n", static_cast<int>(test.name.size()), test.name.data());
    }
}

} // namespace

int main(int argc, char** argv) {
    std::string_view selected_scheduler = "all";
    std::string_view selected_case = "all";
    for (int i = 1; i < argc; ++i) {
        const std::string_view arg{argv[i]};
        if (arg.starts_with("--scheduler=")) {
            selected_scheduler = arg.substr(std::string_view{"--scheduler="}.size());
        } else if (arg.starts_with("--case=")) {
            selected_case = arg.substr(std::string_view{"--case="}.size());
        } else if (arg == "--help") {
            usage(argv[0]);
            return 0;
        } else {
            usage(argv[0]);
            return 2;
        }
    }
    bool known_case = selected_case == "all";
    for (const auto& test : cases) {
        known_case = known_case || selected_case == test.name;
    }
    if (!known_case || (selected_scheduler != "all" && selected_scheduler != "local" &&
                       selected_scheduler != "1" && selected_scheduler != "4")) {
        usage(argv[0]);
        return 2;
    }

    int failed = 0;
    int executed = 0;
    constexpr std::array schedulers{
        std::string_view{"local"}, std::string_view{"1"}, std::string_view{"4"}};
    for (const auto scheduler : schedulers) {
        if (selected_scheduler != "all" && selected_scheduler != scheduler) {
            continue;
        }
        external_event_producer = scheduler != "local";
        for (const auto& test : cases) {
            if (selected_case != "all" && selected_case != test.name) {
                continue;
            }
            ++executed;
            const bool passed = scheduler == "local"
                ? run_case<mx::LocalScheduler>(0, scheduler, test)
                : run_case<mx::WorkStealingScheduler>(scheduler == "1" ? 1 : 4, scheduler, test);
            failed += !passed;
        }
    }
    std::printf("SUMMARY cases=%d failed=%d repeats=%d\n", executed, failed, repetitions);
    return failed == 0 ? 0 : 1;
}
