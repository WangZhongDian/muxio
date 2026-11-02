#include <muxio/muxio.hpp>

#include <chrono>
#include <cstdio>
#include <string>
#include <system_error>
#include <vector>

using namespace std::chrono_literals;
namespace mx = muxio;

static int g_fail = 0;
#define CHECK(cond)                                                          \
    do {                                                                     \
        if (!(cond)) {                                                       \
            std::printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);      \
            ++g_fail;                                                        \
        }                                                                    \
    } while (0)

static mx::task<mx::status<mx::error_code>> mutex_worker(mx::sync::Mutex& mutex, int& value,
                                          std::vector<int>& order, int id) {
    auto acquired = co_await mutex.lock();
    MUXIO_CO_TRY(acquired);
    auto guard = std::move(*acquired);
    value = value * 10 + id;
    order.push_back(id);
    MUXIO_CO_TRY(co_await mx::sleep_for(1ms));
    co_return {};
}

static mx::task<mx::expected<bool, mx::error_code>> mutex_fifo_and_exclusion() {
    mx::sync::Mutex mutex;
    std::printf("before initial lock\n");
    auto first_result = co_await mutex.lock();
    MUXIO_CO_TRY(first_result);
    std::printf("after initial lock %d\n", first_result.has_value());
    auto first = std::move(*first_result);
    int value = 0;
    std::vector<int> order;
    auto a_result = mx::spawn(mutex_worker(mutex, value, order, 1));
    auto b_result = mx::spawn(mutex_worker(mutex, value, order, 2));
    auto c_result = mx::spawn(mutex_worker(mutex, value, order, 3));
    MUXIO_CO_TRY(a_result);
    MUXIO_CO_TRY(b_result);
    MUXIO_CO_TRY(c_result);
    auto a = std::move(*a_result);
    auto b = std::move(*b_result);
    auto c = std::move(*c_result);
    std::printf("before release\n");
    MUXIO_CO_TRY(co_await mx::sleep_for(1ms));
    std::printf("release\n");
    first.unlock();
    std::printf("released\n");
    while (!a.done() || !b.done() || !c.done()) {
        MUXIO_CO_TRY(co_await mx::sleep_for(1ms));
    }
    auto uncontended_result = co_await mutex.lock();
    MUXIO_CO_TRY(uncontended_result);
    auto uncontended = std::move(*uncontended_result);
    co_return value == 123 && order == std::vector<int>{1, 2, 3} &&
             uncontended.owns_lock();
}

static mx::task<mx::expected<bool, mx::error_code>> cancelled_mutex_waiter_is_unlinked() {
    mx::sync::Mutex mutex;
    auto held_result = co_await mutex.lock();
    MUXIO_CO_TRY(held_result);
    auto held = std::move(*held_result);
    auto cancelled_result = mx::spawn(mutex.lock());
    auto next_result = mx::spawn(mutex.lock());
    MUXIO_CO_TRY(cancelled_result);
    MUXIO_CO_TRY(next_result);
    auto cancelled = std::move(*cancelled_result);
    auto next = std::move(*next_result);
    MUXIO_CO_TRY(co_await mx::sleep_for(1ms));
    cancelled.cancel();
    held.unlock();
    auto cancelled_join = co_await cancelled;
    if (cancelled_join || cancelled_join.error() != std::make_error_code(std::errc::operation_canceled)) {
        co_return mx::fail(std::errc::state_not_recoverable);
    }
    auto next_join = co_await next;
    MUXIO_CO_TRY(next_join);
    if (next_join->has_value()) {
        auto next_guard = std::move(**next_join);
        next_guard.unlock();
    }
    auto acquired = co_await mutex.lock();
    MUXIO_CO_TRY(acquired);
    co_return acquired->owns_lock();
}

static mx::task<mx::status<mx::error_code>> semaphore_worker(mx::sync::Semaphore& semaphore, int& active,
                                              int& maximum) {
    auto permit = co_await semaphore.acquire();
    MUXIO_CO_TRY(permit);
    ++active;
    if (active > maximum) {
        maximum = active;
    }
    MUXIO_CO_TRY(co_await mx::sleep_for(2ms));
    --active;
    co_return {};
}

static mx::task<mx::expected<bool, mx::error_code>> semaphore_limits_concurrency() {
    mx::sync::Semaphore semaphore{2};
    int active = 0;
    int maximum = 0;
    auto a_result = mx::spawn(semaphore_worker(semaphore, active, maximum));
    auto b_result = mx::spawn(semaphore_worker(semaphore, active, maximum));
    auto c_result = mx::spawn(semaphore_worker(semaphore, active, maximum));
    auto d_result = mx::spawn(semaphore_worker(semaphore, active, maximum));
    MUXIO_CO_TRY(a_result);
    MUXIO_CO_TRY(b_result);
    MUXIO_CO_TRY(c_result);
    MUXIO_CO_TRY(d_result);
    auto a = std::move(*a_result);
    auto b = std::move(*b_result);
    auto c = std::move(*c_result);
    auto d = std::move(*d_result);
    while (!a.done() || !b.done() || !c.done() || !d.done()) {
        MUXIO_CO_TRY(co_await mx::sleep_for(1ms));
    }
    auto p1 = co_await semaphore.acquire();
    auto p2 = co_await semaphore.acquire();
    p1 = std::move(p2);
    co_return maximum == 2 && active == 0 && semaphore.available() == 1;
}

static mx::task<mx::status<mx::error_code>> event_waiter(mx::sync::Event& event, int& count) {
    MUXIO_CO_TRY(co_await event.wait());
    ++count;
    co_return {};
}

static mx::task<mx::expected<bool, mx::error_code>> event_manual_reset() {
    mx::sync::Event event;
    MUXIO_CO_TRY(co_await event.wait());
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> event_broadcast_and_reset() {
    mx::sync::Event event;
    int count = 0;
    auto a_result = mx::spawn(event_waiter(event, count));
    auto b_result = mx::spawn(event_waiter(event, count));
    MUXIO_CO_TRY(a_result);
    MUXIO_CO_TRY(b_result);
    auto a = std::move(*a_result);
    auto b = std::move(*b_result);
    MUXIO_CO_TRY(co_await mx::sleep_for(1ms));
    event.set();
    while (!a.done() || !b.done()) {
        MUXIO_CO_TRY(co_await mx::sleep_for(1ms));
    }
    MUXIO_CO_TRY(co_await event.wait());
    event.reset();
    auto cancelled_result = mx::spawn(event_waiter(event, count));
    MUXIO_CO_TRY(cancelled_result);
    auto cancelled = std::move(*cancelled_result);
    MUXIO_CO_TRY(co_await mx::sleep_for(1ms));
    cancelled.cancel();
    event.set();
    MUXIO_CO_TRY(co_await event.wait());
    co_return count == 2 && event.is_set();
}

static mx::task<mx::status<mx::error_code>> reader(mx::sync::RwLock& lock, int& readers, int& maximum) {
    auto guard = co_await lock.read_lock();
    MUXIO_CO_TRY(guard);
    ++readers;
    if (readers > maximum) {
        maximum = readers;
    }
    MUXIO_CO_TRY(co_await mx::sleep_for(2ms));
    --readers;
    co_return {};
}

static mx::task<mx::status<mx::error_code>> writer(mx::sync::RwLock& lock, int& readers, bool& invalid) {
    auto guard = co_await lock.write_lock();
    MUXIO_CO_TRY(guard);
    invalid = invalid || readers != 0;
    MUXIO_CO_TRY(co_await mx::sleep_for(1ms));
    co_return {};
}

static mx::task<mx::expected<bool, mx::error_code>> rwlock_excludes_and_shares() {
    mx::sync::RwLock lock;
    int readers = 0;
    int maximum = 0;
    bool invalid = false;
    auto a_result = mx::spawn(reader(lock, readers, maximum));
    auto b_result = mx::spawn(reader(lock, readers, maximum));
    auto w_result = mx::spawn(writer(lock, readers, invalid));
    auto c_result = mx::spawn(reader(lock, readers, maximum));
    MUXIO_CO_TRY(a_result);
    MUXIO_CO_TRY(b_result);
    MUXIO_CO_TRY(w_result);
    MUXIO_CO_TRY(c_result);
    auto a = std::move(*a_result);
    auto b = std::move(*b_result);
    auto w = std::move(*w_result);
    auto c = std::move(*c_result);
    while (!a.done() || !b.done() || !w.done() || !c.done()) {
        MUXIO_CO_TRY(co_await mx::sleep_for(1ms));
    }
    co_return maximum >= 2 && !invalid;
}

int main() {
    {
        std::printf("CASE mutex\n");
        auto r = mx::block_on(mutex_fifo_and_exclusion());
        CHECK(r && *r && **r);
    }
    {
        std::printf("CASE cancel\n");
        auto r = mx::block_on(cancelled_mutex_waiter_is_unlinked());
        CHECK(r && *r && **r);
    }
    {
        std::printf("CASE sem\n");
        auto r = mx::block_on(semaphore_limits_concurrency());
        CHECK(r && *r && **r);
    }
    {
        auto r = mx::block_on(event_manual_reset());
        CHECK(r && *r && **r);
    }
    {
        auto r = mx::block_on(event_broadcast_and_reset());
        CHECK(r && *r && **r);
    }
    {
        auto r = mx::block_on(rwlock_excludes_and_shares());
        CHECK(r && *r && **r);
    }
    if (g_fail == 0) {
        std::printf("ALL SYNC TESTS PASSED\n");
        return 0;
    }
    return 1;
}
