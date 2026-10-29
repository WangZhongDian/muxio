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

static mx::task<void> mutex_worker(mx::sync::Mutex& mutex, int& value,
                                   std::vector<int>& order, int id) {
    auto acquired = co_await mutex.lock();
    MUXIO_CO_TRY(acquired);
    auto guard = std::move(*acquired);
    value = value * 10 + id;
    order.push_back(id);
    co_await mx::sleep_for(1ms);
    co_return {};
}

static mx::task<bool> mutex_fifo_and_exclusion() {
    mx::sync::Mutex mutex;
    std::printf("before initial lock\n");
    auto first_result = co_await mutex.lock();
    MUXIO_CO_TRY(first_result);
    std::printf("after initial lock %d\n", first_result.has_value());
    auto first = std::move(*first_result);
    int value = 0;
    std::vector<int> order;
    auto a = mx::spawn(mutex_worker(mutex, value, order, 1));
    auto b = mx::spawn(mutex_worker(mutex, value, order, 2));
    auto c = mx::spawn(mutex_worker(mutex, value, order, 3));
    std::printf("before release\n");
    co_await mx::sleep_for(1ms);
    std::printf("release\n");
    first.unlock();
    std::printf("released\n");
    while (!a.done() || !b.done() || !c.done()) {
        co_await mx::sleep_for(1ms);
    }
    auto uncontended_result = co_await mutex.lock();
    MUXIO_CO_TRY(uncontended_result);
    auto uncontended = std::move(*uncontended_result);
    co_return value == 123 && order == std::vector<int>{1, 2, 3} &&
             uncontended.owns_lock();
}

static mx::task<bool> cancelled_mutex_waiter_is_unlinked() {
    mx::sync::Mutex mutex;
    auto held_result = co_await mutex.lock();
    MUXIO_CO_TRY(held_result);
    auto held = std::move(*held_result);
    auto cancelled = mx::spawn(mutex.lock());
    auto next = mx::spawn(mutex.lock());
    co_await mx::sleep_for(1ms);
    cancelled.cancel();
    held.unlock();
    co_await mx::sleep_for(1ms);
    auto acquired = co_await mutex.lock();
    MUXIO_CO_TRY(acquired);
    co_return acquired->owns_lock();
}

static mx::task<void> semaphore_worker(mx::sync::Semaphore& semaphore, int& active,
                                       int& maximum) {
    auto permit = co_await semaphore.acquire();
    ++active;
    if (active > maximum) {
        maximum = active;
    }
    co_await mx::sleep_for(2ms);
    --active;
    co_return {};
}

static mx::task<bool> semaphore_limits_concurrency() {
    mx::sync::Semaphore semaphore{2};
    int active = 0;
    int maximum = 0;
    auto a = mx::spawn(semaphore_worker(semaphore, active, maximum));
    auto b = mx::spawn(semaphore_worker(semaphore, active, maximum));
    auto c = mx::spawn(semaphore_worker(semaphore, active, maximum));
    auto d = mx::spawn(semaphore_worker(semaphore, active, maximum));
    while (!a.done() || !b.done() || !c.done() || !d.done()) {
        co_await mx::sleep_for(1ms);
    }
    auto p1 = co_await semaphore.acquire();
    auto p2 = co_await semaphore.acquire();
    p1 = std::move(p2);
    co_return maximum == 2 && active == 0 && semaphore.available() == 1;
}

static mx::task<void> event_waiter(mx::sync::Event& event, int& count) {
    co_await event.wait();
    ++count;
    co_return {};
}

static mx::task<bool> event_manual_reset() {
    mx::sync::Event event;
    co_await event.wait();
    co_return true;
}

static mx::task<bool> event_broadcast_and_reset() {
    mx::sync::Event event;
    int count = 0;
    auto a = mx::spawn(event_waiter(event, count));
    auto b = mx::spawn(event_waiter(event, count));
    co_await mx::sleep_for(1ms);
    event.set();
    while (!a.done() || !b.done()) {
        co_await mx::sleep_for(1ms);
    }
    co_await event.wait();
    event.reset();
    auto cancelled = mx::spawn(event_waiter(event, count));
    co_await mx::sleep_for(1ms);
    cancelled.cancel();
    event.set();
    co_await event.wait();
    co_return count == 2 && event.is_set();
}

static mx::task<void> reader(mx::sync::RwLock& lock, int& readers, int& maximum) {
    auto guard = co_await lock.read_lock();
    ++readers;
    if (readers > maximum) {
        maximum = readers;
    }
    co_await mx::sleep_for(2ms);
    --readers;
    co_return {};
}

static mx::task<void> writer(mx::sync::RwLock& lock, int& readers, bool& invalid) {
    auto guard = co_await lock.write_lock();
    invalid = invalid || readers != 0;
    co_await mx::sleep_for(1ms);
    co_return {};
}

static mx::task<bool> rwlock_excludes_and_shares() {
    mx::sync::RwLock lock;
    int readers = 0;
    int maximum = 0;
    bool invalid = false;
    auto a = mx::spawn(reader(lock, readers, maximum));
    auto b = mx::spawn(reader(lock, readers, maximum));
    auto w = mx::spawn(writer(lock, readers, invalid));
    auto c = mx::spawn(reader(lock, readers, maximum));
    while (!a.done() || !b.done() || !w.done() || !c.done()) {
        co_await mx::sleep_for(1ms);
    }
    co_return maximum >= 2 && !invalid;
}

int main() {
    {
        std::printf("CASE mutex\n");
        auto r = mx::block_on(mutex_fifo_and_exclusion());
        CHECK(r && *r);
    }
    {
        std::printf("CASE cancel\n");
        auto r = mx::block_on(cancelled_mutex_waiter_is_unlinked());
        CHECK(r && *r);
    }
    {
        std::printf("CASE sem\n");
        auto r = mx::block_on(semaphore_limits_concurrency());
        CHECK(r && *r);
    }
    {
        auto r = mx::block_on(event_manual_reset());
        CHECK(r && *r);
    }
    {
        auto r = mx::block_on(event_broadcast_and_reset());
        CHECK(r && *r);
    }
    {
        auto r = mx::block_on(rwlock_excludes_and_shares());
        CHECK(r && *r);
    }
    if (g_fail == 0) {
        std::printf("ALL SYNC TESTS PASSED\n");
        return 0;
    }
    return 1;
}
