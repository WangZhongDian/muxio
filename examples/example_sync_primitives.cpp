#include <muxio/muxio.hpp>

#include <chrono>
#include <cstdio>

namespace mx = muxio;
using namespace std::chrono_literals;

mx::task<mx::status<mx::error_code>> mutex_worker(mx::sync::Mutex& mutex, int& value) {
    auto locked = co_await mutex.lock();
    MUXIO_CO_TRY(locked);
    auto guard = std::move(*locked);
    ++value;
    MUXIO_CO_TRY(co_await mx::sleep_for(1ms));
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> semaphore_worker(mx::sync::Semaphore& semaphore, int& active,
                                      int& maximum) {
    auto acquired = co_await semaphore.acquire();
    MUXIO_CO_TRY(acquired);
    auto permit = std::move(*acquired);
    ++active;
    if (active > maximum) {
        maximum = active;
    }
    MUXIO_CO_TRY(co_await mx::sleep_for(1ms));
    --active;
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> reader(mx::sync::RwLock& lock, int& readers, int& maximum) {
    auto locked = co_await lock.read_lock();
    MUXIO_CO_TRY(locked);
    auto guard = std::move(*locked);
    ++readers;
    if (readers > maximum) {
        maximum = readers;
    }
    MUXIO_CO_TRY(co_await mx::sleep_for(1ms));
    --readers;
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> writer(mx::sync::RwLock& lock, int& readers, bool& exclusive) {
    auto locked = co_await lock.write_lock();
    MUXIO_CO_TRY(locked);
    auto guard = std::move(*locked);
    exclusive = readers == 0;
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> wait_for_event(mx::sync::Event& event) {
    MUXIO_CO_TRY(co_await event.wait());
    std::puts("event received");
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> demo() {
    mx::sync::Mutex mutex;
    int value = 0;
    auto first = mx::spawn(mutex_worker(mutex, value));
    MUXIO_CO_TRY(first);
    auto second = mx::spawn(mutex_worker(mutex, value));
    MUXIO_CO_TRY(second);
    auto first_result = co_await std::move(*first);
    MUXIO_CO_TRY(first_result);
    MUXIO_CO_TRY(*first_result);
    auto second_result = co_await std::move(*second);
    MUXIO_CO_TRY(second_result);
    MUXIO_CO_TRY(*second_result);
    std::printf("mutex-protected value: %d\n", value);

    mx::sync::Semaphore semaphore{2};
    int active = 0;
    int maximum = 0;
    auto a = mx::spawn(semaphore_worker(semaphore, active, maximum));
    MUXIO_CO_TRY(a);
    auto b = mx::spawn(semaphore_worker(semaphore, active, maximum));
    MUXIO_CO_TRY(b);
    auto c = mx::spawn(semaphore_worker(semaphore, active, maximum));
    MUXIO_CO_TRY(c);
    auto a_result = co_await std::move(*a);
    MUXIO_CO_TRY(a_result);
    MUXIO_CO_TRY(*a_result);
    auto b_result = co_await std::move(*b);
    MUXIO_CO_TRY(b_result);
    MUXIO_CO_TRY(*b_result);
    auto c_result = co_await std::move(*c);
    MUXIO_CO_TRY(c_result);
    MUXIO_CO_TRY(*c_result);
    std::printf("maximum semaphore concurrency: %d\n", maximum);

    mx::sync::RwLock lock;
    int readers = 0;
    int maximum_readers = 0;
    bool exclusive = false;
    auto read_a = mx::spawn(reader(lock, readers, maximum_readers));
    MUXIO_CO_TRY(read_a);
    auto read_b = mx::spawn(reader(lock, readers, maximum_readers));
    MUXIO_CO_TRY(read_b);
    auto write = mx::spawn(writer(lock, readers, exclusive));
    MUXIO_CO_TRY(write);
    auto read_a_result = co_await std::move(*read_a);
    MUXIO_CO_TRY(read_a_result);
    MUXIO_CO_TRY(*read_a_result);
    auto read_b_result = co_await std::move(*read_b);
    MUXIO_CO_TRY(read_b_result);
    MUXIO_CO_TRY(*read_b_result);
    auto write_result = co_await std::move(*write);
    MUXIO_CO_TRY(write_result);
    MUXIO_CO_TRY(*write_result);
    std::printf("shared readers: %d, writer exclusive: %s\n", maximum_readers,
                exclusive ? "yes" : "no");

    mx::sync::Event event;
    auto waiter = mx::spawn(wait_for_event(event));
    MUXIO_CO_TRY(waiter);
    MUXIO_CO_TRY(co_await mx::sleep_for(1ms));
    event.set();
    auto waiter_result = co_await std::move(*waiter);
    MUXIO_CO_TRY(waiter_result);
    MUXIO_CO_TRY(*waiter_result);
    co_return mx::status<mx::error_code>{};
}

int main() {
    mx::LocalRuntime runtime;
    auto result = runtime.block_on(demo());
    return result && *result ? 0 : 1;
}
