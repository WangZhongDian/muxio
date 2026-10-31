#include <muxio/muxio.hpp>

#include <chrono>
#include <cstdio>

namespace mx = muxio;
using namespace std::chrono_literals;

mx::task<void> mutex_worker(mx::sync::Mutex& mutex, int& value) {
    auto locked = co_await mutex.lock();
    MUXIO_CO_TRY(locked);
    auto guard = std::move(*locked);
    ++value;
    MUXIO_CO_TRY(co_await mx::sleep_for(1ms));
    co_return {};
}

mx::task<void> semaphore_worker(mx::sync::Semaphore& semaphore, int& active,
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
    co_return {};
}

mx::task<void> reader(mx::sync::RwLock& lock, int& readers, int& maximum) {
    auto locked = co_await lock.read_lock();
    MUXIO_CO_TRY(locked);
    auto guard = std::move(*locked);
    ++readers;
    if (readers > maximum) {
        maximum = readers;
    }
    MUXIO_CO_TRY(co_await mx::sleep_for(1ms));
    --readers;
    co_return {};
}

mx::task<void> writer(mx::sync::RwLock& lock, int& readers, bool& exclusive) {
    auto locked = co_await lock.write_lock();
    MUXIO_CO_TRY(locked);
    auto guard = std::move(*locked);
    exclusive = readers == 0;
    co_return {};
}

mx::task<void> wait_for_event(mx::sync::Event& event) {
    MUXIO_CO_TRY(co_await event.wait());
    std::puts("event received");
    co_return {};
}

mx::task<void> demo() {
    mx::sync::Mutex mutex;
    int value = 0;
    auto first = mx::spawn(mutex_worker(mutex, value));
    auto second = mx::spawn(mutex_worker(mutex, value));
    MUXIO_CO_TRY(co_await first);
    MUXIO_CO_TRY(co_await second);
    std::printf("mutex-protected value: %d\n", value);

    mx::sync::Semaphore semaphore{2};
    int active = 0;
    int maximum = 0;
    auto a = mx::spawn(semaphore_worker(semaphore, active, maximum));
    auto b = mx::spawn(semaphore_worker(semaphore, active, maximum));
    auto c = mx::spawn(semaphore_worker(semaphore, active, maximum));
    MUXIO_CO_TRY(co_await a);
    MUXIO_CO_TRY(co_await b);
    MUXIO_CO_TRY(co_await c);
    std::printf("maximum semaphore concurrency: %d\n", maximum);

    mx::sync::RwLock lock;
    int readers = 0;
    int maximum_readers = 0;
    bool exclusive = false;
    auto read_a = mx::spawn(reader(lock, readers, maximum_readers));
    auto read_b = mx::spawn(reader(lock, readers, maximum_readers));
    auto write = mx::spawn(writer(lock, readers, exclusive));
    MUXIO_CO_TRY(co_await read_a);
    MUXIO_CO_TRY(co_await read_b);
    MUXIO_CO_TRY(co_await write);
    std::printf("shared readers: %d, writer exclusive: %s\n", maximum_readers,
                exclusive ? "yes" : "no");

    mx::sync::Event event;
    auto waiter = mx::spawn(wait_for_event(event));
    MUXIO_CO_TRY(co_await mx::sleep_for(1ms));
    event.set();
    MUXIO_CO_TRY(co_await waiter);
    co_return {};
}

int main() {
    mx::LocalRuntime runtime;
    auto result = runtime.block_on(demo());
    return result ? 0 : 1;
}
