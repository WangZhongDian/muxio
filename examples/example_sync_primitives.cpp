#include <muxio/muxio.hpp>

#include <chrono>
#include <cstdio>

namespace mx = muxio;
using namespace std::chrono_literals;

mx::task<mx::status<mx::error_code>> mutex_worker(mx::sync::Mutex& mutex, int& value) {
    auto locked = co_await mutex.lock();
    if (!locked) {
        co_return mx::fail(std::move(locked).error());
    }
    auto guard = std::move(*locked);
    ++value;
    auto slept = co_await mx::sleep_for(1ms);
    if (!slept) {
        co_return mx::fail(std::move(slept).error());
    }
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> semaphore_worker(mx::sync::Semaphore& semaphore, int& active,
                                      int& maximum) {
    auto acquired = co_await semaphore.acquire();
    if (!acquired) {
        co_return mx::fail(std::move(acquired).error());
    }
    auto permit = std::move(*acquired);
    ++active;
    if (active > maximum) {
        maximum = active;
    }
    auto slept = co_await mx::sleep_for(1ms);
    if (!slept) {
        co_return mx::fail(std::move(slept).error());
    }
    --active;
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> reader(mx::sync::RwLock& lock, int& readers, int& maximum) {
    auto locked = co_await lock.read_lock();
    if (!locked) {
        co_return mx::fail(std::move(locked).error());
    }
    auto guard = std::move(*locked);
    ++readers;
    if (readers > maximum) {
        maximum = readers;
    }
    auto slept = co_await mx::sleep_for(1ms);
    if (!slept) {
        co_return mx::fail(std::move(slept).error());
    }
    --readers;
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> writer(mx::sync::RwLock& lock, int& readers, bool& exclusive) {
    auto locked = co_await lock.write_lock();
    if (!locked) {
        co_return mx::fail(std::move(locked).error());
    }
    auto guard = std::move(*locked);
    exclusive = readers == 0;
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> wait_for_event(mx::sync::Event& event) {
    auto waited = co_await event.wait();
    if (!waited) {
        co_return mx::fail(std::move(waited).error());
    }
    std::puts("event received");
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> demo() {
    mx::sync::Mutex mutex;
    int value = 0;
    auto first = mx::spawn(mutex_worker(mutex, value));
    if (!first) {
        co_return mx::fail(std::move(first).error());
    }
    auto second = mx::spawn(mutex_worker(mutex, value));
    if (!second) {
        co_return mx::fail(std::move(second).error());
    }
    auto first_result = co_await std::move(*first);
    if (!first_result) {
        co_return mx::fail(std::move(first_result).error());
    }
    if (!*first_result) {
        co_return mx::fail(std::move(*first_result).error());
    }
    auto second_result = co_await std::move(*second);
    if (!second_result) {
        co_return mx::fail(std::move(second_result).error());
    }
    if (!*second_result) {
        co_return mx::fail(std::move(*second_result).error());
    }
    std::printf("mutex-protected value: %d\n", value);

    mx::sync::Semaphore semaphore{2};
    int active = 0;
    int maximum = 0;
    auto a = mx::spawn(semaphore_worker(semaphore, active, maximum));
    if (!a) {
        co_return mx::fail(std::move(a).error());
    }
    auto b = mx::spawn(semaphore_worker(semaphore, active, maximum));
    if (!b) {
        co_return mx::fail(std::move(b).error());
    }
    auto c = mx::spawn(semaphore_worker(semaphore, active, maximum));
    if (!c) {
        co_return mx::fail(std::move(c).error());
    }
    auto a_result = co_await std::move(*a);
    if (!a_result) {
        co_return mx::fail(std::move(a_result).error());
    }
    if (!*a_result) {
        co_return mx::fail(std::move(*a_result).error());
    }
    auto b_result = co_await std::move(*b);
    if (!b_result) {
        co_return mx::fail(std::move(b_result).error());
    }
    if (!*b_result) {
        co_return mx::fail(std::move(*b_result).error());
    }
    auto c_result = co_await std::move(*c);
    if (!c_result) {
        co_return mx::fail(std::move(c_result).error());
    }
    if (!*c_result) {
        co_return mx::fail(std::move(*c_result).error());
    }
    std::printf("maximum semaphore concurrency: %d\n", maximum);

    mx::sync::RwLock lock;
    int readers = 0;
    int maximum_readers = 0;
    bool exclusive = false;
    auto read_a = mx::spawn(reader(lock, readers, maximum_readers));
    if (!read_a) {
        co_return mx::fail(std::move(read_a).error());
    }
    auto read_b = mx::spawn(reader(lock, readers, maximum_readers));
    if (!read_b) {
        co_return mx::fail(std::move(read_b).error());
    }
    auto write = mx::spawn(writer(lock, readers, exclusive));
    if (!write) {
        co_return mx::fail(std::move(write).error());
    }
    auto read_a_result = co_await std::move(*read_a);
    if (!read_a_result) {
        co_return mx::fail(std::move(read_a_result).error());
    }
    if (!*read_a_result) {
        co_return mx::fail(std::move(*read_a_result).error());
    }
    auto read_b_result = co_await std::move(*read_b);
    if (!read_b_result) {
        co_return mx::fail(std::move(read_b_result).error());
    }
    if (!*read_b_result) {
        co_return mx::fail(std::move(*read_b_result).error());
    }
    auto write_result = co_await std::move(*write);
    if (!write_result) {
        co_return mx::fail(std::move(write_result).error());
    }
    if (!*write_result) {
        co_return mx::fail(std::move(*write_result).error());
    }
    std::printf("shared readers: %d, writer exclusive: %s\n", maximum_readers,
                exclusive ? "yes" : "no");

    mx::sync::Event event;
    auto waiter = mx::spawn(wait_for_event(event));
    if (!waiter) {
        co_return mx::fail(std::move(waiter).error());
    }
    auto slept = co_await mx::sleep_for(1ms);
    if (!slept) {
        co_return mx::fail(std::move(slept).error());
    }
    event.set();
    auto waiter_result = co_await std::move(*waiter);
    if (!waiter_result) {
        co_return mx::fail(std::move(waiter_result).error());
    }
    if (!*waiter_result) {
        co_return mx::fail(std::move(*waiter_result).error());
    }
    co_return mx::status<mx::error_code>{};
}

int main() {
    mx::LocalRuntime runtime;
    auto result = runtime.block_on(demo());
    return result && *result ? 0 : 1;
}
