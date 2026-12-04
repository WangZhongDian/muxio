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
    auto first_submission = mx::spawn(mutex_worker(mutex, value));
    if (!first_submission) {
        co_return mx::fail(first_submission.error());
    }
    auto first = std::move(*first_submission);
    auto second_submission = mx::spawn(mutex_worker(mutex, value));
    if (!second_submission) {
        first.cancel();
        (void)co_await std::move(first);
        co_return mx::fail(second_submission.error());
    }
    auto second = std::move(*second_submission);
    auto first_result = co_await std::move(first);
    if (!first_result) {
        second.cancel();
        (void)co_await std::move(second);
        co_return mx::fail(std::move(first_result).error());
    }
    auto second_result = co_await std::move(second);
    if (!second_result) {
        co_return mx::fail(std::move(second_result).error());
    }
    std::printf("mutex-protected value: %d\n", value);

    mx::sync::Semaphore semaphore{2};
    int active = 0;
    int maximum = 0;
    auto a_submission = mx::spawn(semaphore_worker(semaphore, active, maximum));
    if (!a_submission) {
        co_return mx::fail(a_submission.error());
    }
    auto a = std::move(*a_submission);
    auto b_submission = mx::spawn(semaphore_worker(semaphore, active, maximum));
    if (!b_submission) {
        a.cancel();
        (void)co_await std::move(a);
        co_return mx::fail(b_submission.error());
    }
    auto b = std::move(*b_submission);
    auto c_submission = mx::spawn(semaphore_worker(semaphore, active, maximum));
    if (!c_submission) {
        a.cancel();
        b.cancel();
        (void)co_await std::move(a);
        (void)co_await std::move(b);
        co_return mx::fail(c_submission.error());
    }
    auto c = std::move(*c_submission);
    auto a_result = co_await std::move(a);
    if (!a_result) {
        b.cancel();
        c.cancel();
        (void)co_await std::move(b);
        (void)co_await std::move(c);
        co_return mx::fail(std::move(a_result).error());
    }
    auto b_result = co_await std::move(b);
    if (!b_result) {
        c.cancel();
        (void)co_await std::move(c);
        co_return mx::fail(std::move(b_result).error());
    }
    auto c_result = co_await std::move(c);
    if (!c_result) {
        co_return mx::fail(std::move(c_result).error());
    }
    std::printf("maximum semaphore concurrency: %d\n", maximum);

    mx::sync::RwLock lock;
    int readers = 0;
    int maximum_readers = 0;
    bool exclusive = false;
    auto read_a_submission = mx::spawn(reader(lock, readers, maximum_readers));
    if (!read_a_submission) {
        co_return mx::fail(read_a_submission.error());
    }
    auto read_a = std::move(*read_a_submission);
    auto read_b_submission = mx::spawn(reader(lock, readers, maximum_readers));
    if (!read_b_submission) {
        read_a.cancel();
        (void)co_await std::move(read_a);
        co_return mx::fail(read_b_submission.error());
    }
    auto read_b = std::move(*read_b_submission);
    auto write_submission = mx::spawn(writer(lock, readers, exclusive));
    if (!write_submission) {
        read_a.cancel();
        read_b.cancel();
        (void)co_await std::move(read_a);
        (void)co_await std::move(read_b);
        co_return mx::fail(write_submission.error());
    }
    auto write = std::move(*write_submission);
    auto read_a_result = co_await std::move(read_a);
    if (!read_a_result) {
        read_b.cancel();
        write.cancel();
        (void)co_await std::move(read_b);
        (void)co_await std::move(write);
        co_return mx::fail(std::move(read_a_result).error());
    }
    auto read_b_result = co_await std::move(read_b);
    if (!read_b_result) {
        write.cancel();
        (void)co_await std::move(write);
        co_return mx::fail(std::move(read_b_result).error());
    }
    auto write_result = co_await std::move(write);
    if (!write_result) {
        co_return mx::fail(std::move(write_result).error());
    }
    std::printf("shared readers: %d, writer exclusive: %s\n", maximum_readers,
                exclusive ? "yes" : "no");

    mx::sync::Event event;
    auto waiter_submission = mx::spawn(wait_for_event(event));
    if (!waiter_submission) {
        co_return mx::fail(waiter_submission.error());
    }
    auto waiter = std::move(*waiter_submission);
    auto slept = co_await mx::sleep_for(1ms);
    if (!slept) {
        waiter.cancel();
        (void)co_await std::move(waiter);
        co_return mx::fail(std::move(slept).error());
    }
    event.set();
    auto waiter_result = co_await std::move(waiter);
    if (!waiter_result) {
        co_return mx::fail(std::move(waiter_result).error());
    }
    co_return mx::status<mx::error_code>{};
}

int main() {
    mx::LocalRuntime runtime;
    auto result = runtime.block_on(demo());
    return result.has_value() ? 0 : 1;
}
