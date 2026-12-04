#include <cstdio>

#if defined(_WIN32)

int main() {
    std::printf("SKIP readiness driver faults: Windows uses completion I/O\n");
    return 0;
}

#else

#if defined(MUXIO_IO_BACKEND_KQUEUE) || defined(__APPLE__) || defined(__FreeBSD__) || \
    defined(__OpenBSD__) || defined(__NetBSD__) || defined(__DragonFly__)
#  include <muxio/io/backend/kqueue/driver.hpp>
using Driver = muxio::KqueueDriver;
#else
#  include <muxio/io/backend/epoll/driver.hpp>
using Driver = muxio::EpollDriver;
#endif

#include <atomic>
#include <memory>
#include <sys/socket.h>
#include <unistd.h>

namespace mx = muxio;

static int failures = 0;

#define CHECK(condition)                                                       \
    do {                                                                       \
        if (!(condition)) {                                                    \
            std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__,        \
                         #condition);                                          \
            ++failures;                                                        \
        }                                                                      \
    } while (false)

struct SocketPair {
    int fds[2] = {-1, -1};

    SocketPair() = default;
    SocketPair(const SocketPair&) = delete;
    SocketPair& operator=(const SocketPair&) = delete;
    ~SocketPair() {
        for (int fd : fds) {
            if (fd >= 0) {
                ::close(fd);
            }
        }
    }

    [[nodiscard]] bool open() noexcept {
        return ::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0;
    }
};

static void count_wake(void* context) noexcept {
    static_cast<std::atomic<int>*>(context)->fetch_add(1, std::memory_order_relaxed);
}

static void test_poison_before_open() {
    const mx::error_code first = std::make_error_code(std::errc::io_error);
    Driver driver;
    driver.fail_all(first);
    mx::IoRegistration rejected;
    auto added = driver.add(&rejected, -1);
    CHECK(!added && added.error() == first);
    CHECK(!driver.valid());
    CHECK(!rejected.registered.load(std::memory_order_acquire));
    driver.fail_all(std::make_error_code(std::errc::bad_file_descriptor));
    driver.notify();
    auto waited = driver.wait(0);
    CHECK(!waited && waited.error() == first);
}

static void test_registered_poison() {
    const mx::error_code first = std::make_error_code(std::errc::io_error);
    const mx::error_code second = std::make_error_code(std::errc::bad_file_descriptor);
    SocketPair first_pair;
    SocketPair removed_pair;
    SocketPair second_pair;
    const bool sockets_open = first_pair.open() && removed_pair.open() && second_pair.open();
    CHECK(sockets_open);
    if (!sockets_open) {
        return;
    }

    // Keep nodes alive past driver teardown even if a setup check fails.
    auto first_registration = std::make_unique<mx::IoRegistration>();
    auto removed_registration = std::make_unique<mx::IoRegistration>();
    auto second_registration = std::make_unique<mx::IoRegistration>();
    Driver driver;
    auto opened = driver.open();
    CHECK(opened);
    if (!opened) {
        return;
    }
    auto first_added = driver.add(first_registration.get(), first_pair.fds[0]);
    CHECK(first_added);
    if (!first_added) {
        return;
    }
    auto removed_added = driver.add(removed_registration.get(), removed_pair.fds[0]);
    CHECK(removed_added);
    if (!removed_added) {
        return;
    }
    auto second_added = driver.add(second_registration.get(), second_pair.fds[0]);
    CHECK(second_added);
    if (!second_added) {
        return;
    }

    // Remove the middle node, then reclaim it before fault traversal. ASan
    // detects a stale registry link if removal did not retire it completely.
    driver.remove(removed_registration.get());
    CHECK(!removed_registration->registered.load(std::memory_order_acquire));
    CHECK(removed_registration->registered_next_ == nullptr);
    CHECK(removed_registration->fd == -1);
    CHECK(second_registration->registered_next_ == first_registration.get());
    removed_registration.reset();

    std::atomic<int> read_wakes{0};
    std::atomic<int> write_wakes{0};
    const mx::Waker read_waker{&read_wakes, &count_wake};
    const mx::Waker write_waker{&write_wakes, &count_wake};
    CHECK(first_registration->arm(true, read_waker) == mx::IoArm::suspended);
    CHECK(first_registration->arm(false, write_waker) == mx::IoArm::suspended);
    CHECK(second_registration->arm(true, read_waker) == mx::IoArm::suspended);
    CHECK(second_registration->arm(false, write_waker) == mx::IoArm::suspended);

    driver.fail_all(first);
    CHECK(first_registration->error() == first);
    CHECK(second_registration->error() == first);
    CHECK(read_wakes.load(std::memory_order_relaxed) == 2);
    CHECK(write_wakes.load(std::memory_order_relaxed) == 2);
    CHECK(!first_registration->read_armed && !first_registration->write_armed);
    CHECK(!second_registration->read_armed && !second_registration->write_armed);
    CHECK(!first_registration->read_waker && !first_registration->write_waker);
    CHECK(!second_registration->read_waker && !second_registration->write_waker);

    driver.fail_all(second);
    CHECK(first_registration->error() == first);
    CHECK(second_registration->error() == first);
    CHECK(read_wakes.load(std::memory_order_relaxed) == 2);
    CHECK(write_wakes.load(std::memory_order_relaxed) == 2);

    // A shielded or later operation must not publish a waiter after the one
    // fault notification has already been consumed.
    for (int attempt = 0; attempt != 3; ++attempt) {
        CHECK(first_registration->arm(true, read_waker) == mx::IoArm::closed);
        CHECK(first_registration->arm(false, write_waker) == mx::IoArm::closed);
        CHECK(!first_registration->read_armed && !first_registration->write_armed);
        CHECK(!first_registration->read_waker && !first_registration->write_waker);
    }

    mx::IoRegistration rejected;
    auto added = driver.add(&rejected, removed_pair.fds[0]);
    CHECK(!added && added.error() == first);
    CHECK(!rejected.registered.load(std::memory_order_acquire));
    CHECK(rejected.registered_next_ == nullptr);
    driver.notify();
    auto waited = driver.wait(0);
    CHECK(!waited && waited.error() == first);

    driver.remove(second_registration.get());
    CHECK(!second_registration->registered.load(std::memory_order_acquire));
    CHECK(second_registration->registered_next_ == nullptr);
    CHECK(second_registration->fd == -1);
    second_registration.reset();
    CHECK(first_registration->registered.load(std::memory_order_acquire));
    driver.detach_all();
    CHECK(!first_registration->registered.load(std::memory_order_acquire));
    CHECK(first_registration->command_done_.load(std::memory_order_acquire));
    CHECK(first_registration->fd == -1);
    CHECK(!first_registration->read_armed && !first_registration->write_armed);
    CHECK(!first_registration->read_waker && !first_registration->write_waker);
    first_registration.reset();
    driver.detach_all();
}

int main() {
    test_poison_before_open();
    test_registered_poison();
    if (failures != 0) {
        std::printf("FAILED READINESS FAULT TESTS (%d)\n", failures);
        return 1;
    }
    std::printf("ALL READINESS FAULT TESTS PASSED\n");
    return 0;
}

#endif
