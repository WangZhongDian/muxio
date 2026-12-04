// Direct kqueue driver contract. This target is built manually against a
// kqueue provider (for example libkqueue on Linux) because macOS/BSD have the
// interface in libc while Linux needs an emulation package:
//
/*
   g++ -std=c++23 -fno-exceptions -DMUXIO_IO_BACKEND_KQUEUE=1 \
       -I include -I<libkqueue>/include/kqueue test/kqueue_driver.cpp \
       -L<libkqueue>/lib -lkqueue -lpthread -o kqueue_driver_test
*/
#include <muxio/io/backend/kqueue/driver.hpp>

#include <atomic>
#include <cstdio>
#include <sys/event.h>
#include <sys/socket.h>
#include <unistd.h>

namespace mx = muxio;

static int g_fail = 0;

#define CHECK(condition)                                                       \
    do {                                                                       \
        if (!(condition)) {                                                    \
            std::printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #condition);   \
            ++g_fail;                                                          \
        }                                                                      \
    } while (0)

static void count_wake(void* context) noexcept {
    static_cast<std::atomic<int>*>(context)->fetch_add(1, std::memory_order_relaxed);
}

static void test_registration_poison() {
    // This node test deliberately needs no driver.add(): libkqueue 2.3.1
    // cannot attach both filters to one fd, unlike native macOS/BSD kqueue.
    mx::IoRegistration registration;
    std::atomic<int> read_wakes{0};
    std::atomic<int> write_wakes{0};
    const mx::Waker read_waker{&read_wakes, &count_wake};
    const mx::Waker write_waker{&write_wakes, &count_wake};
    CHECK(registration.arm(true, read_waker) == mx::IoArm::suspended);
    CHECK(registration.arm(false, write_waker) == mx::IoArm::suspended);
    const mx::error_code error = std::make_error_code(std::errc::io_error);
    registration.set_error(error);
    registration.notify_error();
    CHECK(registration.error() == error);
    CHECK(read_wakes.load(std::memory_order_relaxed) == 1);
    CHECK(write_wakes.load(std::memory_order_relaxed) == 1);
    CHECK(!registration.read_armed && !registration.write_armed);
    CHECK(!registration.read_waker && !registration.write_waker);
    for (int attempt = 0; attempt != 3; ++attempt) {
        CHECK(registration.arm(true, read_waker) == mx::IoArm::closed);
        CHECK(registration.arm(false, write_waker) == mx::IoArm::closed);
        CHECK(!registration.read_armed && !registration.write_armed);
        CHECK(!registration.read_waker && !registration.write_waker);
    }
    CHECK(read_wakes.load(std::memory_order_relaxed) == 1);
    CHECK(write_wakes.load(std::memory_order_relaxed) == 1);
}

int main() {
    test_registration_poison();
    mx::KqueueDriver driver;
    auto opened = driver.open();
    if (!opened) {
        std::printf("SKIP kqueue unavailable: %s\n", opened.error().message().c_str());
        return g_fail == 0 ? 0 : 1;
    }

    // Read filter: arm, write to the pipe, and let the reactor publish the
    // readiness through the registration.
    {
        int fds[2] = {-1, -1};
        CHECK(::pipe(fds) == 0);
        mx::IoRegistration registration;
        registration.fd = fds[0];
        registration.registered.store(true, std::memory_order_release);
        struct kevent change{};
        EV_SET(&change, fds[0], EVFILT_READ, EV_ADD | EV_CLEAR, 0, 0, &registration);
        CHECK(::kevent(driver.native_handle(), &change, 1, nullptr, 0, nullptr) == 0);
        std::atomic<int> wakes{0};
        CHECK(registration.arm(true, mx::Waker{&wakes, &count_wake}) == mx::IoArm::suspended);
        CHECK(::write(fds[1], "x", 1) == 1);
        CHECK(driver.wait(1000).has_value());
        CHECK(wakes.load(std::memory_order_relaxed) == 1);
        CHECK(!registration.read_armed);
        EV_SET(&change, fds[0], EVFILT_READ, EV_DELETE, 0, 0, nullptr);
        (void)::kevent(driver.native_handle(), &change, 1, nullptr, 0, nullptr);
        ::close(fds[0]);
        ::close(fds[1]);
    }

    // Write filter on an independent descriptor. libkqueue 2.3.1 cannot attach
    // both filters to one fd, while real kqueue can; this still validates the
    // write direction and the shared registration protocol.
    {
        int fds[2] = {-1, -1};
        CHECK(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
        mx::IoRegistration registration;
        registration.fd = fds[0];
        registration.registered.store(true, std::memory_order_release);
        struct kevent change{};
        EV_SET(&change, fds[0], EVFILT_WRITE, EV_ADD | EV_CLEAR, 0, 0, &registration);
        CHECK(::kevent(driver.native_handle(), &change, 1, nullptr, 0, nullptr) == 0);
        std::atomic<int> wakes{0};
        CHECK(registration.arm(false, mx::Waker{&wakes, &count_wake}) == mx::IoArm::suspended);
        CHECK(driver.wait(1000).has_value());
        CHECK(wakes.load(std::memory_order_relaxed) == 1);
        CHECK(!registration.write_armed);
        EV_SET(&change, fds[0], EVFILT_WRITE, EV_DELETE, 0, 0, nullptr);
        (void)::kevent(driver.native_handle(), &change, 1, nullptr, 0, nullptr);
        ::close(fds[0]);
        ::close(fds[1]);
    }

    driver.detach_all();
    if (g_fail == 0) {
        std::printf("ALL KQUEUE DRIVER TESTS PASSED\n");
        return 0;
    }
    std::printf("FAILED (%d)\n", g_fail);
    return 1;
}
