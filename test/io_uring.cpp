#include <muxio/io/backend/uring/driver.hpp>

#include <array>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <linux/io_uring.h>
#include <string_view>
#include <sys/types.h>
#include <unistd.h>

namespace uring = muxio::io::uring;

/// A plain `0` exit hides "never executed" behind a green test. Strict CI runs
/// set MUXIO_REQUIRE_URING=1 so an unavailable backend fails instead.
[[nodiscard]] static bool require_uring() noexcept {
    return std::getenv("MUXIO_REQUIRE_URING") != nullptr;
}

static int g_fail = 0;

#define CHECK(cond)                                                          \
    do {                                                                     \
        if (!(cond)) {                                                       \
            std::printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);      \
            ++g_fail;                                                        \
        }                                                                    \
    } while (0)

static auto wait_until(uring::UringDriver& driver, const uring::Request& request,
                       int timeout_ms = 2000) -> bool {
    for (int waited = 0; waited < timeout_ms; ++waited) {
        if (request.done.load(std::memory_order_acquire)) {
            return true;
        }
        if (auto waited_result = driver.wait(1); !waited_result) {
            return false;
        }
    }
    return request.done.load(std::memory_order_acquire);
}

int main() {
    if (!uring::Ring::supported()) {
        std::printf("SKIP io_uring is unavailable in this kernel/sandbox\n");
        return require_uring() ? 1 : 0;
    }
    uring::UringDriver driver;
    auto opened = driver.open();
    if (!opened) {
        std::printf("SKIP io_uring setup failed: %s\n", opened.error().message().c_str());
        return require_uring() ? 1 : 0;
    }

    // One enter for eight SQEs: every request completes with a NOP result and
    // the batch API owns the single submission lock acquisition.
    {
        std::array<uring::Request, 8> requests{};
        {
            uring::UringDriver::Batch batch{driver};
            for (auto& request : requests) {
                auto added = batch.add(&request, [](io_uring_sqe& sqe) noexcept {
                    sqe.opcode = IORING_OP_NOP;
                });
                CHECK(added.has_value());
            }
            auto committed = batch.commit();
            CHECK(committed.has_value());
        }
        for (auto& request : requests) {
            CHECK(wait_until(driver, request));
            CHECK(request.result == 0);
        }
    }

    int pipe_fds[2] = {-1, -1};
    CHECK(::pipe2(pipe_fds, O_NONBLOCK | O_CLOEXEC) == 0);

    // A linked timeout must cancel the read and report ETIME on the timer node.
    {
        std::array<char, 8> buffer{};
        uring::Request read_request;
        uring::Request timer_request;
        __kernel_timespec timeout{};
        timeout.tv_sec = 0;
        timeout.tv_nsec = 50'000'000;
        auto linked = driver.submit_with_timeout(
            &read_request, &timer_request, &timeout,
            [&](io_uring_sqe& sqe) noexcept {
                sqe.opcode = IORING_OP_READ;
                sqe.fd = pipe_fds[0];
                sqe.addr = reinterpret_cast<std::uint64_t>(buffer.data());
                sqe.len = static_cast<std::uint32_t>(buffer.size());
            });
        CHECK(linked.has_value());
        CHECK(wait_until(driver, read_request));
        CHECK(wait_until(driver, timer_request));
        CHECK(read_request.result == -ECANCELED);
        CHECK(timer_request.result == -ETIME);
    }

    // Explicit ASYNC_CANCEL with user-data matching retires a pending read.
    {
        std::array<char, 8> buffer{};
        uring::Request read_request;
        auto submitted = driver.submit(&read_request, [&](io_uring_sqe& sqe) noexcept {
            sqe.opcode = IORING_OP_READ;
            sqe.fd = pipe_fds[0];
            sqe.addr = reinterpret_cast<std::uint64_t>(buffer.data());
            sqe.len = static_cast<std::uint32_t>(buffer.size());
        });
        CHECK(submitted.has_value());
        CHECK(!read_request.done.load(std::memory_order_acquire));
        CHECK(driver.cancel(&read_request).has_value());
        CHECK(wait_until(driver, read_request));
        CHECK(read_request.result == -ECANCELED);
    }

    // A write that can complete immediately still obeys the CQE path.
    {
        uring::Request write_request;
        const char payload[] = "uring";
        auto submitted = driver.submit(&write_request, [&](io_uring_sqe& sqe) noexcept {
            sqe.opcode = IORING_OP_WRITE;
            sqe.fd = pipe_fds[1];
            sqe.addr = reinterpret_cast<std::uint64_t>(payload);
            sqe.len = 5;
        });
        CHECK(submitted.has_value());
        CHECK(wait_until(driver, write_request));
        CHECK(write_request.result == 5);
        std::array<char, 8> received{};
        CHECK(::read(pipe_fds[0], received.data(), received.size()) == 5);
        CHECK((std::string_view{received.data(), 5} == "uring"));
    }

    driver.detach_all();
    CHECK(!driver.valid());
    CHECK(driver.stopped());
    ::close(pipe_fds[0]);
    ::close(pipe_fds[1]);

    if (g_fail == 0) {
        std::printf("ALL IO_URING TESTS PASSED\n");
        return 0;
    }
    std::printf("FAILED (%d)\n", g_fail);
    return 1;
}
