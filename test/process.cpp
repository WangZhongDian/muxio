#include <muxio/muxio.hpp>

#include <array>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <string>
#include <string_view>
#include <system_error>

#if defined(__linux__)
#  include <unistd.h>
#endif

namespace mx = muxio;
namespace process = muxio::process;

static int g_fail = 0;

#define CHECK(condition)                                                       \
    do {                                                                       \
        if (!(condition)) {                                                    \
            std::printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #condition);   \
            ++g_fail;                                                          \
        }                                                                      \
    } while (0)

#define REQUIRE(condition)                                                     \
    do {                                                                       \
        if (!(condition)) {                                                    \
            std::printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #condition);   \
            co_return false;                                                   \
        }                                                                      \
    } while (0)

using namespace std::chrono_literals;

static mx::task<mx::expected<bool, mx::error_code>> output_probe() {
    auto echoed = co_await process::output(
        process::Command{"/bin/echo"}.arg("hello"));
    REQUIRE(echoed.has_value());
    REQUIRE(echoed->status == 0);
    REQUIRE(echoed->out == "hello\n");
    REQUIRE(echoed->err.empty());

    auto shell = process::Command{"/bin/sh"}
                     .args({"-c", "printf out; printf err >&2; exit 7"});
    auto both = co_await process::output(shell);
    REQUIRE(both.has_value());
    REQUIRE(both->status == 7);
    REQUIRE(both->out == "out");
    REQUIRE(both->err == "err");
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> dir_and_status_probe() {
    auto pwd = co_await process::output(
        process::Command{"/bin/pwd"}.current_dir("/tmp"));
    REQUIRE(pwd.has_value());
    REQUIRE(pwd->status == 0);
    REQUIRE(pwd->out == "/tmp\n");

    auto ok = co_await process::status(
        process::Command{"/bin/sh"}.args({"-c", "exit 0"}));
    REQUIRE(ok.has_value());
    REQUIRE(*ok == 0);
    auto failed = co_await process::status(
        process::Command{"/bin/sh"}.args({"-c", "exit 42"}));
    REQUIRE(failed.has_value());
    REQUIRE(*failed == 42);
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> stdin_probe() {
    auto command = process::Command{"/bin/cat"}
                       .stdin(process::Stdio::piped)
                       .stdout(process::Stdio::piped);
    auto spawned = command.spawn();
    REQUIRE(spawned.has_value());
    process::Child child = std::move(*spawned);
    REQUIRE(child.valid());
    REQUIRE(child.id() > 0);
    auto* input = child.stdin_pipe();
    auto* output = child.stdout_pipe();
    REQUIRE(input != nullptr && output != nullptr);
    auto written = co_await input->write_all("piped input", 11);
    REQUIRE(written.has_value());
    child.close_stdin();

    std::string echoed;
    std::array<char, 64> buffer{};
    while (true) {
        auto n = co_await output->read(buffer.data(), buffer.size());
        REQUIRE(n.has_value());
        if (*n == 0) {
            break;
        }
        echoed.append(buffer.data(), *n);
    }
    auto status = co_await child.wait();
    REQUIRE(status.has_value());
    REQUIRE(*status == 0);
    REQUIRE(echoed == "piped input");
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> kill_and_try_wait_probe() {
    auto command = process::Command{"/bin/sleep"}.arg("5");
    auto spawned = command.spawn();
    REQUIRE(spawned.has_value());
    process::Child child = std::move(*spawned);
    REQUIRE(child.valid());

    auto initial = child.try_wait();
    REQUIRE(initial.has_value());
    REQUIRE(!initial->has_value());

    auto killed = child.kill(SIGTERM);
    REQUIRE(killed.has_value());
    auto status = co_await child.wait();
    REQUIRE(status.has_value());
    REQUIRE(*status == 128 + SIGTERM);
    REQUIRE(child.waited());

    auto quick = process::Command{"/bin/true"}.spawn();
    REQUIRE(quick.has_value());
    for (int attempt = 0; attempt < 2000; ++attempt) {
        auto result = quick->try_wait();
        REQUIRE(result.has_value());
        if (result->has_value()) {
            REQUIRE(**result == 0);
            co_return true;
        }
        auto tick = co_await mx::sleep_for(1ms);
        REQUIRE(tick.has_value());
    }
    co_return false;
}

static mx::task<mx::expected<bool, mx::error_code>> move_semantics_probe() {
    auto spawned = process::Command{"/bin/true"}.spawn();
    REQUIRE(spawned.has_value());
    process::Child original = std::move(*spawned);
    REQUIRE(original.valid());

    process::Child moved = std::move(original);
    REQUIRE(moved.valid());
    REQUIRE(!original.valid()); // moved-from must not waitpid() a second time
    REQUIRE(original.waited());
    REQUIRE(original.id() <= 0);

    auto first = co_await moved.wait();
    REQUIRE(first.has_value());
    REQUIRE(*first == 0);
    REQUIRE(moved.waited());

    auto assigned_source = process::Command{"/bin/true"}.spawn();
    REQUIRE(assigned_source.has_value());
    moved = std::move(*assigned_source);
    REQUIRE(moved.valid());
    REQUIRE(!assigned_source->valid());
    auto status = co_await moved.wait();
    REQUIRE(status.has_value());
    REQUIRE(*status == 0);
    REQUIRE(moved.waited());
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> cancelled_output_reaps_probe() {
    const std::filesystem::path pidfile =
        std::filesystem::temp_directory_path() /
        ("muxio_process_" + std::to_string(mx::Clock::now_ns()) + ".pid");
    const std::string script =
        "echo $$ > " + pidfile.string() + "; exec sleep 5";
    auto timed = co_await mx::timeout(
        200ms, process::output(process::Command{"/bin/sh"}.args({"-c", script})));
    REQUIRE(!timed.has_value());
    REQUIRE(timed.error() == std::make_error_code(std::errc::timed_out) ||
            timed.error() == std::make_error_code(std::errc::operation_canceled));

    std::ifstream input{pidfile};
    REQUIRE(input.good());
    pid_t pid = -1;
    input >> pid;
    REQUIRE(pid > 0);
    input.close();
    std::error_code ignored;
    std::filesystem::remove(pidfile, ignored);

    // timeout() joins the cancelled operation, whose scope guard kills and
    // reaps the child before the cancellation is reported.
    REQUIRE(::kill(pid, 0) == -1);
    REQUIRE(errno == ESRCH);
    co_return true;
}

int main() {
    for (int iteration = 0; iteration < 3; ++iteration) {
        {
            mx::LocalRuntime runtime;
            auto result = runtime.block_on(output_probe());
            CHECK(result && *result && **result);
        }
        {
            mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 3}};
            auto moved = runtime.block_on(move_semantics_probe());
            CHECK(moved && *moved && **moved);
            auto reaped = runtime.block_on(cancelled_output_reaps_probe());
            CHECK(reaped && *reaped && **reaped);
            auto dir = runtime.block_on(dir_and_status_probe());
            CHECK(dir && *dir && **dir);
            auto stdin_result = runtime.block_on(stdin_probe());
            CHECK(stdin_result && *stdin_result && **stdin_result);
            auto killed = runtime.block_on(kill_and_try_wait_probe());
            CHECK(killed && *killed && **killed);
        }
    }
    if (g_fail == 0) {
        std::printf("ALL PROCESS TESTS PASSED\n");
        return 0;
    }
    std::printf("FAILED (%d)\n", g_fail);
    return 1;
}
