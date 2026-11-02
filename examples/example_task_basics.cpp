#include <muxio/muxio.hpp>

#include <chrono>
#include <cstdio>
#include <system_error>

namespace mx = muxio;
using namespace std::chrono_literals;

mx::task<mx::expected<int, mx::error_code>> compute_answer() {
    auto slept = co_await mx::sleep_for(5ms);
    if (!slept) {
        co_return mx::fail(std::move(slept).error());
    }
    co_return 41;
}

mx::task<mx::expected<int, mx::error_code>> application() {
    auto answer = co_await compute_answer();
    if (!answer) {
        co_return mx::fail(std::move(answer).error());
    }
    co_return *answer + 1;
}

mx::task<mx::expected<int, mx::error_code>> failing_operation() {
    co_return mx::fail(std::errc::permission_denied);
}

int main() {
    auto result = mx::block_on(application());
    if (!result) {
        std::printf("application runtime failed: %s\n", result.error().message().c_str());
        return 1;
    }
    if (!*result) {
        std::printf("application failed: %s\n", result->error().message().c_str());
        return 1;
    }
    std::printf("task result: %d\n", **result);

    auto failed = mx::block_on(failing_operation());
    if (!failed) {
        std::printf("failing operation runtime failed: %s\n", failed.error().message().c_str());
        return 1;
    }
    if (!*failed) {
        std::printf("expected error: %s\n", failed->error().message().c_str());
    }
    return 0;
}
