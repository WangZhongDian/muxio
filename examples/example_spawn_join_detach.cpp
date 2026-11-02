#include <muxio/muxio.hpp>

#include <chrono>
#include <cstdio>

namespace mx = muxio;
using namespace std::chrono_literals;

mx::task<mx::expected<int, mx::error_code>> child_task() {
    auto slept = co_await mx::sleep_for(5ms);
    if (!slept) {
        co_return mx::fail(std::move(slept).error());
    }
    co_return 7;
}

mx::task<mx::status<mx::error_code>> detached_task() {
    auto slept = co_await mx::sleep_for(1ms);
    if (!slept) {
        co_return mx::fail(std::move(slept).error());
    }
    std::puts("detached task finished");
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::expected<int, mx::error_code>> demo() {
    auto child = mx::spawn(child_task());
    if (!child) {
        co_return mx::fail(std::move(child).error());
    }
    auto result = co_await std::move(*child);
    if (!result) {
        co_return mx::fail(std::move(result).error());
    }
    if (!*result) {
        co_return mx::fail(std::move(*result).error());
    }
    std::printf("joined child result: %d\n", **result);

    auto detached = mx::detach(detached_task());
    if (!detached) {
        co_return mx::fail(std::move(detached).error());
    }
    std::puts("detached task scheduled");
    co_return **result;
}

int main() {
    mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 2}};
    auto result = runtime.block_on(demo());
    return result && *result && **result == 7 ? 0 : 1;
}
