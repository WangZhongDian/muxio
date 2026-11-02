#include <muxio/muxio.hpp>

#include <chrono>
#include <cstdio>

namespace mx = muxio;
using namespace std::chrono_literals;

mx::task<mx::status<mx::error_code>> timeline() {
    std::puts("task started");

    auto slept = co_await mx::sleep_for(10ms);
    if (!slept) {
        co_return mx::fail(std::move(slept).error());
    }
    std::puts("after sleep_for");

    for (int step = 1; step <= 3; ++step) {
        std::printf("cooperative step %d\n", step);
        auto yielded = co_await mx::yield_now();
        if (!yielded) {
            co_return mx::fail(std::move(yielded).error());
        }
    }

    auto until = co_await mx::sleep_until(mx::Clock::now() + 10ms);
    if (!until) {
        co_return mx::fail(std::move(until).error());
    }
    std::puts("after sleep_until");
    co_return mx::status<mx::error_code>{};
}

int main() {
    mx::LocalRuntime runtime;
    auto result = runtime.block_on(timeline());
    if (!result) {
        std::printf("timer runtime error: %s\n", result.error().message().c_str());
        return 1;
    }
    if (!*result) {
        std::printf("timer error: %s\n", result->error().message().c_str());
        return 1;
    }
    return 0;
}
