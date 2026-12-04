#include <muxio/muxio.hpp>

#include <chrono>
#include <cstdio>

namespace mx = muxio;
using namespace std::chrono_literals;

mx::task<mx::status<mx::error_code>> initialize(mx::sync::OnceFlag& once, int& value) {
    if (once.claim()) {
        auto slept = co_await mx::sleep_for(2ms);
        if (!slept) {
            co_return mx::fail(std::move(slept).error());
        }
        value = 42;
        once.complete();
    } else {
        auto waited = co_await once.wait();
        if (!waited) {
            co_return mx::fail(std::move(waited).error());
        }
    }
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::expected<int, mx::error_code>> make_config() {
    std::puts("lazy factory runs");
    auto slept = co_await mx::sleep_for(1ms);
    if (!slept) {
        co_return mx::fail(std::move(slept).error());
    }
    co_return 99;
}

mx::task<mx::status<mx::error_code>> demo() {
    mx::sync::OnceFlag once;
    int value = 0;
    auto first_submission = mx::spawn(initialize(once, value));
    if (!first_submission) {
        co_return mx::fail(first_submission.error());
    }
    auto first = std::move(*first_submission);
    auto second_submission = mx::spawn(initialize(once, value));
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
    std::printf("once initialized: %d\n", value);

    mx::sync::Lazy<int> config;
    auto first_value = co_await config.get_or_init(make_config);
    if (!first_value) {
        co_return mx::fail(std::move(first_value).error());
    }
    auto second_value = co_await config.get_or_init(make_config);
    if (!second_value) {
        co_return mx::fail(std::move(second_value).error());
    }
    std::printf("lazy values: %d, %d\n", first_value->get(), second_value->get());
    co_return mx::status<mx::error_code>{};
}

int main() {
    mx::LocalRuntime runtime;
    auto result = runtime.block_on(demo());
    return result.has_value() ? 0 : 1;
}
