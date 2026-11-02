#include <muxio/muxio.hpp>

#include <chrono>
#include <cstdio>

namespace mx = muxio;
using namespace std::chrono_literals;

mx::task<mx::status<mx::error_code>> initialize(mx::sync::OnceFlag& once, int& value) {
    if (once.claim()) {
        MUXIO_CO_TRY(co_await mx::sleep_for(2ms));
        value = 42;
        once.complete();
    } else {
        MUXIO_CO_TRY(co_await once.wait());
    }
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::expected<int, mx::error_code>> make_config() {
    std::puts("lazy factory runs");
    MUXIO_CO_TRY(co_await mx::sleep_for(1ms));
    co_return 99;
}

mx::task<mx::status<mx::error_code>> demo() {
    mx::sync::OnceFlag once;
    int value = 0;
    auto first = mx::spawn(initialize(once, value));
    MUXIO_CO_TRY(first);
    auto second = mx::spawn(initialize(once, value));
    MUXIO_CO_TRY(second);

    auto first_result = co_await std::move(*first);
    MUXIO_CO_TRY(first_result);
    MUXIO_CO_TRY(*first_result);
    auto second_result = co_await std::move(*second);
    MUXIO_CO_TRY(second_result);
    MUXIO_CO_TRY(*second_result);
    std::printf("once initialized: %d\n", value);

    mx::sync::Lazy<int> config;
    auto first_value = co_await config.get_or_init(make_config);
    MUXIO_CO_TRY(first_value);
    auto second_value = co_await config.get_or_init(make_config);
    MUXIO_CO_TRY(second_value);
    std::printf("lazy values: %d, %d\n", first_value->get(), second_value->get());
    co_return mx::status<mx::error_code>{};
}

int main() {
    mx::LocalRuntime runtime;
    auto result = runtime.block_on(demo());
    return result && *result ? 0 : 1;
}
