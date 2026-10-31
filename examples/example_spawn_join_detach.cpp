#include <muxio/muxio.hpp>

#include <chrono>
#include <cstdio>

namespace mx = muxio;
using namespace std::chrono_literals;

mx::task<int> child_task() {
    MUXIO_CO_TRY(co_await mx::sleep_for(5ms));
    co_return 7;
}

mx::task<void> detached_task() {
    MUXIO_CO_TRY(co_await mx::sleep_for(1ms));
    std::puts("detached task finished");
    co_return {};
}

mx::task<int> demo() {
    auto child = mx::spawn(child_task());
    auto result = co_await child;
    MUXIO_CO_TRY(result);
    std::printf("joined child result: %d\n", *result);

    mx::detach(detached_task());
    std::puts("detached task scheduled");
    co_return *result;
}

int main() {
    mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 2}};
    auto result = runtime.block_on(demo());
    return result && *result == 7 ? 0 : 1;
}
