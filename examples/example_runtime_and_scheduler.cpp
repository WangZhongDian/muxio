#include <muxio/muxio.hpp>

#include <cstdio>

namespace mx = muxio;

mx::task<int> answer() {
    co_return 42;
}

int main() {
    mx::LocalRuntime local;
    auto local_result = local.block_on(answer());
    if (!local_result) {
        return 1;
    }
    std::printf("LocalRuntime result: %d\n", *local_result);

    mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 2}};
    std::printf("worker threads: %zu\n", runtime.scheduler().worker_count());

    auto first = runtime.block_on(answer());
    auto second = runtime.block_on(answer());
    if (!first || !second) {
        return 1;
    }
    std::printf("reusable runtime results: %d, %d\n", *first, *second);
    return 0;
}
