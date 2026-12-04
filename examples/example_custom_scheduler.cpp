#include <muxio/muxio.hpp>

#include <cstdio>

namespace mx = muxio;

struct DemoScheduler : mx::LocalScheduler {};

mx::task<int> answer() {
    co_return 42;
}

int main() {
    mx::Runtime<DemoScheduler> runtime;
    auto result = runtime.block_on(answer());
    if (!result) {
        return 1;
    }
    std::printf("custom scheduler result: %d\n", *result);
    return 0;
}
