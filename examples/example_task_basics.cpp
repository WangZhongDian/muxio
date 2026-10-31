#include <muxio/muxio.hpp>

#include <chrono>
#include <cstdio>
#include <system_error>

namespace mx = muxio;
using namespace std::chrono_literals;

mx::task<int> compute_answer() {
    MUXIO_CO_TRY(co_await mx::sleep_for(5ms));
    co_return 41;
}

mx::task<int> application() {
    auto answer = co_await compute_answer();
    MUXIO_CO_TRY(answer);
    co_return *answer + 1;
}

mx::task<int> failing_operation() {
    co_return mx::fail(std::errc::permission_denied);
}

int main() {
    auto result = mx::block_on(application());
    if (!result) {
        std::printf("application failed: %s\n", result.error().message().c_str());
        return 1;
    }
    std::printf("task result: %d\n", *result);

    auto failed = mx::block_on(failing_operation());
    if (!failed) {
        std::printf("expected error: %s\n", failed.error().message().c_str());
    }
    return 0;
}
