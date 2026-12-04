#include <muxio/muxio.hpp>

#include <chrono>
#include <cstdio>
#include <system_error>
#include <tuple>
#include <utility>

namespace mx = muxio;

namespace {

std::chrono::milliseconds ms(int value) {
    return std::chrono::milliseconds{value};
}

mx::task<int> work(const char* name, int value, std::chrono::milliseconds delay) {
    auto slept = co_await mx::sleep_for(delay);
    if (!slept) {
        std::printf("  %s: cancelled\n", name);
        co_return -1;
    }
    std::printf("  %s: produced %d\n", name, value);
    co_return value;
}

mx::task<mx::expected<int, mx::error_code>> fallible(
    int value, std::chrono::milliseconds delay) {
    auto slept = co_await mx::sleep_for(delay);
    if (!slept) {
        co_return mx::fail(slept.error());
    }
    if (value < 0) {
        co_return mx::fail(std::make_error_code(std::errc::invalid_argument));
    }
    co_return value;
}

mx::task<mx::status<mx::error_code>> token_waiter(
    mx::sync::CancellationToken token) {
    auto waited = co_await token.cancelled();
    if (!waited) {
        co_return mx::fail(waited.error());
    }
    std::printf("  token: shutdown observed\n");
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> demo() {
    std::printf("when_all\n");
    auto all = co_await mx::when_all(work("first", 1, ms(30)),
                                     work("second", 2, ms(10)));
    std::printf("  joined values: %d, %d\n", std::get<0>(all),
                std::get<1>(all));

    std::printf("try_join\n");
    auto failed = co_await mx::try_join(fallible(-1, ms(5)),
                                        fallible(7, ms(80)));
    if (failed) {
        std::printf("  unexpected success: %d\n", std::get<0>(*failed));
    } else {
        std::printf("  first error: %s\n", failed.error().message().c_str());
    }

    std::printf("select\n");
    auto raced = co_await mx::select(
        [&] { return mx::sleep_for(ms(5)); },
        [&] { return work("slow branch", 3, ms(80)); });
    std::printf("  winner index: %zu\n", raced.index());

    std::printf("JoinSet\n");
    mx::JoinSet<int> set;
    for (int index = 0; index < 3; ++index) {
        auto spawned = set.spawn(work("set-child", index, ms(5 * (index + 1))));
        if (!spawned) {
            co_return mx::fail(spawned.error());
        }
    }
    for (;;) {
        auto next = co_await set.join_next();
        if (!next) {
            std::printf("  child error: %s\n", next.error().message().c_str());
            continue;
        }
        if (!next->has_value()) {
            break;
        }
        std::printf("  completion-order value: %d\n", **next);
    }

    std::printf("cancellation token\n");
    mx::sync::CancellationSource shutdown;
    auto waiter_submission = mx::spawn(token_waiter(shutdown.token()));
    if (!waiter_submission) {
        co_return mx::fail(waiter_submission.error());
    }
    auto waiter = std::move(*waiter_submission);
    auto started = co_await mx::sleep_for(ms(5));
    if (!started) {
        waiter.cancel();
        (void)co_await std::move(waiter);
        co_return mx::fail(started.error());
    }
    shutdown.cancel();
    auto joined = co_await std::move(waiter);
    if (!joined) {
        co_return mx::fail(std::errc::state_not_recoverable);
    }
    co_return mx::status<mx::error_code>{};
}

} // namespace

int main() {
    mx::LocalRuntime runtime;
    auto result = runtime.block_on(demo());
    if (!result) {
        std::printf("demo failed\n");
        return 1;
    }
    return 0;
}
