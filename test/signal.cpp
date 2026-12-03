#include <muxio/muxio.hpp>

#include <chrono>
#include <csignal>
#include <cstdio>
#include <system_error>

namespace mx = muxio;

static int g_fail = 0;

#define CHECK(condition)                                                       \
    do {                                                                       \
        if (!(condition)) {                                                    \
            std::printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #condition);   \
            ++g_fail;                                                          \
        }                                                                      \
    } while (0)

#define REQUIRE(condition)                                                     \
    do {                                                                       \
        if (!(condition)) {                                                    \
            std::printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #condition);   \
            co_return false;                                                   \
        }                                                                      \
    } while (0)

using namespace std::chrono_literals;

static mx::task<mx::expected<bool, mx::error_code>> signal_probe() {
    auto stream = mx::signal::SignalStream::subscribe(SIGUSR1);
    REQUIRE(stream.has_value());

    auto pending = mx::spawn(stream->next());
    REQUIRE(pending.has_value());
    auto tick = co_await mx::sleep_for(10ms);
    REQUIRE(tick.has_value());
    ::raise(SIGUSR1);
    auto signum = co_await std::move(*pending);
    REQUIRE(signum.has_value());
    REQUIRE(*signum);
    REQUIRE(**signum == SIGUSR1);

    // A raised signal with no awaiting consumer is latched for the next await.
    ::raise(SIGUSR1);
    auto latched = co_await stream->next();
    REQUIRE(latched.has_value());
    REQUIRE(latched.has_value() && *latched == SIGUSR1);

    // Cancellation removes the waiter and does not consume a later signal.
    auto expired = co_await mx::timeout(10ms, stream->next());
    REQUIRE(!expired);
    REQUIRE(expired.error() == std::make_error_code(std::errc::timed_out));
    ::raise(SIGUSR1);
    auto after_cancel = co_await stream->next();
    REQUIRE(after_cancel.has_value());
    REQUIRE(*after_cancel == SIGUSR1);
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> ctrl_c_probe() {
    auto pending = mx::spawn(mx::signal::ctrl_c());
    REQUIRE(pending.has_value());
    auto tick = co_await mx::sleep_for(10ms);
    REQUIRE(tick.has_value());
    ::raise(SIGINT);
    auto result = co_await std::move(*pending);
    REQUIRE(result.has_value());
    REQUIRE(*result);
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> broadcast_probe() {
    auto first = mx::signal::SignalStream::subscribe(SIGUSR2);
    auto second = mx::signal::SignalStream::subscribe(SIGUSR2);
    REQUIRE(first.has_value() && second.has_value());
    auto a = mx::spawn(first->next());
    auto b = mx::spawn(second->next());
    REQUIRE(a.has_value() && b.has_value());
    auto tick = co_await mx::sleep_for(10ms);
    REQUIRE(tick.has_value());
    ::raise(SIGUSR2);
    auto ra = co_await std::move(*a);
    auto rb = co_await std::move(*b);
    REQUIRE(ra.has_value() && *ra && **ra == SIGUSR2);
    REQUIRE(rb.has_value() && *rb && **rb == SIGUSR2);
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> per_subscription_probe() {
    auto first = mx::signal::SignalStream::subscribe(SIGUSR1);
    auto second = mx::signal::SignalStream::subscribe(SIGUSR1);
    REQUIRE(first.has_value() && second.has_value());

    // One raised occurrence is latched independently on every subscription.
    // A global pending slot would let the first stream consume it and starve
    // the second.
    ::raise(SIGUSR1);
    auto a = co_await first->next();
    REQUIRE(a.has_value() && *a == SIGUSR1);
    auto b = co_await mx::timeout(200ms, second->next());
    REQUIRE(b.has_value());
    REQUIRE(*b);
    REQUIRE(**b == SIGUSR1);

    // Only one outstanding next() per stream; a second call must not steal the
    // first waiter's occurrence.
    auto pending = mx::spawn(first->next());
    REQUIRE(pending.has_value());
    auto tick = co_await mx::sleep_for(10ms);
    REQUIRE(tick.has_value());
    auto busy = co_await first->next();
    REQUIRE(!busy);
    REQUIRE(busy.error() ==
            std::make_error_code(std::errc::operation_in_progress));
    ::raise(SIGUSR1);
    auto done = co_await std::move(*pending);
    REQUIRE(done.has_value() && *done && **done == SIGUSR1);
    co_return true;
}

int main() {
    for (int iteration = 0; iteration < 4; ++iteration) {
        {
            mx::LocalRuntime runtime;
            auto result = runtime.block_on(signal_probe());
            CHECK(result && *result && **result);
        }
        {
            mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 3}};
            auto result = runtime.block_on(ctrl_c_probe());
            CHECK(result && *result && **result);
            auto broadcast = runtime.block_on(broadcast_probe());
            CHECK(broadcast && *broadcast && **broadcast);
            auto per_subscription = runtime.block_on(per_subscription_probe());
            CHECK(per_subscription && *per_subscription && **per_subscription);
        }
    }
    if (g_fail == 0) {
        std::printf("ALL SIGNAL TESTS PASSED\n");
        return 0;
    }
    std::printf("FAILED (%d)\n", g_fail);
    return 1;
}
