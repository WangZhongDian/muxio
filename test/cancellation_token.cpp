#include <muxio/muxio.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <system_error>
#include <utility>

namespace mx = muxio;

namespace {

#define CHECK(condition)                                                       \
    do {                                                                       \
        if (!(condition)) {                                                    \
            std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__,       \
                         #condition);                                          \
            co_return false;                                                   \
        }                                                                      \
    } while (false)

std::chrono::nanoseconds ms(int value) {
    return std::chrono::milliseconds{value};
}

mx::task<mx::status<mx::error_code>> token_waiter(
    mx::sync::CancellationToken token, std::atomic<int>* woken) {
    auto waited = co_await token.cancelled();
    if (!waited) {
        co_return mx::fail(waited.error());
    }
    woken->fetch_add(1, std::memory_order_relaxed);
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> invalid_token_wait() {
    mx::sync::CancellationToken token;
    auto waited = co_await token.cancelled();
    if (!waited) {
        co_return mx::fail(waited.error());
    }
    co_return mx::status<mx::error_code>{};
}

mx::task<bool> hierarchy_probe() {
    mx::sync::CancellationSource parent;
    auto child = parent.child();
    auto grandchild = child.child();
    auto parent_token = parent.token();
    auto child_token = child.token();
    auto grandchild_token = grandchild.token();
    CHECK(parent.valid() && child.valid() && grandchild.valid());
    CHECK(!parent.is_cancelled());
    CHECK(!child.is_cancelled());
    CHECK(!grandchild.is_cancelled());
    CHECK(!parent_token.is_cancelled());
    CHECK(!child_token.is_cancelled());
    CHECK(!grandchild_token.is_cancelled());

    child.cancel();
    CHECK(child.is_cancelled());
    CHECK(grandchild.is_cancelled());
    CHECK(grandchild_token.is_cancelled());
    CHECK(!parent.is_cancelled());
    CHECK(!parent_token.is_cancelled());

    auto derived = parent_token.child();
    CHECK(derived.valid());
    CHECK(!derived.is_cancelled());
    parent.cancel();
    CHECK(parent.is_cancelled());
    CHECK(parent_token.is_cancelled());
    CHECK(derived.is_cancelled());

    mx::sync::CancellationToken empty;
    CHECK(!empty.valid());
    auto empty_child = empty.child();
    CHECK(!empty_child.valid());
    co_return true;
}

mx::task<bool> waiter_probe() {
    mx::sync::CancellationSource source;
    auto token = source.token();
    std::atomic<int> woken{0};
    auto first_admission = mx::spawn(token_waiter(token, &woken));
    if (!first_admission) {
        std::fprintf(stderr, "spawn admission failed: %s\n", first_admission.error().message().c_str());
        co_return false;
    }
    auto first = std::move(*first_admission);
    auto second_admission = mx::spawn(token_waiter(token, &woken));
    if (!second_admission) {
        if (first.valid()) first.cancel();
        if (first.valid()) (void)co_await first;
        std::fprintf(stderr, "spawn admission failed: %s\n", second_admission.error().message().c_str());
        co_return false;
    }
    auto second = std::move(*second_admission);
    auto third_admission = mx::spawn(token_waiter(token, &woken));
    if (!third_admission) {
        if (first.valid()) first.cancel();
        if (second.valid()) second.cancel();
        if (first.valid()) (void)co_await first;
        if (second.valid()) (void)co_await second;
        std::fprintf(stderr, "spawn admission failed: %s\n", third_admission.error().message().c_str());
        co_return false;
    }
    auto third = std::move(*third_admission);
    auto started = co_await mx::sleep_for(ms(5));
    CHECK(started.has_value());
    source.cancel();
    auto a = co_await std::move(first);
    auto b = co_await std::move(second);
    auto c = co_await std::move(third);
    CHECK(a.has_value());
    CHECK(b.has_value());
    CHECK(c.has_value());
    CHECK(woken.load(std::memory_order_relaxed) == 3);
    co_return true;
}

mx::task<bool> task_cancellation_probe() {
    mx::sync::CancellationSource source;
    auto token = source.token();
    std::atomic<int> woken{0};
    auto waiter_admission = mx::spawn(token_waiter(token, &woken));
    if (!waiter_admission) {
        std::fprintf(stderr, "spawn admission failed: %s\n", waiter_admission.error().message().c_str());
        co_return false;
    }
    auto waiter = std::move(*waiter_admission);
    auto started = co_await mx::sleep_for(ms(5));
    CHECK(started.has_value());
    waiter.cancel();
    auto joined = co_await std::move(waiter);
    CHECK(!joined);
    CHECK(joined.error() ==
          std::make_error_code(std::errc::operation_canceled));
    CHECK(woken.load(std::memory_order_relaxed) == 0);
    CHECK(!source.is_cancelled());
    co_return true;
}

mx::task<bool> select_probe() {
    mx::sync::CancellationSource source;
    auto token = source.token();
    auto slept = co_await mx::select(
        [&] { return token.cancelled(); },
        [&] { return mx::sleep_for(ms(5)); });
    CHECK(slept.index() == 1);
    CHECK(std::get<1>(slept).has_value());
    CHECK(!source.is_cancelled());

    source.cancel();
    auto cancelled = co_await mx::select(
        [&] { return token.cancelled(); },
        [&] { return mx::sleep_for(ms(80)); });
    CHECK(cancelled.index() == 0);
    CHECK(std::get<0>(cancelled).has_value());
    co_return true;
}

mx::task<bool> invalid_probe() {
    auto waited = co_await invalid_token_wait();
    CHECK(!waited.has_value());
    CHECK(waited.error() ==
          std::make_error_code(std::errc::operation_not_permitted));
    co_return true;
}

using Probe = mx::task<bool> (*)();

template <typename Runtime>
bool run_suite(Runtime& runtime, const char* name) {
    const struct {
        Probe fn;
        const char* label;
    } probes[] = {
        {&hierarchy_probe, "hierarchy"},
        {&waiter_probe, "waiters"},
        {&task_cancellation_probe, "task_cancellation"},
        {&select_probe, "select"},
        {&invalid_probe, "invalid"},
    };
    bool ok = true;
    for (const auto& probe : probes) {
        auto result = runtime.block_on(probe.fn());
        if (!result || !*result) {
            std::fprintf(stderr, "cancellation token probe failed: %s (%s)\n",
                         probe.label, name);
            ok = false;
        }
    }
    return ok;
}

} // namespace

int main() {
    bool ok = true;
    {
        mx::LocalRuntime runtime;
        ok = run_suite(runtime, "local") && ok;
    }
    {
        mx::Runtime<mx::WorkStealingScheduler> runtime{
            mx::WorkStealingOptions{.worker_threads = 4}};
        ok = run_suite(runtime, "work-stealing-4") && ok;
    }
    if (ok) {
        std::printf("ALL CANCELLATION TOKEN TESTS PASSED\n");
        return 0;
    }
    std::printf("CANCELLATION TOKEN TESTS FAILED\n");
    return 1;
}
