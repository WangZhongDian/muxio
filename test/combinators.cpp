#include <muxio/muxio.hpp>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <string_view>
#include <system_error>
#include <tuple>
#include <utility>
#include <variant>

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

mx::task<int> value_after(int value, std::chrono::nanoseconds delay) {
    auto slept = co_await mx::sleep_for(delay);
    if (!slept) {
        co_return -1;
    }
    co_return value;
}

mx::task<int> immediate_value(int value) {
    co_return value;
}

mx::task<void> void_after(std::chrono::nanoseconds delay) {
    auto slept = co_await mx::sleep_for(delay);
    (void)slept;
    co_return {};
}

mx::task<mx::expected<int, mx::error_code>> fail_after(
    std::errc error, std::chrono::nanoseconds delay) {
    auto slept = co_await mx::sleep_for(delay);
    if (!slept) {
        co_return mx::fail(slept.error());
    }
    co_return mx::fail(error);
}

mx::task<mx::expected<int, mx::error_code>> cooperative_ok(
    int value, std::chrono::nanoseconds delay) {
    auto slept = co_await mx::sleep_for(delay);
    if (!slept) {
        co_return mx::fail(slept.error());
    }
    co_return value;
}

mx::task<mx::expected<int, mx::error_code>> cooperative_cancel(
    std::atomic<int>* cancelled) {
    for (;;) {
        auto point = co_await mx::cancellation_point();
        if (!point) {
            cancelled->fetch_add(1, std::memory_order_relaxed);
            co_return mx::fail(point.error());
        }
        auto slept = co_await mx::sleep_for(ms(2));
        if (!slept) {
            cancelled->fetch_add(1, std::memory_order_relaxed);
            co_return mx::fail(slept.error());
        }
    }
}

mx::task<int> cancellable_child(std::atomic<int>* exited) {
    for (;;) {
        auto point = co_await mx::cancellation_point();
        if (!point) {
            exited->fetch_add(1, std::memory_order_relaxed);
            co_return -1;
        }
        auto slept = co_await mx::sleep_for(ms(10));
        if (!slept) {
            exited->fetch_add(1, std::memory_order_relaxed);
            co_return -1;
        }
    }
}

struct VoidAwaitable {
    [[nodiscard]] bool await_ready() const noexcept { return true; }
    void await_suspend(std::coroutine_handle<>) const noexcept {}
    void await_resume() const noexcept {}
};

mx::task<bool> when_all_probe() {
    const std::uint64_t start = mx::Clock::now_ns();
    auto result = co_await mx::when_all(value_after(1, ms(40)),
                                        value_after(2, ms(40)),
                                        value_after(3, ms(40)));
    const std::uint64_t elapsed = mx::Clock::now_ns() - start;
    CHECK(std::get<0>(result) == 1);
    CHECK(std::get<1>(result) == 2);
    CHECK(std::get<2>(result) == 3);
    CHECK(elapsed < std::uint64_t{100} * 1'000'000);

    auto mixed = co_await mx::when_all(void_after(ms(5)), value_after(9, ms(5)));
    CHECK(std::get<0>(mixed) == std::monostate{});
    CHECK(std::get<1>(mixed) == 9);

    auto empty = co_await mx::when_all();
    CHECK(std::tuple_size_v<decltype(empty)> == 0);

    auto immediate = co_await mx::when_all(immediate_value(4),
                                           immediate_value(5));
    CHECK(std::get<0>(immediate) == 4);
    CHECK(std::get<1>(immediate) == 5);
    co_return true;
}

struct AppError {
    int code = 0;

    AppError() = default;
    explicit AppError(int value) : code(value) {}
    AppError(mx::error_code error) : code(error.value()) {}

    friend constexpr bool operator==(AppError, AppError) = default;
};

mx::task<mx::expected<int, AppError>> app_ok(
    int value, std::chrono::nanoseconds delay) {
    auto slept = co_await mx::sleep_for(delay);
    if (!slept) {
        co_return mx::fail(AppError{slept.error()});
    }
    co_return value;
}

mx::task<mx::expected<int, AppError>> app_fail(
    int code, std::chrono::nanoseconds delay) {
    auto slept = co_await mx::sleep_for(delay);
    if (!slept) {
        co_return mx::fail(AppError{slept.error()});
    }
    co_return mx::fail(AppError{code});
}

mx::task<mx::status<mx::error_code>> status_after(
    std::errc error, std::chrono::nanoseconds delay) {
    auto slept = co_await mx::sleep_for(delay);
    if (!slept) {
        co_return mx::fail(slept.error());
    }
    if (error == std::errc{}) {
        co_return mx::status<mx::error_code>{};
    }
    co_return mx::fail(error);
}

mx::task<bool> try_join_probe() {
    std::atomic<int> cancelled{0};
    auto failed = co_await mx::try_join(
        fail_after(std::errc::invalid_argument, ms(5)),
        cooperative_cancel(&cancelled),
        cooperative_cancel(&cancelled));
    CHECK(!failed.has_value());
    CHECK(failed.error() ==
          std::make_error_code(std::errc::invalid_argument));
    CHECK(cancelled.load(std::memory_order_relaxed) == 2);

    auto joined = co_await mx::try_join(cooperative_ok(1, ms(5)),
                                        cooperative_ok(2, ms(10)));
    CHECK(joined.has_value());
    CHECK(std::get<0>(*joined) == 1);
    CHECK(std::get<1>(*joined) == 2);

    auto app_joined = co_await mx::try_join(app_ok(4, ms(2)),
                                             app_ok(5, ms(5)));
    CHECK(app_joined.has_value());
    CHECK(std::get<0>(*app_joined) == 4);
    CHECK(std::get<1>(*app_joined) == 5);

    auto app_failed = co_await mx::try_join(app_fail(9, ms(2)),
                                             app_ok(6, ms(80)));
    CHECK(!app_failed.has_value());
    CHECK(app_failed.error() == AppError{9});

    // Status tasks (expected<void, E>) map their valueless success to
    // monostate so the result tuple remains well-formed.
    auto statuses = co_await mx::try_join(status_after(std::errc{}, ms(2)),
                                           status_after(std::errc{}, ms(5)));
    CHECK(statuses.has_value());
    CHECK(std::get<0>(*statuses) == std::monostate{});
    CHECK(std::get<1>(*statuses) == std::monostate{});
    auto status_failed = co_await mx::try_join(
        status_after(std::errc::permission_denied, ms(2)),
        status_after(std::errc{}, ms(80)));
    CHECK(!status_failed.has_value());
    CHECK(status_failed.error() ==
          std::make_error_code(std::errc::permission_denied));
    auto mixed_status = co_await mx::try_join(status_after(std::errc{}, ms(2)),
                                               cooperative_ok(8, ms(5)));
    CHECK(mixed_status.has_value());
    CHECK(std::get<0>(*mixed_status) == std::monostate{});
    CHECK(std::get<1>(*mixed_status) == 8);
    co_return true;
}

mx::task<bool> when_any_probe() {
    std::atomic<int> cancelled{0};
    auto raced = co_await mx::when_any(value_after(1, ms(40)),
                                       value_after(2, ms(5)));
    CHECK(raced.index() == 1);
    CHECK(std::get<1>(raced) == 2);

    auto void_race =
        co_await mx::when_any(void_after(ms(2)), value_after(9, ms(80)));
    CHECK(void_race.index() == 0);
    CHECK(std::holds_alternative<std::monostate>(void_race));

    auto cancelled_race =
        co_await mx::when_any(value_after(7, ms(20)), cancellable_child(&cancelled));
    CHECK(cancelled_race.index() == 0);
    CHECK(std::get<0>(cancelled_race) == 7);
    // The barrier joins the loser, so its exit is already observable.
    CHECK(cancelled.load(std::memory_order_relaxed) == 1);
    co_return true;
}

mx::task<bool> select_probe() {
    auto slept = co_await mx::select(
        [&] { return mx::sleep_for(ms(5)); },
        [&] { return mx::sleep_for(ms(80)); });
    CHECK(slept.index() == 0);

    auto mixed = co_await mx::select(
        [&] { return mx::sleep_for(ms(5)); },
        [&] { return value_after(42, ms(80)); });
    CHECK(mixed.index() == 0);
    CHECK(std::holds_alternative<mx::status<mx::error_code>>(mixed));
    CHECK(std::get<0>(mixed).has_value());

    auto void_branch = co_await mx::select(
        [&] { return VoidAwaitable{}; },
        [&] { return mx::sleep_for(ms(80)); });
    CHECK(void_branch.index() == 0);
    CHECK(std::holds_alternative<std::monostate>(void_branch));

    auto immediate = co_await mx::select(
        [&] { return immediate_value(11); },
        [&] { return mx::sleep_for(ms(80)); });
    CHECK(immediate.index() == 0);
    CHECK(std::get<0>(immediate) == 11);

    auto fast_value = co_await mx::select(
        [&] { return value_after(5, ms(2)); },
        [&] { return mx::sleep_for(ms(80)); });
    CHECK(fast_value.index() == 0);
    CHECK(std::get<0>(fast_value) == 5);

    // Cancelling the losing receive branch must roll back its registration so
    // the receiver remains usable for the next value.
    auto made = mx::channel::make_oneshot<int>();
    CHECK(made.has_value());
    auto& sender = made->sender;
    auto& receiver = made->receiver;
    auto chosen = co_await mx::select(
        [&] { return receiver.recv(); },
        [&] { return mx::sleep_for(ms(5)); });
    CHECK(chosen.index() == 1);
    auto sent = co_await sender.send(7);
    CHECK(sent.has_value());
    auto received = co_await receiver.recv();
    CHECK(received.has_value());
    CHECK(*received == 7);
    co_return true;
}

mx::task<int> clobber_stack_then_sleep(int value, std::chrono::nanoseconds delay) {
    volatile std::uint64_t scratch[8192]{};
    for (auto& word : scratch) {
        word = 0xdeadbeefcafebabeULL;
    }
    auto slept = co_await mx::sleep_for(delay);
    (void)slept;
    co_return value;
}

mx::task<bool> select_factory_lifetime_probe() {
    // A named coroutine lambda's operator() is itself a coroutine whose frame
    // only stores `this` (pointer to the closure), not the captures by value.
    // select must keep its copy of the factory alive until the branch finishes.
    const int expected = 0x5a17c0de;
    const std::string_view tag = "captured-coroutine-lambda";
    auto named_branch = [expected, tag]() -> mx::task<int> {
        auto slept = co_await mx::sleep_for(ms(5));
        if (!slept) {
            co_return -1;
        }
        if (tag != "captured-coroutine-lambda") {
            co_return -2;
        }
        co_return expected;
    };

    auto won = co_await mx::select(
        named_branch,
        [] { return clobber_stack_then_sleep(99, ms(120)); });
    CHECK(won.index() == 0);
    CHECK(std::get<0>(won) == expected);

    // Named closures capturing move-only and larger state: the slow loser is
    // cancelled and must still read its own live capture while unwinding.
    auto fast_branch = [payload = std::make_unique<std::array<int, 64>>()]
        -> mx::task<std::size_t> {
        auto slept = co_await mx::sleep_for(ms(3));
        if (!slept) {
            co_return 0;
        }
        std::size_t sum = 0;
        for (std::size_t i = 0; i < payload->size(); ++i) {
            (*payload)[i] = static_cast<int>(i * 3 + 1);
            sum += static_cast<std::size_t>((*payload)[i]);
        }
        co_return sum;
    };
    std::size_t expected_sum = 0;
    for (std::size_t i = 0; i < 64; ++i) {
        expected_sum += i * 3 + 1;
    }
    auto slow_branch =
        [padding = std::array<std::uint64_t, 128>{0x1122334455667788ULL}]
            -> mx::task<int> {
            auto point = co_await mx::cancellation_point();
            if (!point) {
                co_return -1;
            }
            auto slept = co_await mx::sleep_for(ms(150));
            if (!slept) {
                co_return padding[0] == 0x1122334455667788ULL ? -2 : -3;
            }
            co_return static_cast<int>(padding[0]);
        };

    auto raced = co_await mx::select(std::move(fast_branch),
                                     std::move(slow_branch));
    CHECK(raced.index() == 0);
    CHECK(std::get<0>(raced) == expected_sum);
    co_return true;
}

mx::task<bool> cancellation_barrier_probe() {
    std::atomic<int> exited{0};
    auto timed = co_await mx::timeout(
        ms(25), mx::when_all(cancellable_child(&exited),
                             cancellable_child(&exited),
                             cancellable_child(&exited)));
    CHECK(!timed.has_value());
    CHECK(timed.error() == std::make_error_code(std::errc::timed_out));
    CHECK(exited.load(std::memory_order_relaxed) == 3);

    auto timed_select = co_await mx::timeout(
        ms(20), mx::select([] { return mx::sleep_for(ms(50)); },
                           [] { return mx::sleep_for(ms(60)); }));
    CHECK(!timed_select.has_value());
    CHECK(timed_select.error() ==
          std::make_error_code(std::errc::timed_out));

    auto timed_join = co_await mx::timeout(
        ms(20), mx::try_join(cooperative_ok(1, ms(50)),
                             cooperative_ok(2, ms(60))));
    CHECK(!timed_join.has_value());
    CHECK(timed_join.error() == std::make_error_code(std::errc::timed_out));
    co_return true;
}

using Probe = mx::task<bool> (*)();

constexpr const char* kSelectFactoryLifetimeCase = "select_factory_lifetime";

template <typename Runtime>
bool run_suite(Runtime& runtime, const char* name, std::string_view selected_case) {
    const struct {
        Probe fn;
        const char* label;
    } probes[] = {
        {&when_all_probe, "when_all"},
        {&try_join_probe, "try_join"},
        {&when_any_probe, "when_any"},
        {&select_probe, "select"},
        {&select_factory_lifetime_probe, kSelectFactoryLifetimeCase},
        {&cancellation_barrier_probe, "cancellation_barrier"},
    };
    bool ok = true;
    for (const auto& probe : probes) {
        if (selected_case != "all" && selected_case != probe.label) {
            continue;
        }
        auto result = runtime.block_on(probe.fn());
        if (!result || !*result) {
            std::fprintf(stderr, "combinator probe failed: %s (%s)\n",
                         probe.label, name);
            ok = false;
        }
    }
    return ok;
}

} // namespace

int main(int argc, char** argv) {
    std::string_view selected_case = "all";
    for (int i = 1; i < argc; ++i) {
        const std::string_view arg{argv[i]};
        if (arg.starts_with("--case=")) {
            selected_case = arg.substr(std::string_view{"--case="}.size());
        } else {
            std::fprintf(stderr, "usage: %s [--case=name]\n", argv[0]);
            return 2;
        }
    }
    if (selected_case != "all" &&
        selected_case != "when_all" && selected_case != "try_join" &&
        selected_case != "when_any" && selected_case != "select" &&
        selected_case != kSelectFactoryLifetimeCase &&
        selected_case != "cancellation_barrier") {
        std::fprintf(stderr, "unknown combinator case: %.*s\n",
                     static_cast<int>(selected_case.size()), selected_case.data());
        return 2;
    }

    bool ok = true;
    {
        mx::LocalRuntime runtime;
        ok = run_suite(runtime, "local", selected_case) && ok;
    }
    {
        mx::Runtime<mx::WorkStealingScheduler> runtime{
            mx::WorkStealingOptions{.worker_threads = 4}};
        ok = run_suite(runtime, "work-stealing-4", selected_case) && ok;
    }
    if (ok) {
        std::printf("ALL COMBINATOR TESTS PASSED\n");
        return 0;
    }
    std::printf("COMBINATOR TESTS FAILED\n");
    return 1;
}
