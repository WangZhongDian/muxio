#include <muxio/muxio.hpp>

#include <chrono>
#include <concepts>
#include <cstdio>
#include <expected>
#include <memory>
#include <system_error>
#include <type_traits>
#include <utility>

namespace mx = muxio;

using namespace std::chrono_literals;

// ---------------------------------------------------------------------------
// Result types and flow-stage helpers used by the compile-only contracts.
// ---------------------------------------------------------------------------

struct CustomError {
    int code;

    friend constexpr bool operator==(CustomError, CustomError) = default;
};

struct AppError {
    int code;

    friend constexpr bool operator==(AppError, AppError) = default;
};

using IntResult = std::expected<int, mx::error_code>;
using LongResult = std::expected<long, mx::error_code>;
using CustomResult = std::expected<int, CustomError>;
using AppResult = std::expected<int, AppError>;
using IntStatus = mx::status<mx::error_code>;
using NamedTaskResult = mx::task_result<int, CustomError>;
using NamedTaskStatus = mx::task_status<CustomError>;

static_assert(std::same_as<NamedTaskResult, mx::task<CustomResult>>);
static_assert(std::same_as<NamedTaskStatus, mx::task<mx::status<CustomError>>>);

mx::task<IntResult> async_next(int value) { co_return value + 1; }
mx::task<LongResult> async_next_long(int value) { co_return long{value} + 1; }
mx::task<std::expected<long, CustomError>> async_next_custom_error(int value) {
    co_return long{value} + 1;
}
mx::task<int> async_plain(int value) { co_return value; }
mx::task<IntStatus> async_tick() { co_return {}; }
mx::task<CustomResult> async_custom_next(int value) { co_return value + 1; }

IntResult sync_next(int value) { return value + 1; }
LongResult sync_next_long(int value) { return long{value} + 1; }
CustomResult sync_custom_next(int value) { return value + 1; }
IntStatus sync_tick() { return {}; }

mx::error_code to_error_code(CustomError error) {
    return mx::error_code{error.code, std::generic_category()};
}

CustomError to_custom_error(mx::error_code error) { return CustomError{error.value()}; }

AppError to_app_error(mx::error_code error) { return AppError{error.value()}; }

AppError double_app_error(AppError error) { return AppError{error.code * 2}; }

AppError custom_to_app(CustomError error) { return AppError{error.code + 1}; }

std::errc to_errc(mx::error_code) { return std::errc::io_error; }

mx::task<IntResult> recover_five_async(mx::error_code) { co_return 5; }

IntResult recover_five_sync(mx::error_code) { return 5; }

mx::task<AppResult> recover_app_async(mx::error_code) { co_return mx::fail(AppError{9}); }

mx::task<AppResult> recover_mapped_app_async(AppError) { co_return 5; }

mx::task<IntResult> fail_invalid();

mx::task<LongResult> recover_wrong_value_async(mx::error_code) { co_return 5L; }

void observe_int(const int&) {}
void observe_void() {}
void observe_error_code(const mx::error_code&) {}
void observe_custom_error(const CustomError&) {}

// Positive chain contracts. The stage concepts are shared by flow; the task
// object itself no longer exposes chain members.
static_assert(mx::AsyncThenStep<IntResult, decltype(&async_next)>);
static_assert(mx::AsyncThenStep<IntResult, decltype(&async_next_long)>);
static_assert(mx::AsyncThenStep<CustomResult, decltype(&async_custom_next)>);
static_assert(mx::AsyncThenStep<IntStatus, decltype(&async_tick)>);
static_assert(mx::SyncThenStep<IntResult, decltype(&sync_next)>);
static_assert(mx::SyncThenStep<CustomResult, decltype(&sync_custom_next)>);
static_assert(mx::SyncThenStep<IntStatus, decltype(&sync_tick)>);
static_assert(mx::TransformStep<IntResult, decltype(&sync_next_long)>);
static_assert(mx::TransformStep<IntResult, decltype(&observe_int)>);
static_assert(mx::TransformStep<IntStatus, decltype(&observe_void)>);
static_assert(mx::TransformErrorStep<IntResult, decltype(&to_custom_error)>);
static_assert(mx::TransformErrorStep<IntResult, decltype(&to_app_error)>);
static_assert(mx::TransformErrorStep<AppResult, decltype(&double_app_error)>);
static_assert(mx::AsyncRecoverStep<IntResult, decltype(&recover_five_async)>);
static_assert(mx::AsyncRecoverStep<IntResult, decltype(&recover_app_async)>);
static_assert(mx::SyncRecoverStep<IntResult, decltype(&recover_five_sync)>);
static_assert(mx::InspectValueStep<IntResult, decltype(&observe_int)>);
static_assert(mx::InspectValueStep<IntStatus, decltype(&observe_void)>);
static_assert(mx::InspectErrorStep<IntResult, decltype(&observe_error_code)>);
static_assert(mx::InspectErrorStep<CustomResult, decltype(&observe_custom_error)>);

// Negative chain contracts: wrong error domain, wrong shape, wrong result type.
static_assert(!mx::AsyncThenStep<IntResult, decltype(&async_next_custom_error)>);
static_assert(!mx::AsyncThenStep<IntResult, decltype(&async_plain)>);
static_assert(!mx::AsyncThenStep<int, decltype(&async_next)>);
static_assert(!mx::SyncThenStep<IntResult, decltype(&async_next)>);
static_assert(!mx::AsyncThenStep<IntResult, decltype(&sync_next)>);
static_assert(!mx::TransformStep<int, decltype(&sync_next)>);
static_assert(!mx::TransformErrorStep<IntResult, decltype(&to_errc)>);
static_assert(!mx::SyncRecoverStep<IntResult, decltype(&recover_five_async)>);
static_assert(!mx::AsyncRecoverStep<IntResult, decltype(&recover_wrong_value_async)>);
static_assert(!mx::InspectValueStep<IntResult, decltype(&observe_void)>);
static_assert(!mx::InspectErrorStep<IntResult, decltype(&observe_int)>);

// A flow exists only on expected/status results and only in rvalue form.
template <typename Source, typename F>
concept CanFlowThen = requires(Source&& source, F f) {
    mx::flow(std::forward<Source>(source)).and_then(f);
};

static_assert(CanFlowThen<mx::task<IntResult>, decltype(&async_next)>);
static_assert(CanFlowThen<IntResult, decltype(&sync_next)>);
static_assert(!CanFlowThen<mx::task<int>, decltype(&async_next)>);
static_assert(!CanFlowThen<mx::task<void>, decltype(&async_next)>);

// Deducing return types must produce ordinary task values.
mx::task<LongResult> flow_async_result_type(int value) {
    return mx::flow(async_next(value)).and_then(async_next_long).run();
}

mx::task<LongResult> flow_sync_result_type(int value) {
    return mx::flow(async_next(value)).and_then(sync_next_long).run();
}

mx::task<LongResult> flow_map_result_type(int value) {
    return mx::flow(async_next(value)).map([](int current) { return long{current}; }).run();
}

mx::task<IntResult> flow_tap_result_type(int value) {
    return mx::flow(async_next(value)).tap(observe_int).run();
}

mx::task<LongResult> flow_result_type(int value) {
    return mx::flow(async_next(value))
        .and_then(async_next_long)
        .map([](long current) { return current + 1; })
        .run();
}

mx::task<IntResult> flow_sync_head(int value) {
    return mx::flow(IntResult{value}).map([](int current) { return current + 1; }).run();
}

mx::task<AppResult> flow_error_domain(int value) {
    return mx::flow(async_next(value))
        .map_error(to_app_error)
        .recover(recover_mapped_app_async)
        .run();
}

mx::task<AppResult> flow_recover_failure() {
    return mx::flow(fail_invalid())
        .map_error(to_app_error)
        .recover(recover_mapped_app_async)
        .run();
}

mx::task<AppResult> flow_map_error_result_type(int value) {
    return mx::flow(async_next(value)).map_error(to_app_error).run();
}

mx::task<AppResult> flow_recover_result_type(int value) {
    return mx::flow(async_next(value)).recover(recover_app_async).run();
}

static int failures = 0;

#define CHECK(value)                                                              \
    do {                                                                          \
        if (!(value)) {                                                           \
            std::printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #value);          \
            ++failures;                                                           \
        }                                                                         \
    } while (false)

// ---------------------------------------------------------------------------
// Runtime helpers.
// ---------------------------------------------------------------------------

mx::task<IntResult> source_one() { co_return 1; }
mx::task<IntResult> fail_invalid() { co_return mx::fail(std::errc::invalid_argument); }
mx::task<IntResult> add_ten(int value) { co_return value + 10; }
IntResult add_hundred_sync(int value) { return value + 100; }

mx::task<CustomResult> custom_source() { co_return 1; }
mx::task<CustomResult> custom_fail() { co_return mx::fail(CustomError{17}); }
mx::task<AppResult> app_fail() { co_return mx::fail(AppError{21}); }

mx::task<IntStatus> ok_tick() { co_return {}; }
mx::task<IntStatus> bad_tick() { co_return mx::fail(std::errc::timed_out); }

mx::task<IntResult> await_flow_inside_coroutine() {
    auto inner = co_await mx::flow(source_one()).and_then(add_ten).run();
    if (!inner) {
        co_return mx::fail(std::move(inner).error());
    }
    co_return *inner;
}

bool slow_step_observed_cancellation = false;

mx::task<IntResult> sleep_then_one(int value) {
    auto slept = co_await mx::sleep_for(100ms);
    if (!slept) {
        slow_step_observed_cancellation = true;
        co_return mx::fail(std::move(slept).error());
    }
    co_return value;
}

mx::task<IntResult> timeout_cancel_root() {
    auto timed = co_await mx::timeout(
        5ms, mx::flow(source_one()).and_then(sleep_then_one).run());
    if (!timed) {
        co_return mx::fail(timed.error());
    }
    co_return *timed;
}

mx::task<IntResult> cancel_flow_root() {
    auto child = mx::spawn(mx::flow(source_one()).and_then(sleep_then_one).run());
    if (!child) {
        co_return mx::fail(child.error());
    }
    child->cancel();
    auto joined = co_await std::move(*child);
    if (!joined) {
        co_return mx::fail(joined.error());
    }
    co_return *joined;
}

mx::task<IntStatus> detach_flow_root(mx::sync::Event& done, int& observed) {
    auto detached = mx::detach(mx::flow(source_one())
                                   .and_then([&done, &observed](int value)
                                                 -> mx::task<IntResult> {
                                       observed = value + 10;
                                       done.set();
                                       co_return value + 10;
                                   })
                                   .run());
    if (!detached) {
        co_return mx::fail(std::move(detached).error());
    }
    auto waited = co_await done.wait();
    if (!waited) {
        co_return mx::fail(std::move(waited).error());
    }
    co_return {};
}

struct MoveOnly {
    static inline int live = 0;

    int value = 0;

    explicit MoveOnly(int initial) : value(initial) { ++live; }
    MoveOnly(MoveOnly&& other) noexcept : value(other.value) { ++live; }
    MoveOnly(const MoveOnly&) = delete;
    MoveOnly& operator=(const MoveOnly&) = delete;
    MoveOnly& operator=(MoveOnly&&) = delete;
    ~MoveOnly() { --live; }
};

using MoveResult = std::expected<MoveOnly, mx::error_code>;

mx::task<MoveResult> move_source() { co_return MoveOnly{3}; }

mx::task<IntResult> consume_move(MoveOnly payload) { co_return payload.value * 2; }

int main() {
    // 1. Success flow across async step, sync fallible step and sync map.
    {
        mx::LocalRuntime runtime;
        int mapped = 0;
        auto result = runtime.block_on(mx::flow(source_one())
                                           .and_then(add_ten)
                                           .and_then(add_hundred_sync)
                                           .map([&mapped](int value) {
                                               ++mapped;
                                               return value * 2;
                                           })
                                           .run());
        CHECK(result.has_value());
        CHECK(result->has_value());
        CHECK(**result == 222);
        CHECK(mapped == 1);
    }

    // 2. Failure short-circuits later nodes and preserves the exact error.
    {
        mx::LocalRuntime runtime;
        bool later_called = false;
        auto result = runtime.block_on(mx::flow(fail_invalid())
                                           .and_then(add_ten)
                                           .map([&later_called](int value) {
                                               later_called = true;
                                               return value;
                                           })
                                           .run());
        CHECK(result.has_value());
        CHECK(!result->has_value());
        CHECK(result->error() == std::errc::invalid_argument);
        CHECK(!later_called);
    }

    // 3. map_error switches the error domain and only runs on failure.
    {
        mx::LocalRuntime runtime;
        auto failed =
            runtime.block_on(mx::flow(fail_invalid()).map_error(to_custom_error).run());
        CHECK(failed.has_value());
        CHECK(!failed->has_value());
        CHECK(failed->error() == CustomError{static_cast<int>(std::errc::invalid_argument)});

        int mappings = 0;
        auto succeeded = runtime.block_on(mx::flow(source_one())
                                              .map_error([&mappings](mx::error_code error) {
                                                  ++mappings;
                                                  return to_custom_error(error);
                                              })
                                              .run());
        CHECK(succeeded.has_value());
        CHECK(succeeded->has_value());
        CHECK(**succeeded == 1);
        CHECK(mappings == 0);
    }

    // 4. recover: sync, async, and new error domains.
    {
        mx::LocalRuntime runtime;
        auto sync_recovered =
            runtime.block_on(mx::flow(fail_invalid()).recover(recover_five_sync).run());
        CHECK(sync_recovered.has_value());
        CHECK(sync_recovered->has_value());
        CHECK(**sync_recovered == 5);

        auto async_recovered =
            runtime.block_on(mx::flow(fail_invalid()).recover(recover_five_async).run());
        CHECK(async_recovered.has_value());
        CHECK(async_recovered->has_value());
        CHECK(**async_recovered == 5);

        auto app_failed =
            runtime.block_on(mx::flow(fail_invalid()).recover(recover_app_async).run());
        CHECK(app_failed.has_value());
        CHECK(!app_failed->has_value());
        CHECK(app_failed->error() == AppError{9});

        int recoveries = 0;
        auto skipped = runtime.block_on(mx::flow(source_one())
                                            .recover([&recoveries](mx::error_code) -> IntResult {
                                                ++recoveries;
                                                return 0;
                                            })
                                            .run());
        CHECK(skipped.has_value());
        CHECK(**skipped == 1);
        CHECK(recoveries == 0);
    }

    // 5. tap/tap_error observe only their own path and keep the result.
    {
        mx::LocalRuntime runtime;
        int inspected = 0;
        auto succeeded =
            runtime.block_on(mx::flow(source_one())
                                 .tap([&inspected](const int& value) { inspected = value; })
                                 .run());
        CHECK(succeeded.has_value());
        CHECK(**succeeded == 1);
        CHECK(inspected == 1);

        bool inspected_on_error = false;
        auto failed =
            runtime.block_on(mx::flow(fail_invalid())
                                 .tap([&inspected_on_error](const int&) {
                                     inspected_on_error = true;
                                 })
                                 .run());
        CHECK(failed.has_value());
        CHECK(!failed->has_value());
        CHECK(!inspected_on_error);

        bool saw_error = false;
        auto observed_error =
            runtime.block_on(mx::flow(fail_invalid())
                                 .tap_error([&saw_error](const mx::error_code& error) {
                                     saw_error = error == std::errc::invalid_argument;
                                 })
                                 .run());
        CHECK(observed_error.has_value());
        CHECK(!observed_error->has_value());
        CHECK(saw_error);

        bool saw_success_as_error = false;
        auto not_called =
            runtime.block_on(mx::flow(source_one())
                                 .tap_error([&saw_success_as_error](const mx::error_code&) {
                                     saw_success_as_error = true;
                                 })
                                 .run());
        CHECK(not_called.has_value());
        CHECK(!saw_success_as_error);
    }

    // 6. status<void, E> flows work without an argument.
    {
        mx::LocalRuntime runtime;
        auto status_flow = mx::flow(ok_tick())
                               .and_then(async_tick)
                               .map([] { return 5; })
                               .map([](int value) { return value + 1; })
                               .run();
        auto result = runtime.block_on(std::move(status_flow));
        CHECK(result.has_value());
        CHECK(result->has_value());
        CHECK(**result == 6);

        auto void_map = runtime.block_on(mx::flow(ok_tick()).map([] {}).run());
        CHECK(void_map.has_value());
        CHECK(void_map->has_value());

        auto failed = runtime.block_on(mx::flow(ok_tick()).and_then(bad_tick).run());
        CHECK(failed.has_value());
        CHECK(!failed->has_value());
        CHECK(failed->error() == std::errc::timed_out);

        auto mapped_status =
            runtime.block_on(mx::flow(bad_tick()).map_error(to_custom_error).run());
        CHECK(mapped_status.has_value());
        CHECK(!mapped_status->has_value());
        CHECK(mapped_status->error() ==
              CustomError{static_cast<int>(std::errc::timed_out)});

        bool inspected_status = false;
        auto inspected = runtime.block_on(mx::flow(ok_tick())
                                              .tap([&inspected_status] {
                                                  inspected_status = true;
                                              })
                                              .run());
        CHECK(inspected.has_value());
        CHECK(inspected->has_value());
        CHECK(inspected_status);
    }

    // 7. Custom error types keep their exact type through the flow.
    {
        mx::LocalRuntime runtime;
        auto success = runtime.block_on(mx::flow(custom_source()).and_then(async_custom_next).run());
        CHECK(success.has_value());
        CHECK(success->has_value());
        CHECK(**success == 2);

        auto failure = runtime.block_on(mx::flow(custom_fail()).and_then(async_custom_next).run());
        CHECK(failure.has_value());
        CHECK(!failure->has_value());
        CHECK(failure->error() == CustomError{17});

        auto doubled = runtime.block_on(mx::flow(custom_fail()).map_error(custom_to_app).run());
        CHECK(doubled.has_value());
        CHECK(!doubled->has_value());
        CHECK(doubled->error() == AppError{18});
    }

    // 8. Move-only payloads and move-only continuation objects.
    {
        mx::LocalRuntime runtime;
        CHECK(MoveOnly::live == 0);
        auto moved = runtime.block_on(mx::flow(move_source()).and_then(consume_move).run());
        CHECK(moved.has_value());
        CHECK(moved->has_value());
        CHECK(**moved == 6);
        CHECK(MoveOnly::live == 0);

        int inspected_move = 0;
        {
            auto inspected = runtime.block_on(mx::flow(move_source())
                                                  .tap([&inspected_move](const MoveOnly& value) {
                                                      inspected_move = value.value;
                                                  })
                                                  .run());
            CHECK(inspected.has_value());
            CHECK(inspected->has_value());
            CHECK((**inspected).value == 3);
            CHECK(inspected_move == 3);
        }
        CHECK(MoveOnly::live == 0);

        {
            auto recovered_move = runtime.block_on(mx::flow(move_source())
                                                       .recover([](mx::error_code) -> MoveResult {
                                                           return MoveOnly{9};
                                                       })
                                                       .run());
            CHECK(recovered_move.has_value());
            CHECK(recovered_move->has_value());
            CHECK((**recovered_move).value == 3);
        }
        CHECK(MoveOnly::live == 0);

        auto token = std::make_unique<int>(5);
        auto captured = runtime.block_on(mx::flow(source_one())
                                             .and_then([token = std::move(token)](int value)
                                                           -> IntResult {
                                                 return value + *token;
                                             })
                                             .run());
        CHECK(captured.has_value());
        CHECK(captured->has_value());
        CHECK(**captured == 6);
    }

    // 9. A flow is an ordinary task: awaits inside a coroutine and composes
    //    with cancellation and timeout.
    {
        mx::LocalRuntime runtime;
        auto result = runtime.block_on(await_flow_inside_coroutine());
        CHECK(result.has_value());
        CHECK(result->has_value());
        CHECK(**result == 11);
    }

    // 10. timeout cancels the in-flight flow step and reports timed_out.
    {
        mx::LocalRuntime runtime;
        auto result = runtime.block_on(timeout_cancel_root());
        CHECK(result.has_value());
        CHECK(!result->has_value());
        CHECK(result->error() == std::errc::timed_out);
        CHECK(slow_step_observed_cancellation);
        slow_step_observed_cancellation = false;
    }

    // 11. JoinHandle cancellation reaches the flow step.
    {
        mx::LocalRuntime runtime;
        auto result = runtime.block_on(cancel_flow_root());
        CHECK(result.has_value());
        CHECK(!result->has_value());
        CHECK(result->error() == std::errc::operation_canceled);
        slow_step_observed_cancellation = false;
    }

    // 12. A detached flow still completes and is drained by block_on.
    {
        mx::LocalRuntime runtime;
        mx::sync::Event done;
        int observed = 0;
        auto result = runtime.block_on(detach_flow_root(done, observed));
        CHECK(result.has_value());
        CHECK(result->has_value());
        CHECK(observed == 11);
    }

    // 13. Dropping a never-awaited flow destroys every frame.
    {
        auto dropped =
            mx::flow(source_one()).and_then(add_ten).map([](int value) { return value * 2; }).run();
        CHECK(dropped.valid());
        auto moved_into = std::move(dropped);
        CHECK(!dropped.valid());
        CHECK(moved_into.valid());
        (void)moved_into;
    }

    // 14. The same flow runs on the multi-worker runtime.
    {
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 4}};
        auto result = runtime.block_on(mx::flow(source_one())
                                           .and_then(add_ten)
                                           .map([](int value) { return value * 2; })
                                           .run());
        CHECK(result.has_value());
        CHECK(result->has_value());
        CHECK(**result == 22);
    }

    // 15. Return-type probes (compile-time) are also callable.
    {
        mx::LocalRuntime runtime;
        auto async_result = runtime.block_on(flow_async_result_type(1));
        CHECK(async_result.has_value());
        CHECK(async_result->has_value());
        CHECK(**async_result == 3L);
        auto sync_result = runtime.block_on(flow_sync_result_type(1));
        CHECK(sync_result.has_value());
        CHECK(sync_result->has_value());
        CHECK(**sync_result == 3L);
        auto transformed = runtime.block_on(flow_map_result_type(1));
        CHECK(transformed.has_value());
        CHECK(transformed->has_value());
        CHECK(**transformed == 2L);
        auto inspected = runtime.block_on(flow_tap_result_type(1));
        CHECK(inspected.has_value());
        CHECK(inspected->has_value());
        CHECK(**inspected == 2);

        auto flow_result = runtime.block_on(flow_result_type(1));
        CHECK(flow_result.has_value());
        CHECK(flow_result->has_value());
        CHECK(**flow_result == 4L);

        auto sync_head = runtime.block_on(flow_sync_head(1));
        CHECK(sync_head.has_value());
        CHECK(sync_head->has_value());
        CHECK(**sync_head == 2);

        auto flow_error = runtime.block_on(flow_error_domain(1));
        CHECK(flow_error.has_value());
        CHECK(flow_error->has_value());
        CHECK(**flow_error == 2);

        auto mapped_failure = runtime.block_on(flow_recover_failure());
        CHECK(mapped_failure.has_value());
        CHECK(mapped_failure->has_value());
        CHECK(**mapped_failure == 5);

        auto mapped_error = runtime.block_on(flow_map_error_result_type(1));
        CHECK(mapped_error.has_value());
        CHECK(mapped_error->has_value());
        CHECK(**mapped_error == 2);

        auto recovered = runtime.block_on(flow_recover_result_type(1));
        CHECK(recovered.has_value());
        CHECK(recovered->has_value());
        CHECK(**recovered == 2);
    }

    if (failures == 0) {
        std::printf("ALL TASK CHAIN TESTS PASSED\n");
        return 0;
    }
    std::printf("FAILED (%d)\n", failures);
    return 1;
}
