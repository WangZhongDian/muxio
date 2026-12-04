#include <muxio/muxio.hpp>

#include <atomic>
#include <chrono>
#include <concepts>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#if defined(_WIN32)
#  include <malloc.h>
#endif
#include <expected>
#include <memory>
#include <new>
#include <system_error>
#include <type_traits>
#include <utility>
#include <variant>

namespace mx = muxio;

using namespace std::chrono_literals;

namespace allocation_probe {

std::atomic<bool> enabled{false};
std::atomic<std::size_t> calls{0};

void begin() noexcept {
    calls.store(0, std::memory_order_relaxed);
    enabled.store(true, std::memory_order_release);
}

std::size_t end() noexcept {
    enabled.store(false, std::memory_order_release);
    return calls.load(std::memory_order_relaxed);
}

void count() noexcept {
    if (enabled.load(std::memory_order_acquire)) {
        calls.fetch_add(1, std::memory_order_relaxed);
    }
}

void* allocate(std::size_t size) noexcept {
    void* result = std::malloc(size == 0 ? 1 : size);
    if (result == nullptr) {
        std::abort();
    }
    count();
    return result;
}

void* allocate_aligned(std::size_t size, std::size_t alignment) noexcept {
    const std::size_t actual_size = size == 0 ? alignment : size;
    const std::size_t rounded =
        (actual_size + alignment - 1) / alignment * alignment;
#if defined(_WIN32)
    void* result = ::_aligned_malloc(rounded, alignment);
#else
    void* result = std::aligned_alloc(alignment, rounded);
#endif
    if (result == nullptr) {
        std::abort();
    }
    count();
    return result;
}

void free_aligned(void* p) noexcept {
#if defined(_WIN32)
    ::_aligned_free(p);
#else
    std::free(p);
#endif
}

} // namespace allocation_probe

void* operator new(std::size_t size) { return allocation_probe::allocate(size); }
void* operator new[](std::size_t size) { return allocation_probe::allocate(size); }
void operator delete(void* p) noexcept { std::free(p); }
void operator delete[](void* p) noexcept { std::free(p); }
void operator delete(void* p, std::size_t) noexcept { std::free(p); }
void operator delete[](void* p, std::size_t) noexcept { std::free(p); }

void* operator new(std::size_t size, std::align_val_t alignment) {
    return allocation_probe::allocate_aligned(size, static_cast<std::size_t>(alignment));
}
void* operator new[](std::size_t size, std::align_val_t alignment) {
    return allocation_probe::allocate_aligned(size, static_cast<std::size_t>(alignment));
}
void operator delete(void* p, std::align_val_t) noexcept { allocation_probe::free_aligned(p); }
void operator delete[](void* p, std::align_val_t) noexcept { allocation_probe::free_aligned(p); }
void operator delete(void* p, std::size_t, std::align_val_t) noexcept { allocation_probe::free_aligned(p); }
void operator delete[](void* p, std::size_t, std::align_val_t) noexcept { allocation_probe::free_aligned(p); }

void* operator new(std::size_t size, const std::nothrow_t&) noexcept {
    return allocation_probe::allocate(size);
}
void* operator new[](std::size_t size, const std::nothrow_t&) noexcept {
    return allocation_probe::allocate(size);
}
void operator delete(void* p, const std::nothrow_t&) noexcept { std::free(p); }
void operator delete[](void* p, const std::nothrow_t&) noexcept { std::free(p); }
void* operator new(std::size_t size, std::align_val_t alignment,
                   const std::nothrow_t&) noexcept {
    return allocation_probe::allocate_aligned(size, static_cast<std::size_t>(alignment));
}
void* operator new[](std::size_t size, std::align_val_t alignment,
                     const std::nothrow_t&) noexcept {
    return allocation_probe::allocate_aligned(size, static_cast<std::size_t>(alignment));
}
void operator delete(void* p, std::align_val_t, const std::nothrow_t&) noexcept {
    std::free(p);
}
void operator delete[](void* p, std::align_val_t, const std::nothrow_t&) noexcept {
    std::free(p);
}

struct AppError {
    int code = 0;

    friend constexpr bool operator==(AppError, AppError) = default;
};

struct FinalError {
    int code = 0;

    friend constexpr bool operator==(FinalError, FinalError) = default;
};

struct MovePayload {
    int value = 0;
    bool* alive = nullptr;
    int* destructions = nullptr;

    explicit MovePayload(int initial, bool* live = nullptr, int* destroyed = nullptr) noexcept
        : value(initial), alive(live), destructions(destroyed) {
        if (alive != nullptr) {
            *alive = true;
        }
    }
    MovePayload(MovePayload&& other) noexcept
        : value(other.value), alive(std::exchange(other.alive, nullptr)),
          destructions(std::exchange(other.destructions, nullptr)) {}
    MovePayload(const MovePayload&) = delete;
    MovePayload& operator=(const MovePayload&) = delete;
    MovePayload& operator=(MovePayload&&) = delete;
    ~MovePayload() noexcept {
        value = -999;
        if (alive != nullptr) {
            *alive = false;
            if (destructions != nullptr) {
                ++*destructions;
            }
        }
    }
};

struct MoveError {
    int code = 0;
    bool* alive = nullptr;
    int* destructions = nullptr;

    explicit MoveError(int initial, bool* live = nullptr, int* destroyed = nullptr) noexcept
        : code(initial), alive(live), destructions(destroyed) {
        if (alive != nullptr) {
            *alive = true;
        }
    }
    MoveError(MoveError&& other) noexcept
        : code(other.code), alive(std::exchange(other.alive, nullptr)),
          destructions(std::exchange(other.destructions, nullptr)) {}
    MoveError(const MoveError&) = delete;
    MoveError& operator=(const MoveError&) = delete;
    MoveError& operator=(MoveError&&) = delete;
    ~MoveError() noexcept {
        code = -999;
        if (alive != nullptr) {
            *alive = false;
            if (destructions != nullptr) {
                ++*destructions;
            }
        }
    }

    friend constexpr bool operator==(const MoveError& left, const MoveError& right) noexcept {
        return left.code == right.code;
    }
};

static_assert(!std::is_copy_constructible_v<MovePayload>);
static_assert(!std::is_move_assignable_v<MovePayload>);
static_assert(!std::is_copy_constructible_v<MoveError>);
static_assert(!std::is_move_assignable_v<MoveError>);

using IntResult = mx::expected<int, mx::error_code>;
using LongResult = mx::expected<long, mx::error_code>;
using AppResult = mx::expected<int, AppError>;
using FinalResult = mx::expected<int, FinalError>;
using VoidResult = mx::status<mx::error_code>;
using MoveResult = mx::expected<MovePayload, MoveError>;
using MoveErrorResult = mx::expected<int, MoveError>;
using FinalMoveErrorResult = mx::expected<int, FinalError>;

mx::task<MoveErrorResult> async_payload_const_ref_shape(const MovePayload&) {
    co_return 0;
}

mx::task<MoveErrorResult> async_payload_rvalue_ref_shape(MovePayload&&) {
    co_return 0;
}

mx::task<MoveErrorResult> async_error_const_ref_shape(const MoveError&) {
    co_return 0;
}

static_assert(mx::SyncThenStep<IntResult, IntResult (*)(int)>);
static_assert(mx::AsyncThenStep<IntResult, mx::task<IntResult> (*)(int)>);
static_assert(mx::AsyncThenStep<MoveResult,
                                decltype(&async_payload_const_ref_shape)>);
static_assert(mx::AsyncThenStep<MoveResult,
                                decltype(&async_payload_rvalue_ref_shape)>);
static_assert(mx::AsyncRecoverStep<MoveErrorResult,
                                   decltype(&async_error_const_ref_shape)>);
static_assert(mx::TransformStep<MoveResult, int (*)(MovePayload)>);
static_assert(mx::TransformErrorStep<MoveErrorResult, AppError (*)(MoveError)>);

int failures = 0;

#define CHECK(expression)                                                          \
    do {                                                                           \
        if (!(expression)) {                                                       \
            std::printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #expression);    \
            ++failures;                                                            \
        }                                                                          \
    } while (false)

mx::task<IntResult> source_value(int value) {
    co_return value;
}

mx::task<IntResult> source_failure() {
    co_return mx::fail(std::errc::invalid_argument);
}

mx::task<LongResult> async_long(int value) {
    co_return static_cast<long>(value + 4);
}

LongResult sync_long(long value) {
    return value * 2;
}

int map_long(long value) {
    return static_cast<int>(value - 1);
}

AppError map_error(mx::error_code error) {
    return AppError{error.value() + 10};
}

AppError map_move_error(MoveError error) {
    return AppError{error.code + 1};
}

mx::task<VoidResult> void_source() {
    co_return {};
}

mx::task<VoidResult> void_async_step() {
    co_return {};
}

VoidResult void_sync_step() {
    return {};
}

mx::task<VoidResult> void_failure() {
    co_return mx::fail(std::errc::permission_denied);
}

mx::task<FinalResult> recover_async(AppError error) {
    co_return error.code + 5;
}

mx::task<MoveResult> move_payload_source() {
    co_return MovePayload{7};
}

mx::task<MoveResult> move_payload_suspending_source(bool* alive, int* destructions) {
    auto slept = co_await mx::sleep_for(1ms);
    if (!slept) {
        co_return mx::fail(MoveError{std::move(slept).error().value(), alive, destructions});
    }
    co_return MovePayload{17, alive, destructions};
}

mx::task<MoveErrorResult> move_error_source() {
    co_return mx::fail(MoveError{23});
}

mx::task<MoveErrorResult> move_error_suspending_source(bool* alive, int* destructions) {
    auto slept = co_await mx::sleep_for(1ms);
    if (!slept) {
        co_return mx::fail(MoveError{std::move(slept).error().value(), alive, destructions});
    }
    co_return mx::fail(MoveError{23, alive, destructions});
}

MoveErrorResult consume_move_payload(MovePayload payload) {
    return payload.value * 3;
}

mx::task<MoveErrorResult> async_payload_const_ref(const MovePayload& payload,
                                                   int* observed,
                                                   bool* suspended) {
    *observed = payload.value;
    auto slept = co_await mx::sleep_for(1ms);
    *suspended = true;
    if (!slept) {
        co_return mx::fail(MoveError{std::move(slept).error().value()});
    }
    *observed = payload.value;
    co_return payload.value + 1;
}

mx::task<MoveErrorResult> async_payload_rvalue_ref(MovePayload&& payload,
                                                   int* observed,
                                                   bool* suspended) {
    *observed = payload.value;
    auto slept = co_await mx::sleep_for(1ms);
    *suspended = true;
    if (!slept) {
        co_return mx::fail(MoveError{std::move(slept).error().value()});
    }
    *observed = payload.value;
    co_return payload.value + 2;
}

mx::task<FinalMoveErrorResult> async_recover_const_ref(const MoveError& error,
                                                       int* observed,
                                                       bool* suspended) {
    *observed = error.code;
    auto slept = co_await mx::sleep_for(1ms);
    *suspended = true;
    if (!slept) {
        co_return mx::fail(FinalError{std::move(slept).error().value()});
    }
    *observed = error.code;
    co_return error.code + 3;
}

struct DropProbe {
    bool* destroyed = nullptr;

    explicit DropProbe(bool& flag) noexcept : destroyed(&flag) {}
    DropProbe(DropProbe&& other) noexcept : destroyed(std::exchange(other.destroyed, nullptr)) {}
    DropProbe(const DropProbe&) = delete;
    DropProbe& operator=(const DropProbe&) = delete;
    DropProbe& operator=(DropProbe&&) = delete;
    ~DropProbe() {
        if (destroyed != nullptr) {
            *destroyed = true;
        }
    }
};

mx::task<IntResult> lazy_source(int* runs) {
    ++*runs;
    co_return 9;
}

mx::task<IntResult> direct_await_flow() {
    auto result = co_await mx::flow(source_value(2))
                              .and_then(async_long)
                              .and_then(sync_long)
                              .map(map_long);
    co_return std::move(result);
}

mx::task<IntResult> cancellable_step(int value, bool* observed) {
    auto slept = co_await mx::sleep_for(100ms);
    if (!slept) {
        *observed = true;
        co_return mx::fail(std::move(slept).error());
    }
    co_return value;
}

mx::task<IntResult> timeout_flow_root(bool* observed) {
    auto timed = co_await mx::timeout(
        5ms,
        mx::flow(source_value(1))
            .and_then([observed](int value) { return cancellable_step(value, observed); })
            .run());
    if (!timed) {
        co_return mx::fail(timed.error());
    }
    co_return std::move(*timed);
}

mx::task<IntResult> in_flight_cancel_root(bool* started, bool* observed) {
    mx::sync::Event ready;
    auto child_admission = mx::spawn(
        mx::flow(source_value(4))
            .and_then([&ready, observed](int value) {
                ready.set();
                return cancellable_step(value, observed);
            })
            .run());
    if (!child_admission) co_return mx::fail(child_admission.error());
    auto child = std::move(*child_admission);
    auto wait_status = co_await ready.wait();
    if (!wait_status) {
        co_return mx::fail(wait_status.error());
    }
    *started = true;
    child.cancel();

    auto joined = co_await std::move(child);
    if (!joined) {
        co_return mx::fail(joined.error());
    }
    co_return *joined;
}

// Business errors stay independent of runtime failures. Map only at block_on.
template <mx::detail::ExpectedError E>
struct BoundaryError {
    std::variant<E, mx::error_code> cause;

    BoundaryError(E error) : cause(std::in_place_index<0>, std::move(error)) {}
    BoundaryError(mx::error_code error) : cause(std::in_place_index<1>, error) {}

    friend bool operator==(const BoundaryError& error, const E& expected) {
        const auto* business = std::get_if<0>(&error.cause);
        return business != nullptr && *business == expected;
    }
};

template <mx::ExpectedResult Result>
    requires (!mx::RuntimeError<typename Result::error_type>)
auto with_boundary_error(mx::task<Result> source) {
    using Error = typename Result::error_type;
    return mx::flow(std::move(source))
        .map_error([](Error error) { return BoundaryError<Error>{std::move(error)}; })
        .run();
}

void test_heterogeneous_local() {
    mx::LocalRuntime runtime;
    int tapped = 0;
    int mapped_errors = 0;

    auto result = runtime.block_on(with_boundary_error(
        mx::flow(source_value(3))
            .and_then(async_long)
            .and_then(sync_long)
            .map(map_long)
            .tap([&tapped](const int& value) { tapped = value; })
            .tap_error([&mapped_errors](const mx::error_code&) { ++mapped_errors; })
            .map_error([&mapped_errors](mx::error_code error) {
                ++mapped_errors;
                return AppError{error.value()};
            })
            .run()));

    CHECK(result.has_value());
    CHECK(*result == 13);
    CHECK(tapped == 13);
    CHECK(mapped_errors == 0);
}

void test_void_local() {
    mx::LocalRuntime runtime;
    int taps = 0;

    auto success = runtime.block_on(
        mx::flow(void_source())
            .and_then(void_async_step)
            .and_then(void_sync_step)
            .tap([&taps] { ++taps; })
            .map([] { return 42; })
            .run());
    CHECK(success.has_value());
    CHECK(*success == 42);
    CHECK(taps == 1);

    auto failed = runtime.block_on(mx::flow(void_failure()).tap_error([](const mx::error_code&) {}).run());
    CHECK(!failed.has_value());
    CHECK(failed.error() == std::errc::permission_denied);
}

void test_move_only_local() {
    mx::LocalRuntime runtime;

    auto payload = std::make_unique<int>(4);
    auto payload_result = runtime.block_on(with_boundary_error(
        mx::flow(move_payload_source())
            .map([payload = std::move(payload)](MovePayload value) {
                return value.value * *payload;
            })
            .run()));
    CHECK(payload_result.has_value());
    CHECK(*payload_result == 28);
    CHECK(payload == nullptr);

    auto error_multiplier = std::make_unique<int>(2);
    auto mapped = runtime.block_on(with_boundary_error(
        mx::flow(move_error_source())
            .map([](int value) { return value + 1; })
            .map_error([multiplier = std::move(error_multiplier)](MoveError error) {
                return AppError{error.code * *multiplier};
            })
            .run()));
    CHECK(!mapped.has_value());
    CHECK(mapped.error() == AppError{46});
    CHECK(error_multiplier == nullptr);

    auto consumed = runtime.block_on(with_boundary_error(
        mx::flow(move_payload_source()).and_then(consume_move_payload).run()));
    CHECK(consumed.has_value());
    CHECK(*consumed == 21);
}

void test_async_reference_lifetimes_local() {
    mx::LocalRuntime runtime;

    bool payload_alive = false;
    int payload_destructions = 0;
    int const_observed = 0;
    bool const_suspended = false;
    auto const_ref_result = runtime.block_on(with_boundary_error(
        mx::flow(move_payload_suspending_source(&payload_alive, &payload_destructions))
            .and_then([&const_observed, &const_suspended](const MovePayload& payload) {
                return async_payload_const_ref(payload, &const_observed, &const_suspended);
            })
            .run()));
    CHECK(const_ref_result.has_value());
    CHECK(*const_ref_result == 18);
    CHECK(const_observed == 17);
    CHECK(const_suspended);
    CHECK(!payload_alive);
    CHECK(payload_destructions == 1);

    payload_alive = false;
    payload_destructions = 0;
    int rvalue_observed = 0;
    bool rvalue_suspended = false;
    auto rvalue_result = runtime.block_on(with_boundary_error(
        mx::flow(move_payload_suspending_source(&payload_alive, &payload_destructions))
            .and_then([&rvalue_observed, &rvalue_suspended](MovePayload&& payload) {
                return async_payload_rvalue_ref(std::move(payload), &rvalue_observed,
                                                &rvalue_suspended);
            })
            .run()));
    CHECK(rvalue_result.has_value());
    CHECK(*rvalue_result == 19);
    CHECK(rvalue_observed == 17);
    CHECK(rvalue_suspended);
    CHECK(!payload_alive);
    CHECK(payload_destructions == 1);

    bool error_alive = false;
    int error_destructions = 0;
    int error_observed = 0;
    bool error_suspended = false;
    auto recovered = runtime.block_on(with_boundary_error(
        mx::flow(move_error_suspending_source(&error_alive, &error_destructions))
            .recover([&error_observed, &error_suspended](const MoveError& error) {
                return async_recover_const_ref(error, &error_observed, &error_suspended);
            })
            .run()));
    CHECK(recovered.has_value());
    CHECK(*recovered == 26);
    CHECK(error_observed == 23);
    CHECK(error_suspended);
    CHECK(!error_alive);
    CHECK(error_destructions == 1);
}

void test_error_skip_and_recover_local() {
    mx::LocalRuntime runtime;
    bool skipped_async = false;
    bool skipped_map = false;
    int observed_error = 0;
    int recoveries = 0;

    auto recovered = runtime.block_on(with_boundary_error(
        mx::flow(source_failure())
            .and_then([&skipped_async](int value) -> IntResult {
                skipped_async = true;
                return value;
            })
            .map([&skipped_map](int value) {
                skipped_map = true;
                return value + 100;
            })
            .map_error(map_error)
            .map_error([](AppError error) { return FinalError{error.code + 20}; })
            .tap_error([&observed_error](const FinalError& error) { observed_error = error.code; })
            .recover([&recoveries](FinalError error) -> FinalResult {
                ++recoveries;
                return error.code + 30;
            })
            .map([](int value) { return value + 1; })
            .run()));

    CHECK(recovered.has_value());
    CHECK(*recovered == observed_error + 31);
    CHECK(!skipped_async);
    CHECK(!skipped_map);
    CHECK(observed_error == static_cast<int>(std::errc::invalid_argument) + 30);
    CHECK(recoveries == 1);

    auto async_recovered = runtime.block_on(with_boundary_error(
        mx::flow(source_failure())
            .map_error(map_error)
            .recover(recover_async)
            .run()));
    CHECK(async_recovered.has_value());
    CHECK(*async_recovered == static_cast<int>(std::errc::invalid_argument) + 15);

    bool success_error_map_called = false;
    auto success = runtime.block_on(with_boundary_error(
        mx::flow(source_value(6))
            .map_error([&success_error_map_called](mx::error_code error) {
                success_error_map_called = true;
                return AppError{error.value()};
            })
            .run()));
    CHECK(success.has_value());
    CHECK(*success == 6);
    CHECK(!success_error_map_called);

    int mapped = 0;
    auto still_failed = runtime.block_on(with_boundary_error(
        mx::flow(source_failure())
            .and_then([&mapped](int value) -> IntResult {
                mapped = value;
                return value;
            })
            .map([&mapped](int value) {
                mapped = value;
                return value;
            })
            .map_error(map_error)
            .tap_error([](const AppError&) {})
            .run()));
    CHECK(!still_failed.has_value());
    CHECK(still_failed.error() ==
          AppError{static_cast<int>(std::errc::invalid_argument) + 10});
    CHECK(mapped == 0);
}

void test_tap_forwarding_lifetimes_local() {
    mx::LocalRuntime runtime;
    bool payload_alive = false;
    int payload_destructions = 0;
    int observed_value = 0;
    int observed_destructions = 0;

    {
        auto result = runtime.block_on(with_boundary_error(
            mx::flow(move_payload_suspending_source(&payload_alive, &payload_destructions))
                .tap([&observed_value, &observed_destructions, &payload_destructions](
                         const MovePayload& payload) {
                    observed_value = payload.value;
                    observed_destructions = payload_destructions;
                })
                .run()));
        CHECK(result.has_value());
        CHECK((*result).value == 17);
        CHECK(observed_value == 17);
        CHECK(observed_destructions == 0);
        CHECK(payload_alive);
        CHECK(payload_destructions == 0);
    }
    CHECK(!payload_alive);
    CHECK(payload_destructions == 1);

    bool error_alive = false;
    int error_destructions = 0;
    int observed_error = 0;
    int observed_error_destructions = 0;
    {
        auto error_result = runtime.block_on(with_boundary_error(
            mx::flow(move_error_suspending_source(&error_alive, &error_destructions))
                .tap_error([&observed_error, &observed_error_destructions, &error_destructions](
                              const MoveError& error) {
                    observed_error = error.code;
                    observed_error_destructions = error_destructions;
                })
                .run()));
        CHECK(!error_result.has_value());
        CHECK(error_result.error() == MoveError{23});
        CHECK(observed_error == 23);
        CHECK(observed_error_destructions == 0);
        CHECK(error_alive);
        CHECK(error_destructions == 0);
    }
    CHECK(!error_alive);
    CHECK(error_destructions == 1);
}

void test_laziness_and_direct_await() {
    int runs = 0;
    bool called = false;
    bool destroyed = false;

    {
        auto pipeline = mx::flow(lazy_source(&runs)).map(
            [probe = DropProbe{destroyed}, &called](int value) {
                called = true;
                return value + probe.destroyed[0];
            });
        CHECK(std::move(pipeline).run().valid());
        CHECK(runs == 0);
        CHECK(!called);
    }
    CHECK(runs == 0);
    CHECK(!called);
    CHECK(destroyed);

    mx::LocalRuntime runtime;
    auto direct = runtime.block_on(direct_await_flow());
    CHECK(direct.has_value());
    CHECK(*direct == 11);
}

std::size_t measure_append_allocations(std::size_t& run_allocations) {
    auto source = source_value(1);
    auto pipeline = mx::flow(std::move(source));

    allocation_probe::begin();
    auto appended = std::move(pipeline)
                        .map([](int value) { return value + 1; })
                        .map([](int value) { return value + 1; })
                        .map([](int value) { return value + 1; })
                        .map([](int value) { return value + 1; })
                        .map([](int value) { return value + 1; })
                        .map([](int value) { return value + 1; })
                        .map([](int value) { return value + 1; })
                        .map([](int value) { return value + 1; })
                        .map([](int value) { return value + 1; })
                        .map([](int value) { return value + 1; })
                        .map([](int value) { return value + 1; })
                        .map([](int value) { return value + 1; })
                        .map([](int value) { return value + 1; })
                        .map([](int value) { return value + 1; })
                        .map([](int value) { return value + 1; })
                        .map([](int value) { return value + 1; })
                        .map([](int value) { return value + 1; })
                        .map([](int value) { return value + 1; })
                        .map([](int value) { return value + 1; })
                        .map([](int value) { return value + 1; });
    const std::size_t append_allocations = allocation_probe::end();

    allocation_probe::begin();
    auto task = std::move(appended).run();
    run_allocations = allocation_probe::end();
    (void)task;
    return append_allocations;
}

void test_allocation_structure() {
    std::size_t run_allocations = 0;
    const std::size_t append_allocations = measure_append_allocations(run_allocations);
    std::printf("FLOW FUSION ALLOCATIONS: append=%zu run=%zu\n",
                append_allocations,
                run_allocations);
    // A fused flow may allocate an adapter at run, but appending stages to an
    // already-created source must not allocate one coroutine frame per stage.
    CHECK(append_allocations == 0);
    CHECK(run_allocations <= 1);
}

void run_timeout_and_cancel_local() {
    bool timeout_observed = false;
    bool timeout_started = false;
    {
        mx::LocalRuntime runtime;
        auto result = runtime.block_on(timeout_flow_root(&timeout_observed));
        CHECK(!result.has_value());
        CHECK(result.error() == std::errc::timed_out);
        timeout_started = timeout_observed;
    }
    CHECK(timeout_started);

    bool started = false;
    bool cancelled = false;
    {
        mx::LocalRuntime runtime;
        auto result = runtime.block_on(in_flight_cancel_root(&started, &cancelled));
        CHECK(!result.has_value());
        CHECK(result.error() == std::errc::operation_canceled);
    }
    CHECK(started);
    CHECK(cancelled);
}

void run_timeout_and_cancel_multiworker() {
    bool timeout_observed = false;
    bool timeout_started = false;
    {
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 4}};
        auto result = runtime.block_on(timeout_flow_root(&timeout_observed));
        CHECK(!result.has_value());
        CHECK(result.error() == std::errc::timed_out);
        timeout_started = timeout_observed;
    }
    CHECK(timeout_started);

    bool started = false;
    bool cancelled = false;
    {
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 4}};
        auto result = runtime.block_on(in_flight_cancel_root(&started, &cancelled));
        CHECK(!result.has_value());
        CHECK(result.error() == std::errc::operation_canceled);
    }
    CHECK(started);
    CHECK(cancelled);
}

int main() {
    test_heterogeneous_local();
    test_void_local();
    test_move_only_local();
    test_async_reference_lifetimes_local();
    test_error_skip_and_recover_local();
    test_tap_forwarding_lifetimes_local();
    test_laziness_and_direct_await();
    test_allocation_structure();
    run_timeout_and_cancel_local();
    run_timeout_and_cancel_multiworker();

    if (failures == 0) {
        std::printf("ALL FLOW FUSION TESTS PASSED\n");
        return 0;
    }
    std::printf("FAILED (%d)\n", failures);
    return 1;
}
