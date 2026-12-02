#include <muxio/muxio.hpp>

#include <cstdint>
#include <cstdio>
#include <string_view>

namespace mx = muxio;
using namespace std::chrono_literals;

static int failures = 0;
#define CHECK(value)                                                            \
    do {                                                                        \
        if (!(value)) {                                                         \
            std::printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #value);        \
            ++failures;                                                         \
        }                                                                       \
    } while (false)

static_assert(mx::diagnostics::enabled,
              "diagnostics_test must be compiled with MUXIO_DIAGNOSTICS");

namespace {

mx::task<void> suspended_child(std::uint32_t& await_line) {
    await_line = __LINE__ + 1;
    auto slept = co_await mx::sleep_for(20ms);
    (void)slept;
    co_return {};
}

bool same_file(std::string_view name) {
    return name.ends_with("diagnostics.cpp");
}

mx::task<mx::expected<bool, mx::error_code>> snapshot_case(
    std::uint32_t& child_line, std::uint32_t& await_line) {
    child_line = __LINE__ + 1;
    auto child = mx::spawn(suspended_child(await_line));
    if (!child) {
        co_return mx::fail(std::errc::state_not_recoverable);
    }
    // Let the child reach its sleep and suspend.
    auto slept = co_await mx::sleep_for(1ms);
    if (!slept) {
        co_return mx::fail(slept.error());
    }

    const auto tasks = mx::diagnostics::live_tasks();
    if (tasks.size() < 2) {
        co_return false;
    }
    bool found = false;
    for (const auto& task : tasks) {
        if (same_file(task.created.file_name()) && task.created.line() == child_line) {
            found = same_file(task.awaited.file_name()) &&
                    task.awaited.line() == await_line;
        }
    }
    if (!found) {
        co_return false;
    }
    if (mx::diagnostics::live_task_count() < 2) {
        co_return false;
    }

    auto joined = co_await std::move(*child);
    if (!joined) {
        co_return mx::fail(joined.error());
    }
    // Child unregisters at completion; only the running root remains.
    if (mx::diagnostics::live_task_count() != 1) {
        co_return false;
    }
    co_return true;
}

} // namespace

int main() {
    std::uint32_t child_line = 0;
    std::uint32_t await_line = 0;
    {
        mx::LocalRuntime runtime;
        auto result = runtime.block_on(snapshot_case(child_line, await_line));
        CHECK(result.has_value());
        CHECK(result && *result);
    }
    CHECK(mx::diagnostics::live_task_count() == 0);
    CHECK(mx::diagnostics::live_tasks().empty());

    if (failures == 0) {
        std::puts("ALL DIAGNOSTICS TESTS PASSED");
        return 0;
    }
    return 1;
}
