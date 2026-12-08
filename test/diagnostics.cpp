#include <muxio/muxio.hpp>

#include <cstdint>
#include <cstdio>
#include <atomic>
#include <string>
#include <string_view>
#include <thread>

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

using Snapshot = mx::diagnostics::TaskSnapshot;
using Kind = mx::diagnostics::WaitKind;

const Snapshot* find_task(const std::vector<Snapshot>& tasks, std::string_view name) {
    for (const auto& task : tasks) {
        if (std::string_view{task.label.name} == name) return &task;
    }
    return nullptr;
}

// Wait for a published, suspended state instead of guessing from wall time.
mx::task<bool> observe(std::string_view name, Kind kind) {
    for (int turn = 0; turn < 20000; ++turn) {
        const auto tasks = mx::diagnostics::live_tasks();
        const auto* task = find_task(tasks, name);
        if (task != nullptr && task->wait_kind == kind && !task->polling) co_return true;
        (void)co_await mx::yield_now();
    }
    co_return false;
}

mx::task<mx::status<mx::error_code>> waiting(mx::sync::Event& event) {
    co_return co_await event.wait();
}

mx::task<mx::status<mx::error_code>> sleeping() {
    co_return co_await mx::sleep_for(1h);
}

mx::task<mx::status<mx::error_code>> joining(mx::sync::Event& event) {
    auto child = mx::spawn(mx::diagnostics::annotate(waiting(event), "joined.child"));
    if (!child) co_return mx::fail(child.error());
    co_return co_await *child;
}

mx::task<mx::status<mx::error_code>> blocking(std::atomic<bool>& release) {
    co_return co_await mx::spawn_blocking([&release] {
        release.wait(false, std::memory_order_acquire);
    });
}

mx::task<mx::status<mx::error_code>> accepting(mx::io::net::TcpListener& listener) {
    auto accepted = co_await listener.accept();
    if (!accepted) co_return mx::fail(accepted.error());
    co_return {};
}

template <typename Receiver>
    requires requires(Receiver& receiver) { receiver.recv(); }
mx::task<mx::status<mx::error_code>> receiving(Receiver& receiver) {
    auto value = co_await receiver.recv();
    if (!value) co_return mx::fail(value.error());
    co_return {};
}

mx::task<mx::status<mx::error_code>> changed(mx::channel::watch::Receiver<int>& receiver) {
    co_return co_await receiver.changed();
}

mx::task<bool> channel_case() {
    auto oneshot = mx::channel::make_oneshot<int>();
    auto bounded = mx::channel::make_bounded<int>(1);
    auto unbounded = mx::channel::make_unbounded<int>();
    auto watch = mx::channel::make_watch<int>(1);
    auto broadcast = mx::channel::make_broadcast<int>(1);
    if (!oneshot || !bounded || !unbounded || !watch || !broadcast) co_return false;
    std::vector<mx::JoinHandle<mx::status<mx::error_code>>> children;
    bool ok = true;
    auto submit = [&](mx::task<mx::status<mx::error_code>> task) {
        auto admitted = mx::spawn(std::move(task));
        if (!admitted) { ok = false; return; }
        children.push_back(std::move(*admitted));
    };
    submit(mx::diagnostics::annotate(receiving(oneshot->receiver), "oneshot"));
    submit(mx::diagnostics::annotate(receiving(bounded->receiver), "bounded"));
    submit(mx::diagnostics::annotate(receiving(unbounded->receiver), "unbounded"));
    submit(mx::diagnostics::annotate(changed(watch->receiver), "watch"));
    submit(mx::diagnostics::annotate(receiving(broadcast->receiver), "broadcast"));
    for (auto name : {"oneshot", "bounded", "unbounded", "watch", "broadcast"}) {
        ok = (co_await observe(name, Kind::channel)) && ok;
    }
    for (auto& child : children) child.cancel();
    for (auto& child : children) {
        auto result = co_await child;
        ok = ok && !result && result.error() == std::errc::operation_canceled;
    }
    co_return ok;
}

template <mx::Scheduler S>
mx::task<bool> interface_case(mx::Runtime<S>& runtime, mx::LocalRuntime& other) {
    auto bound = mx::io::net::TcpListener::bind(0);
    if (!bound) co_return false;
    mx::sync::Event event;
    std::atomic<bool> release{false};
    std::vector<mx::JoinHandle<mx::status<mx::error_code>>> children;
    bool ok = true;
    // Labels copy temporary storage and do not add a wrapper coroutine.
    auto submit = [&](mx::task<mx::status<mx::error_code>> task) {
        auto child = mx::spawn(std::move(task));
        if (!child) { ok = false; return; }
        children.push_back(std::move(*child));
    };
    submit(mx::diagnostics::annotate(sleeping(), std::string{"timer"}, 123));
    submit(mx::diagnostics::annotate(joining(event), "joining"));
    submit(mx::diagnostics::annotate(blocking(release), "blocking"));
    submit(mx::diagnostics::annotate(accepting(*bound), "accepting"));

    ok = (co_await observe("timer", Kind::timer)) && ok;
    ok = (co_await observe("joining", Kind::join)) && ok;
    ok = (co_await observe("joined.child", Kind::synchronization)) && ok;
    ok = (co_await observe("blocking", Kind::blocking)) && ok;
    ok = (co_await observe("accepting", Kind::accept)) && ok;
    const auto tasks = runtime.diagnostic_tasks();
    const auto* timer = find_task(tasks, "timer");
    const auto* join = find_task(tasks, "joining");
    const auto* child = find_task(tasks, "joined.child");
    const auto* accept = find_task(tasks, "accepting");
    ok = ok && timer && join && child && accept;
    if (timer && join && child && accept) {
        ok = ok && timer->label.correlation_id == 123 && timer->resource != 0 &&
            timer->polls > 0 && timer->last_worker != mx::diagnostics::no_worker &&
            join->resource == child->id && child->resource == reinterpret_cast<std::uintptr_t>(&event) &&
            accept->resource == static_cast<std::uintptr_t>(bound->native_handle());
        for (const auto& task : tasks) ok = ok && task.runtime_id == timer->runtime_id;
    }
    ok = ok && runtime.diagnostic_task_count() == tasks.size() &&
        other.diagnostic_tasks().empty() && other.diagnostic_task_count() == 0;
    // Cancel all accepted children and drain before borrowed state dies.
    release.store(true, std::memory_order_release);
    release.notify_all();
    for (auto& handle : children) handle.cancel();
    for (auto& handle : children) (void)co_await handle;
    ok = ok && runtime.diagnostic_task_count() == 1;
    co_return ok;
}

struct SlowPollCapture {
    std::atomic<unsigned> calls{0};
    std::atomic<bool> matched{false};
};

void capture_poll(void* context, const mx::SlowPollInfo& info) noexcept {
    auto& capture = *static_cast<SlowPollCapture*>(context);
    capture.calls.fetch_add(1, std::memory_order_relaxed);
    if (std::string_view{info.task.label.name} == "detached" &&
        info.task.label.correlation_id == 789 && info.task.id != 0 && info.elapsed_ns > 0) {
        capture.matched.store(true, std::memory_order_relaxed);
    }
}

mx::task<void> ready() { co_return {}; }
mx::task<bool> self_destroy_case() {
    const auto detached = mx::detach(mx::diagnostics::annotate(ready(), "detached", 789));
    co_return detached.has_value();
}

void concurrent_snapshots() {
    mx::LocalRuntime first;
    mx::LocalRuntime second;
    mx::sync::Event release_first;
    mx::sync::Event release_second;
    bool first_ok = false;
    bool second_ok = false;
    std::thread a{[&] {
        const auto result = first.block_on(mx::diagnostics::annotate(waiting(release_first), "first"));
        first_ok = result.has_value();
    }};
    std::thread b{[&] {
        const auto result = second.block_on(mx::diagnostics::annotate(waiting(release_second), "second"));
        second_ok = result.has_value();
    }};
    bool isolated = false;
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (std::chrono::steady_clock::now() < deadline) {
        const auto one = first.diagnostic_tasks();
        const auto two = second.diagnostic_tasks();
        (void)first.metrics(); // includes the first-block_on publication boundary
        (void)second.metrics();
        if (one.size() == 1 && two.size() == 1 &&
            one[0].wait_kind == Kind::synchronization && two[0].wait_kind == Kind::synchronization) {
            isolated = std::string_view{one[0].label.name} == "first" &&
                std::string_view{two[0].label.name} == "second" && one[0].id != two[0].id &&
                one[0].runtime_id != two[0].runtime_id;
            break;
        }
        std::this_thread::yield();
    }
    release_first.set();
    release_second.set();
    // Race the registry with completion/removal without retaining frame pointers.
    for (int turn = 0; turn < 128; ++turn) {
        (void)first.diagnostic_tasks();
        (void)second.diagnostic_task_count();
    }
    a.join();
    b.join();
    CHECK(isolated);
    CHECK(first_ok && second_ok);
    CHECK(first.diagnostic_tasks().empty() && second.diagnostic_tasks().empty());
}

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
    auto child_admission = mx::spawn(suspended_child(await_line));
    if (!child_admission) co_return mx::fail(child_admission.error());
    auto child = std::move(*child_admission);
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

    co_await std::move(child);
    // Child unregisters at completion; only the running root remains.
    if (mx::diagnostics::live_task_count() != 1) {
        co_return false;
    }
    co_return true;
}

} // namespace

int main() {
    concurrent_snapshots();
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

    {
        mx::LocalRuntime runtime;
        mx::LocalRuntime other;
        const auto result = runtime.block_on(interface_case(runtime, other));
        CHECK(result && *result);
        CHECK(runtime.diagnostic_tasks().empty());
    }
    {
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 3}};
        mx::LocalRuntime other;
        const auto result = runtime.block_on(interface_case(runtime, other));
        CHECK(result && *result);
        CHECK(runtime.diagnostic_tasks().empty());
    }
    {
        SlowPollCapture capture;
        mx::LocalRuntime runtime;
        runtime.set_slow_poll_hook(1ns, &capture_poll, &capture);
        const auto result = runtime.block_on(self_destroy_case());
        CHECK(result && *result);
        CHECK(capture.calls.load() > 0);
        CHECK(capture.matched.load());
    }
    {
        mx::LocalRuntime runtime;
        const auto result = runtime.block_on(channel_case());
        CHECK(result && *result);
    }
    {
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 3}};
        const auto result = runtime.block_on(channel_case());
        CHECK(result && *result);
    }

    if (failures == 0) {
        std::puts("ALL DIAGNOSTICS TESTS PASSED");
        return 0;
    }
    return 1;
}
