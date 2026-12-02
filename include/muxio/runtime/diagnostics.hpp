#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <source_location>
#include <vector>

namespace muxio::detail {

#if defined(MUXIO_DIAGNOSTICS)

/// Diagnostic payload embedded in every TaskControl when MUXIO_DIAGNOSTICS is
/// enabled. Task creation and every await site are recorded under one registry
/// lock; this mode is explicitly not allocation-free and must stay opt-in.
struct TaskDiagnostics {
    std::uint64_t id = 0;
    std::source_location created{};
    std::source_location awaited{};
    TaskDiagnostics* next = nullptr;
    bool registered = false;

    void register_task(std::source_location location) noexcept;
    void update_awaited(std::source_location location) noexcept;
    void unregister_task() noexcept;
};

namespace task_diagnostics {

[[nodiscard]] inline auto registry_mutex() noexcept -> std::mutex& {
    static std::mutex mutex;
    return mutex;
}

[[nodiscard]] inline auto registry_head() noexcept -> TaskDiagnostics*& {
    static TaskDiagnostics* head = nullptr;
    return head;
}

[[nodiscard]] inline auto next_task_id() noexcept -> std::uint64_t {
    static std::atomic<std::uint64_t> next{1};
    return next.fetch_add(1, std::memory_order_relaxed);
}

} // namespace task_diagnostics

inline void TaskDiagnostics::register_task(std::source_location location) noexcept {
    id = task_diagnostics::next_task_id();
    created = location;
    awaited = location;
    std::lock_guard lock{task_diagnostics::registry_mutex()};
    next = task_diagnostics::registry_head();
    task_diagnostics::registry_head() = this;
    registered = true;
}

inline void TaskDiagnostics::update_awaited(std::source_location location) noexcept {
    std::lock_guard lock{task_diagnostics::registry_mutex()};
    awaited = location;
}

inline void TaskDiagnostics::unregister_task() noexcept {
    std::lock_guard lock{task_diagnostics::registry_mutex()};
    if (!registered) {
        return;
    }
    registered = false;
    auto** link = &task_diagnostics::registry_head();
    while (*link != nullptr && *link != this) {
        link = &(*link)->next;
    }
    if (*link == this) {
        *link = next;
    }
    next = nullptr;
}

#else

/// Diagnostics disabled: the hooks stay inline no-ops so TaskControl and the
/// promise code have a single shape in both build modes.
struct TaskDiagnostics {
    void register_task(std::source_location) noexcept {}
    void update_awaited(std::source_location) noexcept {}
    void unregister_task() noexcept {}
};

#endif

} // namespace muxio::detail

namespace muxio::diagnostics {

inline constexpr bool enabled =
#if defined(MUXIO_DIAGNOSTICS)
    true;
#else
    false;
#endif

/// One live task in a diagnostic snapshot.
struct TaskSnapshot {
    std::uint64_t id = 0;
    std::source_location created{};
    std::source_location awaited{};
};

#if defined(MUXIO_DIAGNOSTICS)

/// Snapshot every task currently registered with the runtime.
[[nodiscard]] inline auto live_tasks() -> std::vector<TaskSnapshot> {
    std::vector<TaskSnapshot> tasks;
    std::lock_guard lock{detail::task_diagnostics::registry_mutex()};
    for (auto* task = detail::task_diagnostics::registry_head(); task != nullptr;
         task = task->next) {
        tasks.push_back(TaskSnapshot{task->id, task->created, task->awaited});
    }
    return tasks;
}

[[nodiscard]] inline auto live_task_count() -> std::size_t {
    std::lock_guard lock{detail::task_diagnostics::registry_mutex()};
    std::size_t count = 0;
    for (auto* task = detail::task_diagnostics::registry_head(); task != nullptr;
         task = task->next) {
        ++count;
    }
    return count;
}

#else

/// Diagnostics compiled out: the API remains available but always empty.
[[nodiscard]] inline auto live_tasks() -> std::vector<TaskSnapshot> { return {}; }

[[nodiscard]] inline auto live_task_count() -> std::size_t { return 0; }

#endif

} // namespace muxio::diagnostics
