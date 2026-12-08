#pragma once

#include <cstddef>
#include <cstdint>
#include <source_location>
#include <string_view>
#include <vector>

#include <muxio/core/config.hpp>

#if MUXIO_DIAGNOSTICS
#  include <atomic>
#  include <mutex>
#endif

namespace muxio::diagnostics {

inline constexpr bool enabled = MUXIO_DIAGNOSTICS != 0;
inline constexpr std::size_t no_worker = static_cast<std::size_t>(-1);

/// none means unannotated, not runnable. Consult awaited for custom awaiters.
enum class WaitKind : std::uint8_t {
    none, read, write, accept, connect, readiness, timer, join, blocking,
    file_open, file_read, file_write, file_sync, synchronization, channel
};

[[nodiscard]] inline constexpr auto wait_kind_name(WaitKind kind) noexcept
    -> std::string_view {
    switch (kind) {
    case WaitKind::none: return "none";
    case WaitKind::read: return "read";
    case WaitKind::write: return "write";
    case WaitKind::accept: return "accept";
    case WaitKind::connect: return "connect";
    case WaitKind::readiness: return "readiness";
    case WaitKind::timer: return "timer";
    case WaitKind::join: return "join";
    case WaitKind::blocking: return "blocking";
    case WaitKind::file_open: return "file_open";
    case WaitKind::file_read: return "file_read";
    case WaitKind::file_write: return "file_write";
    case WaitKind::file_sync: return "file_sync";
    case WaitKind::synchronization: return "synchronization";
    case WaitKind::channel: return "channel";
    }
    return "none";
}

/// Owned, bounded business metadata: safe after the caller's string dies.
struct TaskLabel {
    char name[48]{};
    std::uint64_t correlation_id = 0;
};

/// One independently scheduled root, including its currently nested await.
/// runtime_id/resource are opaque identities, never pointers to dereference.
struct TaskSnapshot {
    std::uint64_t id = 0;
    std::source_location created{};
    std::source_location awaited{};
    WaitKind wait_kind = WaitKind::none;
    std::uintptr_t resource = 0;
    std::uintptr_t runtime_id = 0;
    TaskLabel label{};
    std::size_t last_worker = no_worker;
    std::uint64_t polls = 0;
    bool polling = false;
};

} // namespace muxio::diagnostics

namespace muxio::detail {

#if MUXIO_DIAGNOSTICS

/// Only diagnostic builds contain the registry, payload, locks and hooks.
struct TaskDiagnostics : diagnostics::TaskSnapshot {
    TaskDiagnostics* next = nullptr;
    TaskDiagnostics* previous = nullptr;
    bool registered = false;

    void register_task(std::source_location location, std::uintptr_t runtime,
                       diagnostics::TaskLabel task_label) noexcept;
    void update_awaited(std::source_location location) noexcept;
    void update_wait(diagnostics::WaitKind kind, std::uintptr_t resource) noexcept;
    void begin_poll(std::size_t worker) noexcept;
    void end_poll() noexcept;
    void unregister_task() noexcept;
    [[nodiscard]] auto snapshot() const noexcept -> diagnostics::TaskSnapshot;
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

inline void TaskDiagnostics::register_task(std::source_location location,
                                          std::uintptr_t runtime,
                                          diagnostics::TaskLabel task_label) noexcept {
    id = task_diagnostics::next_task_id();
    created = awaited = location;
    runtime_id = runtime;
    label = task_label;
    std::lock_guard lock{task_diagnostics::registry_mutex()};
    next = task_diagnostics::registry_head();
    if (next != nullptr) next->previous = this;
    task_diagnostics::registry_head() = this;
    registered = true;
}

inline void TaskDiagnostics::update_awaited(std::source_location location) noexcept {
    std::lock_guard lock{task_diagnostics::registry_mutex()};
    awaited = location;
    wait_kind = diagnostics::WaitKind::none;
    resource = 0;
}

inline void TaskDiagnostics::update_wait(diagnostics::WaitKind kind,
                                        std::uintptr_t native_resource) noexcept {
    std::lock_guard lock{task_diagnostics::registry_mutex()};
    wait_kind = kind;
    resource = native_resource;
}

inline void TaskDiagnostics::begin_poll(std::size_t worker) noexcept {
    std::lock_guard lock{task_diagnostics::registry_mutex()};
    last_worker = worker;
    ++polls;
    polling = true;
}

inline void TaskDiagnostics::end_poll() noexcept {
    std::lock_guard lock{task_diagnostics::registry_mutex()};
    polling = false;
}

inline auto TaskDiagnostics::snapshot() const noexcept -> diagnostics::TaskSnapshot {
    std::lock_guard lock{task_diagnostics::registry_mutex()};
    return *this;
}

inline void TaskDiagnostics::unregister_task() noexcept {
    std::lock_guard lock{task_diagnostics::registry_mutex()};
    if (!registered) return;
    registered = false;
    if (previous != nullptr) previous->next = next;
    else task_diagnostics::registry_head() = next;
    if (next != nullptr) next->previous = previous;
    next = previous = nullptr;
}

#endif

} // namespace muxio::detail

namespace muxio::diagnostics {

/// runtime_id == 0 selects the process-wide view. Snapshot copies own their
/// data; formatting, logging and export happen outside the registry lock.
[[nodiscard]] inline auto live_tasks(std::uintptr_t runtime_id = 0)
    -> std::vector<TaskSnapshot> {
#if MUXIO_DIAGNOSTICS
    std::vector<TaskSnapshot> tasks;
    std::lock_guard lock{detail::task_diagnostics::registry_mutex()};
    for (auto* task = detail::task_diagnostics::registry_head(); task != nullptr;
         task = task->next) {
        if (runtime_id == 0 || task->runtime_id == runtime_id) tasks.push_back(*task);
    }
    return tasks;
#else
    (void)runtime_id;
    return {};
#endif
}

[[nodiscard]] inline auto live_task_count(std::uintptr_t runtime_id = 0) -> std::size_t {
#if MUXIO_DIAGNOSTICS
    std::lock_guard lock{detail::task_diagnostics::registry_mutex()};
    std::size_t count = 0;
    for (auto* task = detail::task_diagnostics::registry_head(); task != nullptr;
         task = task->next) {
        if (runtime_id == 0 || task->runtime_id == runtime_id) ++count;
    }
    return count;
#else
    (void)runtime_id;
    return 0;
#endif
}

} // namespace muxio::diagnostics
