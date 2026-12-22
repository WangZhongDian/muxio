#pragma once

#include <cstddef>
#include <memory>

namespace muxio {

class RuntimeContext;
class EventLoop;
namespace detail {
class RuntimeService;
}

inline thread_local RuntimeContext* t_runtime = nullptr;
inline thread_local void* t_scheduler = nullptr;
inline thread_local std::size_t t_worker_index = static_cast<std::size_t>(-1);
inline thread_local bool t_reactor_thread = false;
// Unlike the legacy reactor flag, identifies the exact event-batch consumer.
inline thread_local EventLoop* t_event_consumer = nullptr;

class ReactorScope {
public:
    ReactorScope() noexcept : previous_(t_reactor_thread) { t_reactor_thread = true; }
    ~ReactorScope() noexcept { t_reactor_thread = previous_; }

    ReactorScope(const ReactorScope&) = delete;
    ReactorScope& operator=(const ReactorScope&) = delete;

private:
    bool previous_;
};

class RuntimeScope {
public:
    // Definitions live in context.hpp, where RuntimeService is complete.
    explicit RuntimeScope(RuntimeContext* runtime) noexcept;
    ~RuntimeScope();

    RuntimeScope(const RuntimeScope&) = delete;
    RuntimeScope& operator=(const RuntimeScope&) = delete;

private:
    // A run worker can outlive Runtime only after close(); retaining the service
    // prevents an external handle from observing a freed controller meanwhile.
    std::shared_ptr<detail::RuntimeService> service_;
    RuntimeContext* previous_;
};

class WorkerScope {
public:
    WorkerScope(void* scheduler, std::size_t index) noexcept
        : previous_scheduler_(t_scheduler), previous_index_(t_worker_index) {
        t_scheduler = scheduler;
        t_worker_index = index;
    }
    ~WorkerScope() noexcept {
        t_scheduler = previous_scheduler_;
        t_worker_index = previous_index_;
    }

    WorkerScope(const WorkerScope&) = delete;
    WorkerScope& operator=(const WorkerScope&) = delete;

private:
    void* previous_scheduler_;
    std::size_t previous_index_;
};

} // namespace muxio
