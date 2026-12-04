#pragma once

#include <atomic>
#include <cassert>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <utility>
#include <vector>

#include <muxio/core/config.hpp>
#include <muxio/core/error.hpp>
#include <muxio/core/waker.hpp>

namespace muxio {

/// Intrusive timer node. Lives inside the awaiting coroutine frame, so arming
/// and disarming a timer never allocates. `index` is maintained by the owning
/// sharded queue.
struct TimerEntry {
    static constexpr std::size_t npos = static_cast<std::size_t>(-1);

    std::uint64_t deadline_ns = 0;
    std::size_t index = npos;
    Waker waker{};
    error_code error{};
    /// True between detaching the node from the heap and the completion of
    /// waker.wake(). Guarded by the owning shard mutex; remove() waits on it so
    /// a cancelled awaiter cannot reclaim the callback's context mid-wake.
    bool firing = false;
};

/// Indexed binary min-heap over `TimerEntry*`.
///
/// `index` is maintained on every sift so that removal is O(log n) instead of
/// O(n); this is what makes cancellation cheap. The heap vector itself grows on
/// push, so arming a timer is not unconditionally allocation-free; only
/// steady-state insertion/removal after capacity is reserved is. Allocation
/// failure terminates under the process-wide OOM policy.
class TimerQueue {
public:
    static constexpr std::size_t npos = TimerEntry::npos;

    void push(TimerEntry* e) noexcept {
        assert(e->index == npos);
        e->index = heap_.size();
        heap_.push_back(e);
        sift_up(e->index);
    }

    void remove(TimerEntry* e) noexcept {
        const std::size_t i = e->index;
        if (i == npos) {
            return;
        }
        e->index = npos;
        const std::size_t last = heap_.size() - 1;
        if (i != last) {
            heap_[i] = heap_[last];
            heap_[i]->index = i;
            heap_.pop_back();
            sift_down(i);
            sift_up(i);
        } else {
            heap_.pop_back();
        }
    }

    [[nodiscard]] bool empty() const noexcept { return heap_.empty(); }

    [[nodiscard]] std::uint64_t next_deadline_ns() const noexcept {
        return heap_.empty() ? UINT64_MAX : heap_.front()->deadline_ns;
    }

    /// Detach the earliest timer whose deadline is `<= now_ns`.
    [[nodiscard]] TimerEntry* pop_expired(std::uint64_t now_ns) noexcept {
        if (heap_.empty() || heap_.front()->deadline_ns > now_ns) {
            return nullptr;
        }
        TimerEntry* e = heap_.front();
        remove(e);
        return e;
    }

private:
    void sift_up(std::size_t i) noexcept {
        while (i > 0) {
            const std::size_t parent = (i - 1) / 2;
            if (heap_[parent]->deadline_ns <= heap_[i]->deadline_ns) {
                break;
            }
            std::swap(heap_[parent], heap_[i]);
            heap_[parent]->index = parent;
            heap_[i]->index = i;
            i = parent;
        }
    }

    void sift_down(std::size_t i) noexcept {
        const std::size_t n = heap_.size();
        for (;;) {
            const std::size_t l = 2 * i + 1;
            const std::size_t r = 2 * i + 2;
            std::size_t m = i;
            if (l < n && heap_[l]->deadline_ns < heap_[m]->deadline_ns) {
                m = l;
            }
            if (r < n && heap_[r]->deadline_ns < heap_[m]->deadline_ns) {
                m = r;
            }
            if (m == i) {
                break;
            }
            std::swap(heap_[m], heap_[i]);
            heap_[m]->index = m;
            heap_[i]->index = i;
            i = m;
        }
    }

    std::vector<TimerEntry*> heap_;
};

/// Sharded timer store. Every shard owns a heap and a mutex, so arming and
/// cancelling a timer never needs a reactor round trip and never spins waiting
/// for another thread. The reactor only takes a shard when it fires entries.
class TimerShards {
public:
    static constexpr std::size_t shard_count = 16;

    void push(TimerEntry* e) noexcept {
        const std::size_t index = shard_for(e);
        std::lock_guard lock{shards_[index].mutex};
        e->error = shards_[index].error;
        if (e->error) e->deadline_ns = 0;
        shards_[index].queue.push(e);
    }

    void remove(TimerEntry* e) noexcept {
        if (e == nullptr) {
            return;
        }
        // The shard is derived from the node address, so removal never depends
        // on a cross-thread publication field.
        Shard& shard = shards_[shard_for(e)];
        std::unique_lock lock{shard.mutex};
        if (e->index != TimerEntry::npos) {
            shard.queue.remove(e);
            return;
        }
        // The reactor already popped this node and may be inside wake(). The
        // callback context lives in the awaiting frame, so retirement must wait
        // until wake() returns rather than letting the frame be reclaimed.
        if (e->firing) {
            shard.retired.wait(lock, [e] { return !e->firing; });
        }
    }

    [[nodiscard]] std::uint64_t next_deadline_ns() const noexcept {
        std::uint64_t next = UINT64_MAX;
        for (auto& shard : shards_) {
            std::lock_guard lock{shard.mutex};
            if (const std::uint64_t deadline = shard.queue.next_deadline_ns();
                deadline < next) {
                next = deadline;
            }
        }
        return next;
    }

    /// Fire every timer whose deadline is `<= now_ns`. Wakers run without any
    /// shard lock held, so a wake may arm or cancel another timer immediately.
    /// `firing` is published before the lock is released and cleared only after
    /// wake() returns; remove() uses it as a callback-retirement fence.
    void fire_expired(std::uint64_t now_ns) noexcept {
        for (auto& shard : shards_) {
            for (;;) {
                TimerEntry* entry = nullptr;
                {
                    std::lock_guard lock{shard.mutex};
                    entry = shard.queue.pop_expired(now_ns);
                    if (entry != nullptr) {
                        entry->firing = true;
                    }
                }
                if (entry == nullptr) {
                    break;
                }
                entry->waker.wake();
                {
                    std::lock_guard lock{shard.mutex};
                    entry->firing = false;
                }
                shard.retired.notify_all();
            }
        }
    }

    /// Poison admission and retire existing timers through their ordinary
    /// callback fence. The callback can distinguish service failure from expiry.
    void fail_all(error_code error) noexcept {
        for (auto& shard : shards_) {
            std::lock_guard lock{shard.mutex};
            shard.error = error;
        }
        for (auto& shard : shards_) {
            for (;;) {
                TimerEntry* entry;
                {
                    std::lock_guard lock{shard.mutex};
                    entry = shard.queue.pop_expired(UINT64_MAX);
                    if (entry != nullptr) {
                        entry->error = error;
                        entry->firing = true;
                    }
                }
                if (entry == nullptr) break;
                entry->waker.wake();
                {
                    std::lock_guard lock{shard.mutex};
                    entry->firing = false;
                }
                shard.retired.notify_all();
            }
        }
    }

private:
    struct Shard {
        mutable std::mutex mutex;
        std::condition_variable retired;
        TimerQueue queue;
        error_code error{};
    };

    [[nodiscard]] static std::size_t shard_for(const TimerEntry* e) noexcept {
        const auto value = reinterpret_cast<std::uintptr_t>(e);
        return (value >> 6) % shard_count;
    }

    Shard shards_[shard_count];
};

} // namespace muxio
