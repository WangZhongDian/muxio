#pragma once

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <vector>

#include <muxio/core/config.hpp>
#include <muxio/core/waker.hpp>

namespace muxio {

/// Intrusive timer node. Lives inside the awaiting coroutine frame, so arming
/// and disarming a timer never allocates.
struct TimerEntry {
    std::uint64_t deadline_ns = 0;
    std::size_t index = static_cast<std::size_t>(-1);
    Waker waker{};
    std::atomic<TimerEntry*> next_{nullptr};
    std::atomic<bool> command_done_{true};
    bool remove_command_ = false;
};

/// Indexed binary min-heap over `TimerEntry*`.
///
/// `index` is maintained on every sift so that removal is O(log n) instead of
/// O(n); this is what makes cancellation cheap.
class TimerQueue {
public:
    static constexpr std::size_t npos = static_cast<std::size_t>(-1);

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

    /// Fire every timer whose deadline is `<= now_ns`. Returns true if at least
    /// one timer fired.
    bool fire_expired(std::uint64_t now_ns) noexcept {
        bool fired = false;
        while (!heap_.empty() && heap_.front()->deadline_ns <= now_ns) {
            TimerEntry* e = heap_.front();
            remove(e);
            e->waker.wake();
            fired = true;
        }
        return fired;
    }

    [[nodiscard]] bool empty() const noexcept { return heap_.empty(); }

    [[nodiscard]] std::uint64_t next_deadline_ns() const noexcept {
        return heap_.empty() ? UINT64_MAX : heap_.front()->deadline_ns;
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

} // namespace muxio
