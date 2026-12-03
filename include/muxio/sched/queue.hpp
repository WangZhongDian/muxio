#pragma once

#include <atomic>
#include <cstddef>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

#include <muxio/core/runnable.hpp>

namespace muxio::detail {

class IntrusiveQueue {
public:
    void push(Runnable* r) noexcept {
        r->next_.store(nullptr, std::memory_order_relaxed);
        if (tail_ != nullptr) {
            tail_->next_.store(r, std::memory_order_relaxed);
        } else {
            head_ = r;
        }
        tail_ = r;
    }

    [[nodiscard]] Runnable* pop() noexcept {
        Runnable* r = head_;
        if (r != nullptr) {
            head_ = r->next_.load(std::memory_order_relaxed);
            if (head_ == nullptr) {
                tail_ = nullptr;
            }
            r->next_.store(nullptr, std::memory_order_relaxed);
        }
        return r;
    }

    [[nodiscard]] bool empty() const noexcept { return head_ == nullptr; }

    [[nodiscard]] std::size_t size() const noexcept {
        std::size_t count = 0;
        for (Runnable* r = head_; r != nullptr; r = r->next_.load(std::memory_order_relaxed)) {
            ++count;
        }
        return count;
    }

private:
    Runnable* head_ = nullptr;
    Runnable* tail_ = nullptr;
};

template <typename N>
concept MpscNode = requires(N& node, N* next) {
    node.next_.store(next, std::memory_order_relaxed);
    { node.next_.load(std::memory_order_acquire) } -> std::convertible_to<N*>;
};

/// Dmitry Vyukov's intrusive MPSC queue. Producers never take a lock. A
/// consumer-side flag permits any idle worker to drain the injection queue.
template <MpscNode Node>
class MpscQueue {
public:
    MpscQueue() noexcept { stub_.next_.store(nullptr, std::memory_order_relaxed); }

    void push(Node* r) noexcept {
        r->next_.store(nullptr, std::memory_order_relaxed);
        Node* previous = head_.exchange(r, std::memory_order_acq_rel);
        previous->next_.store(r, std::memory_order_release);
    }

    [[nodiscard]] Node* pop() noexcept {
        while (consumer_.test_and_set(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        Node* result = pop_locked();
        consumer_.clear(std::memory_order_release);
        return result;
    }

private:
    [[nodiscard]] Node* pop_locked() noexcept {
        Node* tail = tail_;
        Node* next = tail->next_.load(std::memory_order_acquire);
        if (tail == &stub_) {
            if (next == nullptr) {
                return nullptr;
            }
            tail_ = next;
            tail = next;
            next = tail->next_.load(std::memory_order_acquire);
        }
        if (next != nullptr) {
            tail_ = next;
            tail->next_.store(nullptr, std::memory_order_relaxed);
            return tail;
        }
        if (head_.load(std::memory_order_acquire) != tail) {
            return nullptr;
        }
        // Reinsert the stub behind the last element so that element can be
        // unlinked without waiting for another producer.
        push(&stub_);
        next = tail->next_.load(std::memory_order_acquire);
        if (next != nullptr) {
            tail_ = next;
            tail->next_.store(nullptr, std::memory_order_relaxed);
            return tail;
        }
        return nullptr;
    }

    Node stub_{};
    std::atomic<Node*> head_{&stub_};
    Node* tail_ = &stub_;
    std::atomic_flag consumer_ = ATOMIC_FLAG_INIT;
};

using InjectionQueue = MpscQueue<Runnable>;

/// Bounded Chase-Lev deque. Only the owner calls push/pop; thieves call steal.
/// Capacity is fixed at scheduler construction and storage is reused.
class WorkDeque {
public:
    explicit WorkDeque(std::size_t capacity)
        : capacity_(capacity < 2 ? 2 : capacity),
          slots_(std::make_unique<std::atomic<Runnable*>[]>(capacity_)) {
        for (std::size_t i = 0; i < capacity_; ++i) {
            slots_[i].store(nullptr, std::memory_order_relaxed);
        }
    }

    WorkDeque(const WorkDeque&) = delete;
    WorkDeque& operator=(const WorkDeque&) = delete;

    [[nodiscard]] bool push(Runnable* r) noexcept {
        const std::size_t bottom = bottom_.load(std::memory_order_relaxed);
        const std::size_t top = top_.load(std::memory_order_acquire);
        if (bottom - top >= capacity_) {
            return false;
        }
        slots_[bottom % capacity_].store(r, std::memory_order_relaxed);
        bottom_.store(bottom + 1, std::memory_order_release);
        return true;
    }

    [[nodiscard]] Runnable* pop() noexcept {
        const std::size_t bottom = bottom_.load(std::memory_order_relaxed);
        if (bottom == 0) {
            return nullptr;
        }
        const std::size_t candidate = bottom - 1;
        bottom_.store(candidate, std::memory_order_relaxed);
        std::atomic_thread_fence(std::memory_order_seq_cst);
        std::size_t top = top_.load(std::memory_order_acquire);
        if (top > candidate) {
            bottom_.store(bottom, std::memory_order_relaxed);
            return nullptr;
        }

        Runnable* r = slots_[candidate % capacity_].load(std::memory_order_relaxed);
        if (top == candidate) {
            if (!top_.compare_exchange_strong(top, top + 1, std::memory_order_seq_cst,
                                              std::memory_order_relaxed)) {
                r = nullptr;
            }
            bottom_.store(bottom, std::memory_order_relaxed);
        }
        return r;
    }

    [[nodiscard]] Runnable* steal() noexcept {
        std::size_t top = top_.load(std::memory_order_acquire);
        std::atomic_thread_fence(std::memory_order_seq_cst);
        const std::size_t bottom = bottom_.load(std::memory_order_acquire);
        if (top >= bottom) {
            return nullptr;
        }
        Runnable* r = slots_[top % capacity_].load(std::memory_order_acquire);
        if (!top_.compare_exchange_strong(top, top + 1, std::memory_order_acq_rel,
                                          std::memory_order_acquire)) {
            return nullptr;
        }
        return r;
    }

    /// Approximate depth for metrics; only the owner mutates either index.
    [[nodiscard]] std::size_t size() const noexcept {
        const std::size_t bottom = bottom_.load(std::memory_order_acquire);
        const std::size_t top = top_.load(std::memory_order_acquire);
        return bottom > top ? bottom - top : 0;
    }

private:
    std::size_t capacity_;
    std::unique_ptr<std::atomic<Runnable*>[]> slots_;
    alignas(cache_line_size) std::atomic<std::size_t> top_{0};
    alignas(cache_line_size) std::atomic<std::size_t> bottom_{0};
};

} // namespace muxio::detail
