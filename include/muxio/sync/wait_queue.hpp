#pragma once

#include <cassert>
#include <coroutine>
#include <cstddef>

#include <muxio/core/concepts.hpp>
#include <muxio/core/waker.hpp>

namespace muxio::sync::detail {

/// Intrusive waiter stored in the awaiting coroutine frame. WaitQueue never
/// owns the node, and unlinking on awaiter destruction is O(1).
struct WaitNode {
    WaitNode* prev = nullptr;
    WaitNode* next = nullptr;
    void* state = nullptr;
    void (*cancel)(void*, WaitNode&) noexcept = nullptr;
    Waker waker{};
    bool linked = false;
    bool granted = false;
};

class WaitQueue {
public:
    WaitQueue() noexcept = default;
    WaitQueue(const WaitQueue&) = delete;
    WaitQueue& operator=(const WaitQueue&) = delete;
    ~WaitQueue() { assert(empty()); }

    [[nodiscard]] bool empty() const noexcept { return head_ == nullptr; }
    [[nodiscard]] std::size_t size() const noexcept { return size_; }

    void push_back(WaitNode& node) noexcept {
        assert(!node.linked);
        node.linked = true;
        node.prev = tail_;
        node.next = nullptr;
        if (tail_ != nullptr) {
            tail_->next = &node;
        } else {
            head_ = &node;
        }
        tail_ = &node;
        ++size_;
    }

    void erase(WaitNode& node) noexcept {
        if (!node.linked) {
            return;
        }
        if (node.prev != nullptr) {
            node.prev->next = node.next;
        } else {
            head_ = node.next;
        }
        if (node.next != nullptr) {
            node.next->prev = node.prev;
        } else {
            tail_ = node.prev;
        }
        clear(node);
        --size_;
    }

    [[nodiscard]] WaitNode& front() const noexcept {
        assert(head_ != nullptr);
        return *head_;
    }

    void pop_front() noexcept {
        assert(head_ != nullptr);
        erase(*head_);
    }

    void wake_one() noexcept {
        if (empty()) {
            return;
        }
        auto& node = front();
        pop_front();
        node.waker.wake();
    }

    void wake_all() noexcept {
        while (!empty()) {
            wake_one();
        }
    }

private:
    static void clear(WaitNode& node) noexcept {
        node.prev = nullptr;
        node.next = nullptr;
        node.state = nullptr;
        node.cancel = nullptr;
        node.waker = {};
        node.linked = false;
        node.granted = false;
    }

    WaitNode* head_ = nullptr;
    WaitNode* tail_ = nullptr;
    std::size_t size_ = 0;
};

/// Base for a primitive's custom awaiter. Awaiter destruction is the
/// cancellation hook, including destruction before await_ready is called.
template <typename Derived, typename Owner>
class WaitAwaitableBase {
public:
    explicit WaitAwaitableBase(Owner& owner) noexcept : owner_(owner) {}
    WaitAwaitableBase(const WaitAwaitableBase&) = delete;
    WaitAwaitableBase& operator=(const WaitAwaitableBase&) = delete;

    [[nodiscard]] bool await_ready() { return static_cast<Derived*>(this)->acquire(); }

    template <typename Promise>
        requires PromiseWithWaker<Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        node_.waker = h.promise().waker();
        static_cast<Derived*>(this)->enqueue();
        assert(node_.linked);
        return true;
    }

    void await_resume() const noexcept { node_.cancel = nullptr; }

    ~WaitAwaitableBase() {
        if (node_.cancel != nullptr) {
            node_.cancel(node_.state, node_);
        }
    }

protected:
    Owner& owner_;
    WaitNode node_{};
};

} // namespace muxio::sync::detail
