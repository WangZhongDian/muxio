#include <muxio/sched/queue.hpp>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include <vector>

using namespace std::chrono_literals;
namespace mx = muxio;

static int failures = 0;
#define CHECK(value) do { if (!(value)) { \
    std::printf("FAIL %d: %s\n", __LINE__, #value); ++failures; } } while (false)

struct Gate {
    std::atomic<bool> armed{false};
    std::atomic<bool> entered{false};
    std::atomic<bool> released{false};

    void pause() noexcept {
        if (!armed.exchange(false, std::memory_order_acq_rel)) return;
        entered.store(true, std::memory_order_release);
        entered.notify_all();
        released.wait(false, std::memory_order_acquire);
    }
    void release() noexcept {
        released.store(true, std::memory_order_release);
        released.notify_all();
    }
};

bool wait_true(const std::atomic<bool>& value) {
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (!value.load(std::memory_order_acquire)) {
        if (std::chrono::steady_clock::now() >= deadline) return false;
        std::this_thread::yield();
    }
    return true;
}

// Instrument only the test node's atomic interface, not production queue code.
struct Node {
    struct Next {
        std::atomic<Node*> value{nullptr};
        Gate* on_load = nullptr;
        Gate* on_publish = nullptr;

        void store(Node* node, std::memory_order order) noexcept {
            if (order == std::memory_order_release && on_publish != nullptr) on_publish->pause();
            value.store(node, order);
        }
        Node* load(std::memory_order order) noexcept {
            if (on_load != nullptr) on_load->pause();
            return value.load(order);
        }
    } next_;
    unsigned id = 0;
};

void producer_link_gap() {
    mx::detail::MpscQueue<Node> queue;
    Node first;
    Node second;
    queue.push(&first);
    Gate held;
    first.next_.on_publish = &held;
    held.armed.store(true);
    std::thread producer{[&] { queue.push(&second); }};
    CHECK(wait_true(held.entered));
    // head_ moved, but first.next_ is not published: never reclaim first yet.
    CHECK(queue.pop() == nullptr);
    held.release();
    producer.join();
    CHECK(queue.pop() == &first);
    CHECK(queue.pop() == &second);
    CHECK(queue.pop() == nullptr);
}

void consumer_during_producer_link() {
    mx::detail::MpscQueue<Node> queue;
    Node first;
    Node second;
    Gate consumer_load;
    Gate producer_link;
    first.next_.on_load = &consumer_load;
    first.next_.on_publish = &producer_link;
    queue.push(&first);
    consumer_load.armed.store(true);
    Node* consumed = &first;
    std::thread consumer{[&] { consumed = queue.pop(); }};
    CHECK(wait_true(consumer_load.entered));
    producer_link.armed.store(true);
    std::thread producer{[&] { queue.push(&second); }};
    CHECK(wait_true(producer_link.entered));
    // This gap only exercises the existing head!=tail early-return case. The
    // queued first/second remain owned until linkage and consumption finish.
    consumer_load.release();
    consumer.join();
    CHECK(consumed == nullptr);
    producer_link.release();
    producer.join();
    CHECK(queue.pop() == &first);
    CHECK(queue.pop() == &second);
    CHECK(queue.pop() == nullptr);
}

void concurrent_reclamation() {
    mx::detail::MpscQueue<mx::Runnable> queue;
    constexpr int producers = 4;
    constexpr int each = 5000;
    std::atomic<int> completed{0};
    std::atomic<int> seen{0};
    std::array<std::thread, producers> sources;
    std::array<std::thread, producers> consumers;
    for (auto& source : sources) {
        source = std::thread{[&] {
            for (int i = 0; i < each; ++i) queue.push(new mx::Runnable{});
            completed.fetch_add(1, std::memory_order_release);
        }};
    }
    for (auto& consumer : consumers) {
        consumer = std::thread{[&] {
            const auto deadline = std::chrono::steady_clock::now() + 10s;
            for (;;) {
                if (auto* node = queue.pop(); node != nullptr) {
                    delete node; // retire immediately, including last-node/stub races
                    seen.fetch_add(1, std::memory_order_relaxed);
                } else if (completed.load(std::memory_order_acquire) == producers &&
                           seen.load(std::memory_order_relaxed) == producers * each) {
                    break;
                } else {
                    if (std::chrono::steady_clock::now() >= deadline) {
                        std::fprintf(stderr, "queue reclamation timed out: seen=%d\n", seen.load());
                        std::_Exit(1);
                    }
                    std::this_thread::yield();
                }
            }
        }};
    }
    for (auto& source : sources) source.join();
    for (auto& consumer : consumers) consumer.join();
    CHECK(seen.load() == producers * each);
    CHECK(queue.pop() == nullptr);
}

int main() {
    producer_link_gap();
    consumer_during_producer_link();
    concurrent_reclamation();
    std::puts(failures == 0 ? "ALL SCHEDULER QUEUE TESTS PASSED" : "FAIL scheduler queue");
    return failures == 0 ? 0 : 1;
}
