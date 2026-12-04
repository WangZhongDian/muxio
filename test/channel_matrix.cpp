#include <muxio/muxio.hpp>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <memory>
#include <system_error>
#include <utility>
#include <vector>

namespace mx = muxio;

namespace {

#define CHECK(condition)                                                       \
    do {                                                                       \
        if (!(condition)) {                                                    \
            std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__,       \
                         #condition);                                          \
            co_return false;                                                   \
        }                                                                      \
    } while (false)

std::chrono::nanoseconds ms(int value) {
    return std::chrono::milliseconds{value};
}

bool closed_error(const mx::error_code& error) {
    return error == mx::make_error_code(mx::channel_errc::closed);
}

bool lagged_error(const mx::error_code& error) {
    return error == mx::make_error_code(mx::channel_errc::lagged);
}

// ---------------------------------------------------------------------------
// unbounded_mpsc
// ---------------------------------------------------------------------------

using UnboundedSender = mx::channel::unbounded_mpsc::Sender<int>;
using UnboundedReceiver = mx::channel::unbounded_mpsc::Receiver<int>;

mx::task<mx::status<mx::error_code>> unbounded_produce(UnboundedSender sender,
                                                       int base) {
    for (int index = 0; index < 50; ++index) {
        auto sent = co_await sender.send(base + index);
        if (!sent) {
            co_return mx::fail(sent.error());
        }
    }
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::expected<int, mx::error_code>> unbounded_recv_once(
    UnboundedReceiver& receiver) {
    co_return co_await receiver.recv();
}

mx::task<bool> unbounded_buffering_probe() {
    auto made = mx::channel::make_unbounded<int>();
    CHECK(made.has_value());
    auto& sender = made->sender;
    auto& receiver = made->receiver;

    auto empty = receiver.try_recv();
    CHECK(!empty.has_value());
    CHECK(empty.error() ==
          std::make_error_code(std::errc::resource_unavailable_try_again));

    for (int index = 0; index < 200; ++index) {
        auto sent = co_await sender.send(index);
        CHECK(sent.has_value());
    }
    for (int index = 0; index < 200; ++index) {
        auto received = co_await receiver.recv();
        CHECK(received.has_value());
        CHECK(*received == index);
    }
    co_return true;
}

mx::task<bool> unbounded_multi_producer_probe() {
    auto made = mx::channel::make_unbounded<int>();
    CHECK(made.has_value());
    auto& sender = made->sender;
    auto& receiver = made->receiver;

    std::array<mx::JoinHandle<mx::status<mx::error_code>>, 4> producers;
    for (int producer = 0; producer < 4; ++producer) {
        auto cloned = sender.clone();
        CHECK(cloned.has_value());
        auto admission = mx::spawn(
            unbounded_produce(std::move(*cloned), producer * 1000));
        if (!admission) {
            for (auto& accepted : producers) {
                if (accepted.valid()) accepted.cancel();
            }
            for (auto& accepted : producers) {
                if (accepted.valid()) (void)co_await accepted;
            }
            std::fprintf(stderr, "spawn admission failed: %s\n", admission.error().message().c_str());
            co_return false;
        }
        producers[producer] = std::move(*admission);
    }
    for (int producer = 0; producer < 4; ++producer) {
        auto joined = co_await std::move(producers[producer]);
        CHECK(joined.has_value());
    }
    auto closed = sender.close();
    CHECK(closed.has_value());

    std::array<int, 4> counts{};
    int total = 0;
    for (;;) {
        auto received = co_await receiver.recv();
        if (!received) {
            CHECK(closed_error(received.error()));
            break;
        }
        const int bucket = *received / 1000;
        CHECK(bucket >= 0 && bucket < 4);
        ++counts[bucket];
        ++total;
    }
    CHECK(total == 200);
    CHECK((counts == std::array<int, 4>{50, 50, 50, 50}));
    co_return true;
}

mx::task<bool> unbounded_cancel_receive_probe() {
    auto made = mx::channel::make_unbounded<int>();
    CHECK(made.has_value());
    auto& sender = made->sender;
    auto& receiver = made->receiver;

    auto waiter_admission = mx::spawn(unbounded_recv_once(receiver));
    if (!waiter_admission) {
        std::fprintf(stderr, "spawn admission failed: %s\n", waiter_admission.error().message().c_str());
        co_return false;
    }
    auto waiter = std::move(*waiter_admission);
    auto started = co_await mx::sleep_for(ms(5));
    CHECK(started.has_value());
    waiter.cancel();
    auto joined = co_await std::move(waiter);
    CHECK(!joined.has_value());
    CHECK(joined.error() ==
          std::make_error_code(std::errc::operation_canceled));

    auto sent = co_await sender.send(5);
    CHECK(sent.has_value());
    auto received = co_await receiver.recv();
    CHECK(received.has_value());
    CHECK(*received == 5);
    co_return true;
}

mx::task<bool> unbounded_close_probe() {
    auto made = mx::channel::make_unbounded<int>();
    CHECK(made.has_value());
    auto& sender = made->sender;
    auto& receiver = made->receiver;
    auto cloned = sender.clone();
    CHECK(cloned.has_value());

    auto sent = co_await sender.send(1);
    CHECK(sent.has_value());
    CHECK(sender.close().has_value());
    CHECK(cloned->close().has_value());
    auto first = co_await receiver.recv();
    CHECK(first.has_value());
    CHECK(*first == 1);
    auto end = co_await receiver.recv();
    CHECK(!end.has_value());
    CHECK(closed_error(end.error()));

    auto rejected = co_await sender.send(2);
    CHECK(!rejected.has_value());
    CHECK(rejected.error() ==
          std::make_error_code(std::errc::operation_not_permitted));
    auto closed_receiver = receiver.close();
    CHECK(closed_receiver.has_value());
    auto after = receiver.try_recv();
    CHECK(!after.has_value());
    CHECK(closed_error(after.error()));
    co_return true;
}

mx::task<bool> unbounded_close_waiter_probe() {
    auto made = mx::channel::make_unbounded<int>();
    CHECK(made.has_value());
    auto waiter_admission = mx::spawn(unbounded_recv_once(made->receiver));
    if (!waiter_admission) {
        std::fprintf(stderr, "spawn admission failed: %s\n", waiter_admission.error().message().c_str());
        co_return false;
    }
    auto waiter = std::move(*waiter_admission);
    auto started = co_await mx::sleep_for(ms(5));
    CHECK(started.has_value());
    auto closed = made->sender.close();
    CHECK(closed.has_value());
    auto joined = co_await std::move(waiter);
    CHECK(!joined.has_value());
    CHECK(closed_error(joined.error()));
    co_return true;
}

// ---------------------------------------------------------------------------
// watch
// ---------------------------------------------------------------------------

using WatchReceiver = mx::channel::watch::Receiver<int>;

mx::task<mx::status<mx::error_code>> watch_waiter(WatchReceiver& receiver,
                                                  std::atomic<int>* woken) {
    auto waited = co_await receiver.changed();
    if (!waited) {
        co_return mx::fail(waited.error());
    }
    woken->fetch_add(1, std::memory_order_relaxed);
    co_return mx::status<mx::error_code>{};
}

mx::task<bool> watch_probe() {
    auto made = mx::channel::make_watch<int>(1);
    CHECK(made.has_value());
    auto& sender = made->sender;
    auto& receiver = made->receiver;
    auto cloned = receiver.clone();
    CHECK(cloned.has_value());
    auto initial = receiver.borrow();
    CHECK(initial.has_value());
    CHECK(*initial == 1);
    CHECK(!receiver.has_changed());

    auto sent = sender.send(2);
    CHECK(sent.has_value());
    CHECK(receiver.has_changed());
    CHECK(cloned->has_changed());
    // subscribe() starts at the current version, so old updates are invisible.
    auto subscribed = sender.subscribe();
    CHECK(subscribed.has_value());
    CHECK(!subscribed->has_changed());

    auto changed = co_await receiver.changed();
    CHECK(changed.has_value());
    CHECK(!receiver.has_changed());
    auto current = receiver.borrow_and_update();
    CHECK(current.has_value());
    CHECK(*current == 2);

    auto changed_clone = co_await cloned->changed();
    CHECK(changed_clone.has_value());
    auto cloned_value = cloned->borrow();
    CHECK(cloned_value.has_value());
    CHECK(*cloned_value == 2);

    // Multiple waiters on the same state all observe the next update.
    std::atomic<int> woken{0};
    auto receiver_a = receiver.clone();
    auto receiver_b = receiver.clone();
    auto receiver_c = receiver.clone();
    CHECK(receiver_a.has_value() && receiver_b.has_value() &&
          receiver_c.has_value());
    auto first_admission = mx::spawn(watch_waiter(*receiver_a, &woken));
    if (!first_admission) {
        std::fprintf(stderr, "spawn admission failed: %s\n", first_admission.error().message().c_str());
        co_return false;
    }
    auto first = std::move(*first_admission);
    auto second_admission = mx::spawn(watch_waiter(*receiver_b, &woken));
    if (!second_admission) {
        if (first.valid()) first.cancel();
        if (first.valid()) (void)co_await first;
        std::fprintf(stderr, "spawn admission failed: %s\n", second_admission.error().message().c_str());
        co_return false;
    }
    auto second = std::move(*second_admission);
    auto third_admission = mx::spawn(watch_waiter(*receiver_c, &woken));
    if (!third_admission) {
        if (first.valid()) first.cancel();
        if (second.valid()) second.cancel();
        if (first.valid()) (void)co_await first;
        if (second.valid()) (void)co_await second;
        std::fprintf(stderr, "spawn admission failed: %s\n", third_admission.error().message().c_str());
        co_return false;
    }
    auto third = std::move(*third_admission);
    auto started = co_await mx::sleep_for(ms(5));
    CHECK(started.has_value());
    auto next = sender.send(3);
    CHECK(next.has_value());
    auto a = co_await std::move(first);
    auto b = co_await std::move(second);
    auto c = co_await std::move(third);
    CHECK(a.has_value());
    CHECK(b.has_value());
    CHECK(c.has_value());
    CHECK(woken.load(std::memory_order_relaxed) == 3);
    auto latest = receiver.borrow_and_update();
    CHECK(latest.has_value() && *latest == 3);

    auto closed = sender.close();
    CHECK(closed.has_value());
    auto observed = co_await receiver.changed();
    CHECK(!observed.has_value());
    CHECK(closed_error(observed.error()));
    co_return true;
}

mx::task<bool> watch_close_waiter_probe() {
    auto made = mx::channel::make_watch<int>(0);
    CHECK(made.has_value());
    std::atomic<int> woken{0};
    auto waiter_admission = mx::spawn(watch_waiter(made->receiver, &woken));
    if (!waiter_admission) {
        std::fprintf(stderr, "spawn admission failed: %s\n", waiter_admission.error().message().c_str());
        co_return false;
    }
    auto waiter = std::move(*waiter_admission);
    auto started = co_await mx::sleep_for(ms(5));
    CHECK(started.has_value());
    auto closed = made->sender.close();
    CHECK(closed.has_value());
    auto joined = co_await std::move(waiter);
    CHECK(!joined.has_value());
    CHECK(closed_error(joined.error()));
    CHECK(woken.load(std::memory_order_relaxed) == 0);
    co_return true;
}

mx::task<bool> watch_no_receivers_probe() {
    auto made = mx::channel::make_watch<int>(0);
    CHECK(made.has_value());
    auto& sender = made->sender;
    {
        auto receiver = std::move(made->receiver);
        (void)receiver;
    }
    auto sent = sender.send(1);
    CHECK(!sent.has_value());
    CHECK(closed_error(sent.error()));
    co_return true;
}

// ---------------------------------------------------------------------------
// broadcast
// ---------------------------------------------------------------------------

using BroadcastReceiver = mx::channel::broadcast::Receiver<int>;

mx::task<mx::expected<int, mx::error_code>> broadcast_recv_once(
    BroadcastReceiver& receiver) {
    co_return co_await receiver.recv();
}

mx::task<bool> broadcast_probe() {
    auto made = mx::channel::make_broadcast<int>(4);
    CHECK(made.has_value());
    auto& sender = made->sender;
    auto& first = made->receiver;
    auto second = first.clone();
    CHECK(second.has_value());
    for (int index = 0; index < 3; ++index) {
        auto sent = sender.send(index);
        CHECK(sent.has_value());
    }
    // A late subscriber starts at the tail and sees none of the first three.
    auto subscribed = sender.subscribe();
    CHECK(subscribed.has_value());
    auto subscribed_empty = subscribed->try_recv();
    CHECK(!subscribed_empty.has_value());
    CHECK(subscribed_empty.error() ==
          std::make_error_code(std::errc::resource_unavailable_try_again));

    for (int index = 0; index < 3; ++index) {
        auto a = co_await first.recv();
        auto b = co_await second->recv();
        CHECK(a.has_value() && b.has_value());
        CHECK(*a == index && *b == index);
    }

    // Overrun the ring and require explicit lag detection on both receivers.
    for (int index = 3; index < 8; ++index) {
        auto sent = sender.send(index);
        CHECK(sent.has_value());
    }
    auto lagged = co_await first.recv();
    CHECK(!lagged.has_value());
    CHECK(lagged_error(lagged.error()));
    auto oldest = co_await first.recv();
    CHECK(oldest.has_value());
    CHECK(*oldest == 4);
    auto next = co_await first.recv();
    CHECK(next.has_value());
    CHECK(*next == 5);

    auto lagged_second = co_await second->recv();
    CHECK(!lagged_second.has_value());
    CHECK(lagged_error(lagged_second.error()));
    auto second_oldest = co_await second->recv();
    CHECK(second_oldest.has_value());
    CHECK(*second_oldest == 4);

    // Drain the retained values so the next receive really waits.
    auto retained = co_await first.recv();
    CHECK(retained.has_value() && *retained == 6);
    retained = co_await first.recv();
    CHECK(retained.has_value() && *retained == 7);

    // A cancelled receive keeps the position untouched for the next receive.
    auto waiter_admission = mx::spawn(broadcast_recv_once(first));
    if (!waiter_admission) {
        std::fprintf(stderr, "spawn admission failed: %s\n", waiter_admission.error().message().c_str());
        co_return false;
    }
    auto waiter = std::move(*waiter_admission);
    auto started = co_await mx::sleep_for(ms(5));
    CHECK(started.has_value());
    waiter.cancel();
    auto joined = co_await std::move(waiter);
    CHECK(!joined.has_value());
    CHECK(joined.error() ==
          std::make_error_code(std::errc::operation_canceled));
    auto sent = sender.send(8);
    CHECK(sent.has_value());
    auto after_cancel = co_await first.recv();
    CHECK(after_cancel.has_value());
    CHECK(*after_cancel == 8);

    auto closed = sender.close();
    CHECK(closed.has_value());
    auto end = co_await first.recv();
    CHECK(!end.has_value());
    CHECK(closed_error(end.error()));
    co_return true;
}

mx::task<bool> broadcast_close_waiter_probe() {
    auto made = mx::channel::make_broadcast<int>(4);
    CHECK(made.has_value());
    auto waiter_admission = mx::spawn(broadcast_recv_once(made->receiver));
    if (!waiter_admission) {
        std::fprintf(stderr, "spawn admission failed: %s\n", waiter_admission.error().message().c_str());
        co_return false;
    }
    auto waiter = std::move(*waiter_admission);
    auto started = co_await mx::sleep_for(ms(5));
    CHECK(started.has_value());
    auto closed = made->sender.close();
    CHECK(closed.has_value());
    auto joined = co_await std::move(waiter);
    CHECK(!joined.has_value());
    CHECK(closed_error(joined.error()));
    co_return true;
}

mx::task<bool> broadcast_multi_sender_probe() {
    auto made = mx::channel::make_broadcast<int>(16);
    CHECK(made.has_value());
    auto& sender = made->sender;
    auto& receiver = made->receiver;
    auto cloned = sender.clone();
    CHECK(cloned.has_value());

    auto sent = sender.send(1);
    CHECK(sent.has_value());
    auto sent2 = cloned->send(2);
    CHECK(sent2.has_value());
    auto first = co_await receiver.recv();
    auto second = co_await receiver.recv();
    CHECK(first.has_value() && *first == 1);
    CHECK(second.has_value() && *second == 2);

    CHECK(sender.close().has_value());
    auto still_open = cloned->send(3);
    CHECK(still_open.has_value());
    CHECK(cloned->close().has_value());
    auto third = co_await receiver.recv();
    CHECK(third.has_value() && *third == 3);
    auto end = co_await receiver.recv();
    CHECK(!end.has_value());
    CHECK(closed_error(end.error()));
    co_return true;
}

using Probe = mx::task<bool> (*)();

template <typename Runtime>
bool run_suite(Runtime& runtime, const char* name) {
    const struct {
        Probe fn;
        const char* label;
    } probes[] = {
        {&unbounded_buffering_probe, "unbounded_buffering"},
        {&unbounded_multi_producer_probe, "unbounded_multi_producer"},
        {&unbounded_cancel_receive_probe, "unbounded_cancel_receive"},
        {&unbounded_close_probe, "unbounded_close"},
        {&unbounded_close_waiter_probe, "unbounded_close_waiter"},
        {&watch_probe, "watch"},
        {&watch_close_waiter_probe, "watch_close_waiter"},
        {&watch_no_receivers_probe, "watch_no_receivers"},
        {&broadcast_probe, "broadcast"},
        {&broadcast_close_waiter_probe, "broadcast_close_waiter"},
        {&broadcast_multi_sender_probe, "broadcast_multi_sender"},
    };
    bool ok = true;
    for (const auto& probe : probes) {
        auto result = runtime.block_on(probe.fn());
        if (!result || !*result) {
            std::fprintf(stderr, "channel matrix probe failed: %s (%s)\n",
                         probe.label, name);
            ok = false;
        }
    }
    return ok;
}

} // namespace

int main() {
    bool ok = true;
    {
        mx::LocalRuntime runtime;
        ok = run_suite(runtime, "local") && ok;
    }
    {
        mx::Runtime<mx::WorkStealingScheduler> runtime{
            mx::WorkStealingOptions{.worker_threads = 4}};
        ok = run_suite(runtime, "work-stealing-4") && ok;
    }
    if (ok) {
        std::printf("ALL CHANNEL MATRIX TESTS PASSED\n");
        return 0;
    }
    std::printf("CHANNEL MATRIX TESTS FAILED\n");
    return 1;
}
