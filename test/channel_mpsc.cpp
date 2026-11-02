#include <muxio/muxio.hpp>

#include <array>
#include <atomic>
#include <concepts>
#include <cstddef>
#include <cstdio>
#include <string_view>
#include <system_error>
#include <thread>
#include <type_traits>
#include <utility>

namespace mx = muxio;

namespace {

constexpr int repetitions = 3;
constexpr int stress_iterations = 64;
std::string_view active_scheduler;

#define REQUIRE(condition)                                                       \
    do {                                                                         \
        if (!(condition)) {                                                      \
            std::fprintf(stderr, "FAIL %s:%d: %s\n",                           \
                         __FILE__, __LINE__, #condition);                        \
            co_return false;                                                     \
        }                                                                        \
    } while (false)

bool is_error(const mx::error_code& error, std::errc expected) noexcept {
    return error == std::make_error_code(expected);
}

bool is_closed(const mx::error_code& error) noexcept {
    return error == mx::channel_errc::closed;
}

template <mx::Awaiter A>
struct ObservedWait {
    A& inner;
    mx::sync::Event* registered;

    bool await_ready() noexcept {
        const bool ready = inner.await_ready();
        if (ready && registered != nullptr) {
            registered->set();
        }
        return ready;
    }

    template <mx::PromiseWithWaker P>
    bool await_suspend(std::coroutine_handle<P> handle) noexcept {
        const bool suspended = inner.await_suspend(handle);
        if (registered != nullptr) {
            registered->set();
        }
        return suspended;
    }

    auto await_resume() noexcept { return inner.await_resume(); }
};

struct ReceiveObservation {
    mx::sync::Event registered;
    std::atomic<int> deliveries{0};
    int value = 0;
};

mx::task<mx::status<mx::error_code>> observed_receive_int(
    mx::channel::mpsc::Receiver<int>& receiver, ReceiveObservation& state) {
    auto operation = receiver.recv();
    ObservedWait observed{operation, &state.registered};
    auto result = co_await observed;
    MUXIO_CO_TRY(result);
    state.value = *result;
    state.deliveries.fetch_add(1, std::memory_order_release);
    co_return {};
}

mx::task<mx::status<mx::error_code>> observed_send_int(
    mx::channel::mpsc::Sender<int>& sender, int value, mx::sync::Event& registered) {
    auto operation = sender.send(value);
    ObservedWait observed{operation, &registered};
    auto result = co_await observed;
    MUXIO_CO_TRY(result);
    co_return {};
}

mx::task<mx::status<mx::error_code>> observed_send_owned(
    mx::channel::mpsc::Sender<int> sender, int value, mx::sync::Event& registered) {
    auto operation = sender.send(value);
    ObservedWait observed{operation, &registered};
    auto result = co_await observed;
    MUXIO_CO_TRY(result);
    co_return {};
}

mx::task<mx::status<mx::error_code>> send_int(mx::channel::mpsc::Sender<int> sender, int value) {
    MUXIO_CO_TRY(co_await sender.send(value));
    co_return {};
}

struct LivePayload {
    explicit LivePayload(std::atomic<int>& live, int value) noexcept
        : live_(&live), value_(value) {
        live_->fetch_add(1, std::memory_order_relaxed);
    }

    LivePayload(LivePayload&& other) noexcept
        : live_(std::exchange(other.live_, nullptr)), value_(other.value_) {}

    LivePayload& operator=(LivePayload&& other) noexcept {
        if (this != &other) {
            reset();
            live_ = std::exchange(other.live_, nullptr);
            value_ = other.value_;
        }
        return *this;
    }

    LivePayload(const LivePayload&) = delete;
    LivePayload& operator=(const LivePayload&) = delete;

    ~LivePayload() { reset(); }

    [[nodiscard]] int value() const noexcept { return value_; }

private:
    void reset() noexcept {
        if (auto* live = std::exchange(live_, nullptr); live != nullptr) {
            live->fetch_sub(1, std::memory_order_relaxed);
        }
    }

    std::atomic<int>* live_ = nullptr;
    int value_ = 0;
};

mx::task<mx::status<mx::error_code>> observed_send_live(
    mx::channel::mpsc::Sender<LivePayload>& sender, LivePayload payload,
    mx::sync::Event& registered) {
    auto operation = sender.send(std::move(payload));
    ObservedWait observed{operation, &registered};
    auto result = co_await observed;
    MUXIO_CO_TRY(result);
    co_return {};
}

template <typename S>
concept SenderCloneable = requires(S& sender) { sender.clone(); };

template <SenderCloneable S>
mx::expected<S, mx::error_code> clone_sender(S& sender) noexcept {
    auto clone = sender.clone();
    return std::move(clone);
}

struct ProducerStats {
    static constexpr std::size_t max_values = 256;

    ProducerStats() noexcept : seen{} {
        for (auto& value : seen) {
            value.store(0, std::memory_order_relaxed);
        }
    }

    std::array<std::atomic<int>, max_values> seen;
    std::atomic<int> live{0};
    std::atomic<int> received{0};
};

struct CountedPayload {
    CountedPayload(ProducerStats& stats, int id) noexcept : stats_(&stats), id_(id) {
        stats_->live.fetch_add(1, std::memory_order_relaxed);
    }

    CountedPayload(CountedPayload&& other) noexcept
        : stats_(std::exchange(other.stats_, nullptr)), id_(other.id_) {}

    CountedPayload& operator=(CountedPayload&& other) noexcept {
        if (this != &other) {
            reset();
            stats_ = std::exchange(other.stats_, nullptr);
            id_ = other.id_;
        }
        return *this;
    }

    CountedPayload(const CountedPayload&) = delete;
    CountedPayload& operator=(const CountedPayload&) = delete;

    ~CountedPayload() { reset(); }

    [[nodiscard]] int id() const noexcept { return id_; }

private:
    void reset() noexcept {
        if (auto* stats = std::exchange(stats_, nullptr); stats != nullptr) {
            stats->live.fetch_sub(1, std::memory_order_relaxed);
        }
    }

    ProducerStats* stats_ = nullptr;
    int id_ = 0;
};

mx::task<mx::status<mx::error_code>> produce_counted(
    mx::channel::mpsc::Sender<CountedPayload> sender, mx::sync::Event& start,
    ProducerStats& stats, int first, int count) {
    MUXIO_CO_TRY(co_await start.wait());
    for (int index = 0; index < count; ++index) {
        MUXIO_CO_TRY(co_await sender.send(CountedPayload{stats, first + index}));
    }
    co_return {};
}

mx::task<mx::status<mx::error_code>> consume_counted(
    mx::channel::mpsc::Receiver<CountedPayload>& receiver, ProducerStats& stats, int count) {
    for (int index = 0; index < count; ++index) {
        auto result = co_await receiver.recv();
        MUXIO_CO_TRY(result);
        const int id = result->id();
        if (id < 0 || static_cast<std::size_t>(id) >= ProducerStats::max_values) {
            co_return mx::fail(std::errc::invalid_argument);
        }
        stats.seen[static_cast<std::size_t>(id)].fetch_add(1, std::memory_order_relaxed);
        stats.received.fetch_add(1, std::memory_order_relaxed);
    }
    co_return {};
}

mx::task<mx::expected<bool, mx::error_code>> fifo_buffered_ordering() {
    auto made = mx::channel::make_bounded<int>(4);
    MUXIO_CO_TRY(made);
    auto pair = std::move(*made);

    for (int value = 1; value <= 4; ++value) {
        MUXIO_CO_TRY(pair.sender.try_send(value));
    }
    for (int value = 1; value <= 4; ++value) {
        auto received = pair.receiver.try_recv();
        MUXIO_CO_TRY(received);
        REQUIRE(*received == value);
    }
    MUXIO_CO_TRY(pair.sender.close());
    auto closed = pair.receiver.try_recv();
    REQUIRE(!closed && is_closed(closed.error()));
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> try_send_full_and_try_recv_empty() {
    auto made = mx::channel::make_bounded<int>(2);
    MUXIO_CO_TRY(made);
    auto pair = std::move(*made);

    auto empty = pair.receiver.try_recv();
    REQUIRE(!empty && is_error(empty.error(), std::errc::resource_unavailable_try_again));
    MUXIO_CO_TRY(pair.sender.try_send(10));
    MUXIO_CO_TRY(pair.sender.try_send(11));
    auto full = pair.sender.try_send(12);
    REQUIRE(!full && is_error(full.error(), std::errc::resource_unavailable_try_again));
    auto first = pair.receiver.try_recv();
    MUXIO_CO_TRY(first);
    REQUIRE(*first == 10);
    MUXIO_CO_TRY(pair.sender.try_send(12));
    auto second = pair.receiver.try_recv();
    MUXIO_CO_TRY(second);
    REQUIRE(*second == 11);
    auto third = pair.receiver.try_recv();
    MUXIO_CO_TRY(third);
    REQUIRE(*third == 12);
    MUXIO_CO_TRY(pair.sender.close());
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> async_backpressure_queued_senders() {
    auto made = mx::channel::make_bounded<int>(1);
    MUXIO_CO_TRY(made);
    auto pair = std::move(*made);
    MUXIO_CO_TRY(pair.sender.try_send(1));

    constexpr int sender_count = 3;
    std::array<mx::sync::Event, sender_count> registered;
    std::array<mx::JoinHandle<mx::status<mx::error_code>>, sender_count> senders{};
    for (int index = 0; index < sender_count; ++index) {
        auto clone = clone_sender(pair.sender);
        MUXIO_CO_TRY(clone);
        auto spawned = mx::spawn(observed_send_owned(std::move(*clone), index + 2,
                                          registered[static_cast<std::size_t>(index)]));
        MUXIO_CO_TRY(spawned);
        senders[static_cast<std::size_t>(index)] = std::move(*spawned);
        REQUIRE(senders[static_cast<std::size_t>(index)].valid());
        MUXIO_CO_TRY(co_await registered[static_cast<std::size_t>(index)].wait());
    }

    auto first = co_await pair.receiver.recv();
    MUXIO_CO_TRY(first);
    REQUIRE(*first == 1);

    std::array<bool, sender_count + 2> received{};
    received[1] = true;
    std::fprintf(stderr, "EVIDENCE mpsc async_backpressure received_sequence=");
    for (int index = 0; index < sender_count; ++index) {
        auto next = co_await pair.receiver.recv();
        MUXIO_CO_TRY(next);
        std::fprintf(stderr, "%s%d", index == 0 ? "" : ",", *next);
        REQUIRE(*next >= 2 && *next <= sender_count + 1);
        received[static_cast<std::size_t>(*next)] = true;
    }
    std::fprintf(stderr, "\nEVIDENCE mpsc async_backpressure received_flags=");
    for (std::size_t index = 0; index < received.size(); ++index) {
        std::fprintf(stderr, "%s%d:%s", index == 0 ? "" : ",", static_cast<int>(index),
                     received[index] ? "true" : "false");
    }
    std::fprintf(stderr, "\n");
    for (int index = 0; index < sender_count; ++index) {
        auto sender_result = co_await senders[static_cast<std::size_t>(index)];
        if (!sender_result) {
            std::fprintf(stderr,
                         "EVIDENCE mpsc async_backpressure sender=%d join error category=%s code=%d message=%s\n",
                         index, sender_result.error().category().name(),
                         sender_result.error().value(), sender_result.error().message().c_str());
        } else if (!*sender_result) {
            std::fprintf(stderr,
                         "EVIDENCE mpsc async_backpressure sender=%d task error category=%s code=%d message=%s\n",
                         index, sender_result->error().category().name(),
                         sender_result->error().value(), sender_result->error().message().c_str());
        } else {
            std::fprintf(stderr, "EVIDENCE mpsc async_backpressure sender=%d status=ok\n", index);
        }
        REQUIRE(sender_result && *sender_result);
    }
    for (int value = 1; value <= sender_count + 1; ++value) {
        REQUIRE(received[static_cast<std::size_t>(value)]);
    }
    MUXIO_CO_TRY(pair.sender.close());
    auto closed = pair.receiver.try_recv();
    REQUIRE(!closed && is_closed(closed.error()));
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> sender_clone_drop_closure_and_drain() {
    auto made = mx::channel::make_bounded<int>(4);
    MUXIO_CO_TRY(made);
    auto pair = std::move(*made);
    {
        auto first_clone = clone_sender(pair.sender);
        MUXIO_CO_TRY(first_clone);
        auto second_clone = clone_sender(*first_clone);
        MUXIO_CO_TRY(second_clone);
        auto first = std::move(*first_clone);
        auto second = std::move(*second_clone);
        MUXIO_CO_TRY(first.try_send(21));
        MUXIO_CO_TRY(second.try_send(22));
        MUXIO_CO_TRY(pair.sender.try_send(23));
    }
    MUXIO_CO_TRY(pair.sender.close());

    for (int expected = 21; expected <= 23; ++expected) {
        auto received = co_await pair.receiver.recv();
        MUXIO_CO_TRY(received);
        REQUIRE(*received == expected);
    }
    auto closed = co_await pair.receiver.recv();
    REQUIRE(!closed && is_closed(closed.error()));
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> receiver_close_wakes_senders_and_drops_buffered() {
    std::atomic<int> live{0};
    auto made = mx::channel::make_bounded<LivePayload>(1);
    MUXIO_CO_TRY(made);
    auto pair = std::move(*made);
    MUXIO_CO_TRY(pair.sender.try_send(LivePayload{live, 31}));

    mx::sync::Event registered;
    auto blocked_result = mx::spawn(observed_send_live(
        pair.sender, LivePayload{live, 32}, registered));
    MUXIO_CO_TRY(blocked_result);
    auto blocked = std::move(*blocked_result);
    REQUIRE(blocked.valid());
    MUXIO_CO_TRY(co_await registered.wait());
    MUXIO_CO_TRY(pair.receiver.close());

    auto result = co_await blocked;
    REQUIRE(result && !*result && is_closed(result->error()));
    REQUIRE(live.load(std::memory_order_relaxed) == 0);
    auto closed = pair.receiver.try_recv();
    REQUIRE(!closed && is_closed(closed.error()));
    MUXIO_CO_TRY(pair.sender.close());
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> canceled_send_before_reservation_preserves_payload() {
    std::atomic<int> live{0};
    auto made = mx::channel::make_bounded<LivePayload>(1);
    MUXIO_CO_TRY(made);
    auto pair = std::move(*made);

    MUXIO_CO_TRY(pair.sender.try_send(LivePayload{live, 41}));
    mx::sync::Event registered;
    auto blocked_result = mx::spawn(observed_send_live(
        pair.sender, LivePayload{live, 42}, registered));
    MUXIO_CO_TRY(blocked_result);
    auto blocked = std::move(*blocked_result);
    REQUIRE(blocked.valid());
    MUXIO_CO_TRY(co_await registered.wait());
    blocked.cancel();
    auto cancelled = co_await blocked;
    REQUIRE(cancelled && !*cancelled &&
            is_error(cancelled->error(), std::errc::operation_canceled));
    REQUIRE(live.load(std::memory_order_relaxed) == 1);

    {
        auto preserved = co_await pair.receiver.recv();
        MUXIO_CO_TRY(preserved);
        REQUIRE(preserved->value() == 41);
    }
    REQUIRE(live.load(std::memory_order_relaxed) == 0);
    MUXIO_CO_TRY(co_await pair.sender.send(LivePayload{live, 43}));
    {
        auto delivered = co_await pair.receiver.recv();
        MUXIO_CO_TRY(delivered);
        REQUIRE(delivered->value() == 43);
    }
    REQUIRE(live.load(std::memory_order_relaxed) == 0);
    MUXIO_CO_TRY(pair.sender.close());
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> canceled_receive_before_grant_preserves_message() {
    auto made = mx::channel::make_bounded<int>(1);
    MUXIO_CO_TRY(made);
    auto pair = std::move(*made);
    ReceiveObservation observation;
    auto receiving_result = mx::spawn(observed_receive_int(pair.receiver, observation));
    MUXIO_CO_TRY(receiving_result);
    auto receiving = std::move(*receiving_result);
    REQUIRE(receiving.valid());
    MUXIO_CO_TRY(co_await observation.registered.wait());
    receiving.cancel();
    auto cancelled = co_await receiving;
    REQUIRE(cancelled && !*cancelled &&
            is_error(cancelled->error(), std::errc::operation_canceled));
    REQUIRE(observation.deliveries.load(std::memory_order_acquire) == 0);

    MUXIO_CO_TRY(pair.sender.try_send(51));
    auto received = co_await pair.receiver.recv();
    MUXIO_CO_TRY(received);
    REQUIRE(*received == 51);
    MUXIO_CO_TRY(pair.sender.close());
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> receive_grant_cancellation_returns_message_exactly_once() {
    constexpr int iterations = 64;
    int granted = 0;
    int cancelled = 0;
    for (int iteration = 0; iteration < iterations; ++iteration) {
        auto made = mx::channel::make_bounded<int>(1);
        MUXIO_CO_TRY(made);
        auto pair = std::move(*made);
        ReceiveObservation observation;
        auto receiving_result = mx::spawn(observed_receive_int(pair.receiver, observation));
    MUXIO_CO_TRY(receiving_result);
    auto receiving = std::move(*receiving_result);
        REQUIRE(receiving.valid());
        MUXIO_CO_TRY(co_await observation.registered.wait());

        MUXIO_CO_TRY(pair.sender.try_send(iteration));
        receiving.cancel();
        auto result = co_await receiving;
        if (result) {
            ++granted;
            REQUIRE(observation.deliveries.load(std::memory_order_acquire) == 1);
            REQUIRE(observation.value == iteration);
            auto empty = pair.receiver.try_recv();
            REQUIRE(!empty &&
                    is_error(empty.error(), std::errc::resource_unavailable_try_again));
        } else if (!*result) {
            ++cancelled;
            REQUIRE(is_error(result->error(), std::errc::operation_canceled));
            REQUIRE(observation.deliveries.load(std::memory_order_acquire) == 0);
            auto preserved = co_await pair.receiver.recv();
            MUXIO_CO_TRY(preserved);
            REQUIRE(*preserved == iteration);
        }
        MUXIO_CO_TRY(pair.sender.close());
        auto closed = pair.receiver.try_recv();
        REQUIRE(!closed && is_closed(closed.error()));
    }
    REQUIRE(granted + cancelled == iterations);
    std::fprintf(stderr, "EVIDENCE mpsc receive_grant_race iterations=%d granted=%d cancelled=%d\n",
                 iterations, granted, cancelled);
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> concurrent_producers_move_only_no_loss_duplication() {
    constexpr int producer_count = 4;
    constexpr int values_per_producer = 20;
    constexpr int total_values = producer_count * values_per_producer;
    ProducerStats stats;
    auto made = mx::channel::make_bounded<CountedPayload>(4);
    MUXIO_CO_TRY(made);
    auto pair = std::move(*made);

    auto consumer_result = mx::spawn(consume_counted(pair.receiver, stats, total_values));
    MUXIO_CO_TRY(consumer_result);
    auto consumer = std::move(*consumer_result);
    REQUIRE(consumer.valid());
    mx::sync::Event start;
    std::array<mx::JoinHandle<mx::status<mx::error_code>>, producer_count> producers{};
    for (int producer = 0; producer < producer_count; ++producer) {
        auto clone = clone_sender(pair.sender);
        MUXIO_CO_TRY(clone);
        auto spawned = mx::spawn(produce_counted(
            std::move(*clone), start, stats, producer * values_per_producer,
            values_per_producer));
        MUXIO_CO_TRY(spawned);
        producers[static_cast<std::size_t>(producer)] = std::move(*spawned);
        REQUIRE(producers[static_cast<std::size_t>(producer)].valid());
    }
    start.set();
    for (auto& producer : producers) {
        MUXIO_CO_TRY(co_await producer);
    }
    MUXIO_CO_TRY(pair.sender.close());
    MUXIO_CO_TRY(co_await consumer);

    REQUIRE(stats.received.load(std::memory_order_relaxed) == total_values);
    REQUIRE(stats.live.load(std::memory_order_relaxed) == 0);
    for (int id = 0; id < total_values; ++id) {
        REQUIRE(stats.seen[static_cast<std::size_t>(id)].load(std::memory_order_relaxed) == 1);
    }
    auto closed = pair.receiver.try_recv();
    REQUIRE(!closed && is_closed(closed.error()));
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> sender_fifo_fairness() {
    constexpr int sender_count = 8;
    auto made = mx::channel::make_bounded<int>(1);
    MUXIO_CO_TRY(made);
    auto pair = std::move(*made);
    MUXIO_CO_TRY(pair.sender.try_send(100));

    std::array<mx::sync::Event, sender_count> registered;
    std::array<mx::JoinHandle<mx::status<mx::error_code>>, sender_count> senders{};
    for (int index = 0; index < sender_count; ++index) {
        auto clone = clone_sender(pair.sender);
        MUXIO_CO_TRY(clone);
        auto spawned = mx::spawn(observed_send_int(
            *clone, index, registered[static_cast<std::size_t>(index)]));
        MUXIO_CO_TRY(spawned);
        senders[static_cast<std::size_t>(index)] = std::move(*spawned);
        REQUIRE(senders[static_cast<std::size_t>(index)].valid());
        MUXIO_CO_TRY(co_await registered[static_cast<std::size_t>(index)].wait());
    }

    auto first = co_await pair.receiver.recv();
    MUXIO_CO_TRY(first);
    REQUIRE(*first == 100);
    for (int expected = 0; expected < sender_count; ++expected) {
        auto next = co_await pair.receiver.recv();
        MUXIO_CO_TRY(next);
        REQUIRE(*next == expected);
    }
    for (auto& sender : senders) {
        MUXIO_CO_TRY(co_await sender);
    }
    MUXIO_CO_TRY(pair.sender.close());
    auto closed = pair.receiver.try_recv();
    REQUIRE(!closed && is_closed(closed.error()));
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> foreign_thread_try_send_active_local_receiver() {
    auto made = mx::channel::make_bounded<int>(1);
    MUXIO_CO_TRY(made);
    auto pair = std::move(*made);
    ReceiveObservation observation;
    auto receiving_result = mx::spawn(observed_receive_int(pair.receiver, observation));
    MUXIO_CO_TRY(receiving_result);
    auto receiving = std::move(*receiving_result);
    REQUIRE(receiving.valid());
    MUXIO_CO_TRY(co_await observation.registered.wait());

    mx::status<mx::error_code> foreign_result;
    std::jthread producer{[&]() noexcept { foreign_result = pair.sender.try_send(71); }};
    producer.join();
    MUXIO_CO_TRY(foreign_result);
    MUXIO_CO_TRY(co_await receiving);
    REQUIRE(observation.deliveries.load(std::memory_order_acquire) == 1);
    REQUIRE(observation.value == 71);
    MUXIO_CO_TRY(pair.sender.close());
    std::fprintf(stderr, "EVIDENCE mpsc foreign_try_send scheduler=%.*s active_receiver=1\n",
                 static_cast<int>(active_scheduler.size()), active_scheduler.data());
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> repeated_close_send_recv_stress() {
    for (int iteration = 0; iteration < stress_iterations; ++iteration) {
        auto made = mx::channel::make_bounded<int>(1);
        MUXIO_CO_TRY(made);
        auto pair = std::move(*made);
        switch (iteration % 4) {
        case 0: {
            MUXIO_CO_TRY(pair.sender.try_send(iteration));
            MUXIO_CO_TRY(pair.sender.close());
            MUXIO_CO_TRY(pair.sender.close());
            auto value = co_await pair.receiver.recv();
            MUXIO_CO_TRY(value);
            REQUIRE(*value == iteration);
            auto closed = co_await pair.receiver.recv();
            REQUIRE(!closed && is_closed(closed.error()));
            break;
        }
        case 1: {
            MUXIO_CO_TRY(pair.receiver.close());
            MUXIO_CO_TRY(pair.receiver.close());
            auto rejected = pair.sender.try_send(iteration);
            REQUIRE(!rejected && is_closed(rejected.error()));
            auto closed = pair.receiver.try_recv();
            REQUIRE(!closed && is_closed(closed.error()));
            MUXIO_CO_TRY(pair.sender.close());
            break;
        }
        case 2: {
            MUXIO_CO_TRY(pair.sender.try_send(iteration));
            MUXIO_CO_TRY(pair.receiver.close());
            MUXIO_CO_TRY(pair.receiver.close());
            auto rejected = co_await pair.sender.send(iteration + 1);
            REQUIRE(!rejected && is_closed(rejected.error()));
            MUXIO_CO_TRY(pair.sender.close());
            break;
        }
        default: {
            MUXIO_CO_TRY(pair.sender.try_send(iteration));
            mx::sync::Event registered;
            auto blocked_result = mx::spawn(observed_send_int(pair.sender, iteration, registered));
            MUXIO_CO_TRY(blocked_result);
            auto blocked = std::move(*blocked_result);
            REQUIRE(blocked.valid());
            MUXIO_CO_TRY(co_await registered.wait());
            MUXIO_CO_TRY(pair.receiver.close());
            auto result = co_await blocked;
            REQUIRE(result && !*result && is_closed(result->error()));
            MUXIO_CO_TRY(pair.sender.close());
            MUXIO_CO_TRY(pair.receiver.close());
            break;
        }
        }
        MUXIO_CO_TRY(co_await mx::yield_now());
    }
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> moved_from_endpoint_errors() {
    auto made = mx::channel::make_bounded<int>(1);
    MUXIO_CO_TRY(made);
    auto pair = std::move(*made);
    static_assert(std::move_constructible<decltype(pair.sender)>);
    static_assert(std::move_constructible<decltype(pair.receiver)>);
    static_assert(!std::copy_constructible<decltype(pair.sender)>);
    static_assert(!std::copy_constructible<decltype(pair.receiver)>);

    auto sender = std::move(pair.sender);
    auto receiver = std::move(pair.receiver);
    auto moved_clone = pair.sender.clone();
    REQUIRE(!moved_clone &&
            is_error(moved_clone.error(), std::errc::operation_not_permitted));
    auto send_now = pair.sender.try_send(81);
    REQUIRE(!send_now && is_error(send_now.error(), std::errc::operation_not_permitted));
    auto send_async = co_await pair.sender.send(82);
    REQUIRE(!send_async &&
            is_error(send_async.error(), std::errc::operation_not_permitted));
    auto sender_close = pair.sender.close();
    REQUIRE(!sender_close &&
            is_error(sender_close.error(), std::errc::operation_not_permitted));
    auto receive_now = pair.receiver.try_recv();
    REQUIRE(!receive_now &&
            is_error(receive_now.error(), std::errc::operation_not_permitted));
    auto receive_async = co_await pair.receiver.recv();
    REQUIRE(!receive_async &&
            is_error(receive_async.error(), std::errc::operation_not_permitted));
    auto receiver_close = pair.receiver.close();
    REQUIRE(!receiver_close &&
            is_error(receiver_close.error(), std::errc::operation_not_permitted));

    auto clone = clone_sender(sender);
    MUXIO_CO_TRY(clone);
    MUXIO_CO_TRY(sender.close());
    MUXIO_CO_TRY(receiver.close());
    MUXIO_CO_TRY(clone->close());
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> capacity_edge_validation() {
    // This test documents the bounded-channel contract: zero capacity is
    // rejected with invalid_argument, rather than normalized to capacity one.
    auto zero = mx::channel::make_bounded<int>(0);
    REQUIRE(!zero && is_error(zero.error(), std::errc::invalid_argument));

    auto one = mx::channel::make_bounded<int>(1);
    MUXIO_CO_TRY(one);
    auto pair = std::move(*one);
    MUXIO_CO_TRY(pair.sender.try_send(91));
    auto full = pair.sender.try_send(92);
    REQUIRE(!full && is_error(full.error(), std::errc::resource_unavailable_try_again));
    auto value = pair.receiver.try_recv();
    MUXIO_CO_TRY(value);
    REQUIRE(*value == 91);
    MUXIO_CO_TRY(pair.sender.close());
    co_return true;
}

using CaseFunction = mx::task<mx::expected<bool, mx::error_code>> (*)();
struct TestCase {
    std::string_view name;
    CaseFunction run;
};

constexpr std::array cases{
    TestCase{"fifo_buffered_ordering", &fifo_buffered_ordering},
    TestCase{"try_send_full_and_try_recv_empty", &try_send_full_and_try_recv_empty},
    TestCase{"async_backpressure_queued_senders", &async_backpressure_queued_senders},
    TestCase{"sender_clone_drop_closure_and_drain", &sender_clone_drop_closure_and_drain},
    TestCase{"receiver_close_wakes_senders_and_drops_buffered",
              &receiver_close_wakes_senders_and_drops_buffered},
    TestCase{"canceled_send_before_reservation_preserves_payload",
              &canceled_send_before_reservation_preserves_payload},
    TestCase{"canceled_receive_before_grant_preserves_message",
              &canceled_receive_before_grant_preserves_message},
    TestCase{"receive_grant_cancellation_returns_message_exactly_once",
              &receive_grant_cancellation_returns_message_exactly_once},
    TestCase{"concurrent_producers_move_only_no_loss_duplication",
              &concurrent_producers_move_only_no_loss_duplication},
    TestCase{"sender_fifo_fairness", &sender_fifo_fairness},
    TestCase{"foreign_thread_try_send_active_local_receiver",
              &foreign_thread_try_send_active_local_receiver},
    TestCase{"repeated_close_send_recv_stress", &repeated_close_send_recv_stress},
    TestCase{"moved_from_endpoint_errors", &moved_from_endpoint_errors},
    TestCase{"capacity_edge_validation", &capacity_edge_validation},
};

template <mx::Scheduler S>
bool run_case(std::size_t workers, std::string_view scheduler, const TestCase& test) {
    for (int iteration = 0; iteration < repetitions; ++iteration) {
        std::fprintf(stderr, "BEGIN scheduler=%.*s case=%.*s repeat=%d/%d\n",
                     static_cast<int>(scheduler.size()), scheduler.data(),
                     static_cast<int>(test.name.size()), test.name.data(), iteration + 1,
                     repetitions);
        auto result = [&]() {
            if constexpr (std::same_as<S, mx::LocalScheduler>) {
                mx::LocalRuntime runtime;
                return runtime.block_on(test.run());
            } else {
                mx::Runtime<S> runtime{
                    mx::WorkStealingOptions{.worker_threads = workers}};
                return runtime.block_on(test.run());
            }
        }();
        if (!result || !*result || !**result) {
            if (!result) {
                std::fprintf(stderr, "ERROR category=%s code=%d message=%s\n",
                             result.error().category().name(), result.error().value(),
                             result.error().message().c_str());
            } else if (!*result) {
                std::fprintf(stderr, "ERROR category=%s code=%d message=%s\n",
                             result->error().category().name(), result->error().value(),
                             result->error().message().c_str());
            }
            std::fprintf(stderr, "RESULT scheduler=%.*s case=%.*s status=FAIL repeat=%d\n",
                         static_cast<int>(scheduler.size()), scheduler.data(),
                         static_cast<int>(test.name.size()), test.name.data(), iteration + 1);
            return false;
        }
        std::fprintf(stderr, "END scheduler=%.*s case=%.*s repeat=%d status=PASS\n",
                     static_cast<int>(scheduler.size()), scheduler.data(),
                     static_cast<int>(test.name.size()), test.name.data(), iteration + 1);
    }
    std::printf("RESULT scheduler=%.*s case=%.*s status=PASS repeats=%d\n",
                static_cast<int>(scheduler.size()), scheduler.data(),
                static_cast<int>(test.name.size()), test.name.data(), repetitions);
    std::fflush(stdout);
    return true;
}

void usage(const char* program) {
    std::fprintf(stderr, "Usage: %s [--scheduler=local|1|4|all] [--case=name|all]\n", program);
    for (const auto& test : cases) {
        std::fprintf(stderr, "  %.*s\n", static_cast<int>(test.name.size()), test.name.data());
    }
}

} // namespace

int main(int argc, char** argv) {
    std::string_view selected_scheduler = "all";
    std::string_view selected_case = "all";
    for (int index = 1; index < argc; ++index) {
        const std::string_view arg{argv[index]};
        if (arg.starts_with("--scheduler=")) {
            selected_scheduler = arg.substr(std::string_view{"--scheduler="}.size());
        } else if (arg.starts_with("--case=")) {
            selected_case = arg.substr(std::string_view{"--case="}.size());
        } else if (arg == "--help") {
            usage(argv[0]);
            return 0;
        } else {
            usage(argv[0]);
            return 2;
        }
    }

    bool known_case = selected_case == "all";
    for (const auto& test : cases) {
        known_case = known_case || selected_case == test.name;
    }
    if (!known_case || (selected_scheduler != "all" && selected_scheduler != "local" &&
                        selected_scheduler != "1" && selected_scheduler != "4")) {
        usage(argv[0]);
        return 2;
    }

    int failed = 0;
    int executed = 0;
    constexpr std::array schedulers{
        std::string_view{"local"}, std::string_view{"1"}, std::string_view{"4"}};
    for (const auto scheduler : schedulers) {
        if (selected_scheduler != "all" && selected_scheduler != scheduler) {
            continue;
        }
        active_scheduler = scheduler;
        for (const auto& test : cases) {
            if (selected_case != "all" && selected_case != test.name) {
                continue;
            }
            ++executed;
            const bool passed = scheduler == "local"
                ? run_case<mx::LocalScheduler>(0, scheduler, test)
                : run_case<mx::WorkStealingScheduler>(scheduler == "1" ? 1 : 4,
                                                       scheduler, test);
            failed += !passed;
        }
    }
    std::printf("SUMMARY cases=%d failed=%d repeats=%d\n", executed, failed, repetitions);
    return failed == 0 ? 0 : 1;
}
