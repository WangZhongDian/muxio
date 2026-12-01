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
    auto&& _muxio_try_75 = result;
    if (!_muxio_try_75) co_return mx::fail(std::move(_muxio_try_75).error());
    state.value = *result;
    state.deliveries.fetch_add(1, std::memory_order_release);
    co_return {};
}

mx::task<mx::status<mx::error_code>> observed_send_int(
    mx::channel::mpsc::Sender<int>& sender, int value, mx::sync::Event& registered) {
    auto operation = sender.send(value);
    ObservedWait observed{operation, &registered};
    auto result = co_await observed;
    auto&& _muxio_try_86 = result;
    if (!_muxio_try_86) co_return mx::fail(std::move(_muxio_try_86).error());
    co_return {};
}

mx::task<mx::status<mx::error_code>> observed_send_owned(
    mx::channel::mpsc::Sender<int> sender, int value, mx::sync::Event& registered) {
    auto operation = sender.send(value);
    ObservedWait observed{operation, &registered};
    auto result = co_await observed;
    auto&& _muxio_try_95 = result;
    if (!_muxio_try_95) co_return mx::fail(std::move(_muxio_try_95).error());
    co_return {};
}

mx::task<mx::status<mx::error_code>> send_int(mx::channel::mpsc::Sender<int> sender, int value) {
    auto&& _muxio_try_100 = co_await sender.send(value);
    if (!_muxio_try_100) co_return mx::fail(std::move(_muxio_try_100).error());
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
    auto&& _muxio_try_146 = result;
    if (!_muxio_try_146) co_return mx::fail(std::move(_muxio_try_146).error());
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
    auto&& _muxio_try_211 = co_await start.wait();
    if (!_muxio_try_211) co_return mx::fail(std::move(_muxio_try_211).error());
    for (int index = 0; index < count; ++index) {
        auto&& _muxio_try_213 = co_await sender.send(CountedPayload{stats, first + index});
        if (!_muxio_try_213) co_return mx::fail(std::move(_muxio_try_213).error());
    }
    co_return {};
}

mx::task<mx::status<mx::error_code>> consume_counted(
    mx::channel::mpsc::Receiver<CountedPayload>& receiver, ProducerStats& stats, int count) {
    for (int index = 0; index < count; ++index) {
        auto result = co_await receiver.recv();
        auto&& _muxio_try_222 = result;
        if (!_muxio_try_222) co_return mx::fail(std::move(_muxio_try_222).error());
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
    auto&& _muxio_try_235 = made;
    if (!_muxio_try_235) co_return mx::fail(std::move(_muxio_try_235).error());
    auto pair = std::move(*made);

    for (int value = 1; value <= 4; ++value) {
        auto&& _muxio_try_239 = pair.sender.try_send(value);
        if (!_muxio_try_239) co_return mx::fail(std::move(_muxio_try_239).error());
    }
    for (int value = 1; value <= 4; ++value) {
        auto received = pair.receiver.try_recv();
        auto&& _muxio_try_243 = received;
        if (!_muxio_try_243) co_return mx::fail(std::move(_muxio_try_243).error());
        REQUIRE(*received == value);
    }
    auto&& _muxio_try_246 = pair.sender.close();
    if (!_muxio_try_246) co_return mx::fail(std::move(_muxio_try_246).error());
    auto closed = pair.receiver.try_recv();
    REQUIRE(!closed && is_closed(closed.error()));
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> try_send_full_and_try_recv_empty() {
    auto made = mx::channel::make_bounded<int>(2);
    auto&& _muxio_try_254 = made;
    if (!_muxio_try_254) co_return mx::fail(std::move(_muxio_try_254).error());
    auto pair = std::move(*made);

    auto empty = pair.receiver.try_recv();
    REQUIRE(!empty && is_error(empty.error(), std::errc::resource_unavailable_try_again));
    auto&& _muxio_try_259 = pair.sender.try_send(10);
    if (!_muxio_try_259) co_return mx::fail(std::move(_muxio_try_259).error());
    auto&& _muxio_try_260 = pair.sender.try_send(11);
    if (!_muxio_try_260) co_return mx::fail(std::move(_muxio_try_260).error());
    auto full = pair.sender.try_send(12);
    REQUIRE(!full && is_error(full.error(), std::errc::resource_unavailable_try_again));
    auto first = pair.receiver.try_recv();
    auto&& _muxio_try_264 = first;
    if (!_muxio_try_264) co_return mx::fail(std::move(_muxio_try_264).error());
    REQUIRE(*first == 10);
    auto&& _muxio_try_266 = pair.sender.try_send(12);
    if (!_muxio_try_266) co_return mx::fail(std::move(_muxio_try_266).error());
    auto second = pair.receiver.try_recv();
    auto&& _muxio_try_268 = second;
    if (!_muxio_try_268) co_return mx::fail(std::move(_muxio_try_268).error());
    REQUIRE(*second == 11);
    auto third = pair.receiver.try_recv();
    auto&& _muxio_try_271 = third;
    if (!_muxio_try_271) co_return mx::fail(std::move(_muxio_try_271).error());
    REQUIRE(*third == 12);
    auto&& _muxio_try_273 = pair.sender.close();
    if (!_muxio_try_273) co_return mx::fail(std::move(_muxio_try_273).error());
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> async_backpressure_queued_senders() {
    auto made = mx::channel::make_bounded<int>(1);
    auto&& _muxio_try_279 = made;
    if (!_muxio_try_279) co_return mx::fail(std::move(_muxio_try_279).error());
    auto pair = std::move(*made);
    auto&& _muxio_try_281 = pair.sender.try_send(1);
    if (!_muxio_try_281) co_return mx::fail(std::move(_muxio_try_281).error());

    constexpr int sender_count = 3;
    std::array<mx::sync::Event, sender_count> registered;
    std::array<mx::JoinHandle<mx::status<mx::error_code>>, sender_count> senders{};
    for (int index = 0; index < sender_count; ++index) {
        auto clone = clone_sender(pair.sender);
        auto&& _muxio_try_288 = clone;
        if (!_muxio_try_288) co_return mx::fail(std::move(_muxio_try_288).error());
        auto spawned = mx::spawn(observed_send_owned(std::move(*clone), index + 2,
                                          registered[static_cast<std::size_t>(index)]));
        auto&& _muxio_try_291 = spawned;
        if (!_muxio_try_291) co_return mx::fail(std::move(_muxio_try_291).error());
        senders[static_cast<std::size_t>(index)] = std::move(*spawned);
        REQUIRE(senders[static_cast<std::size_t>(index)].valid());
        auto&& _muxio_try_294 = co_await registered[static_cast<std::size_t>(index)].wait();
        if (!_muxio_try_294) co_return mx::fail(std::move(_muxio_try_294).error());
    }

    auto first = co_await pair.receiver.recv();
    auto&& _muxio_try_298 = first;
    if (!_muxio_try_298) co_return mx::fail(std::move(_muxio_try_298).error());
    REQUIRE(*first == 1);

    std::array<bool, sender_count + 2> received{};
    received[1] = true;
    std::fprintf(stderr, "EVIDENCE mpsc async_backpressure received_sequence=");
    for (int index = 0; index < sender_count; ++index) {
        auto next = co_await pair.receiver.recv();
        auto&& _muxio_try_306 = next;
        if (!_muxio_try_306) co_return mx::fail(std::move(_muxio_try_306).error());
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
    auto&& _muxio_try_337 = pair.sender.close();
    if (!_muxio_try_337) co_return mx::fail(std::move(_muxio_try_337).error());
    auto closed = pair.receiver.try_recv();
    REQUIRE(!closed && is_closed(closed.error()));
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> sender_clone_drop_closure_and_drain() {
    auto made = mx::channel::make_bounded<int>(4);
    auto&& _muxio_try_345 = made;
    if (!_muxio_try_345) co_return mx::fail(std::move(_muxio_try_345).error());
    auto pair = std::move(*made);
    {
        auto first_clone = clone_sender(pair.sender);
        auto&& _muxio_try_349 = first_clone;
        if (!_muxio_try_349) co_return mx::fail(std::move(_muxio_try_349).error());
        auto second_clone = clone_sender(*first_clone);
        auto&& _muxio_try_351 = second_clone;
        if (!_muxio_try_351) co_return mx::fail(std::move(_muxio_try_351).error());
        auto first = std::move(*first_clone);
        auto second = std::move(*second_clone);
        auto&& _muxio_try_354 = first.try_send(21);
        if (!_muxio_try_354) co_return mx::fail(std::move(_muxio_try_354).error());
        auto&& _muxio_try_355 = second.try_send(22);
        if (!_muxio_try_355) co_return mx::fail(std::move(_muxio_try_355).error());
        auto&& _muxio_try_356 = pair.sender.try_send(23);
        if (!_muxio_try_356) co_return mx::fail(std::move(_muxio_try_356).error());
    }
    auto&& _muxio_try_358 = pair.sender.close();
    if (!_muxio_try_358) co_return mx::fail(std::move(_muxio_try_358).error());

    for (int expected = 21; expected <= 23; ++expected) {
        auto received = co_await pair.receiver.recv();
        auto&& _muxio_try_362 = received;
        if (!_muxio_try_362) co_return mx::fail(std::move(_muxio_try_362).error());
        REQUIRE(*received == expected);
    }
    auto closed = co_await pair.receiver.recv();
    REQUIRE(!closed && is_closed(closed.error()));
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> receiver_close_wakes_senders_and_drops_buffered() {
    std::atomic<int> live{0};
    auto made = mx::channel::make_bounded<LivePayload>(1);
    auto&& _muxio_try_373 = made;
    if (!_muxio_try_373) co_return mx::fail(std::move(_muxio_try_373).error());
    auto pair = std::move(*made);
    auto&& _muxio_try_375 = pair.sender.try_send(LivePayload{live, 31});
    if (!_muxio_try_375) co_return mx::fail(std::move(_muxio_try_375).error());

    mx::sync::Event registered;
    auto blocked_result = mx::spawn(observed_send_live(
        pair.sender, LivePayload{live, 32}, registered));
    auto&& _muxio_try_380 = blocked_result;
    if (!_muxio_try_380) co_return mx::fail(std::move(_muxio_try_380).error());
    auto blocked = std::move(*blocked_result);
    REQUIRE(blocked.valid());
    auto&& _muxio_try_383 = co_await registered.wait();
    if (!_muxio_try_383) co_return mx::fail(std::move(_muxio_try_383).error());
    auto&& _muxio_try_384 = pair.receiver.close();
    if (!_muxio_try_384) co_return mx::fail(std::move(_muxio_try_384).error());

    auto result = co_await blocked;
    REQUIRE(result && !*result && is_closed(result->error()));
    REQUIRE(live.load(std::memory_order_relaxed) == 0);
    auto closed = pair.receiver.try_recv();
    REQUIRE(!closed && is_closed(closed.error()));
    auto&& _muxio_try_391 = pair.sender.close();
    if (!_muxio_try_391) co_return mx::fail(std::move(_muxio_try_391).error());
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> canceled_send_before_reservation_preserves_payload() {
    std::atomic<int> live{0};
    auto made = mx::channel::make_bounded<LivePayload>(1);
    auto&& _muxio_try_398 = made;
    if (!_muxio_try_398) co_return mx::fail(std::move(_muxio_try_398).error());
    auto pair = std::move(*made);

    auto&& _muxio_try_401 = pair.sender.try_send(LivePayload{live, 41});
    if (!_muxio_try_401) co_return mx::fail(std::move(_muxio_try_401).error());
    mx::sync::Event registered;
    auto blocked_result = mx::spawn(observed_send_live(
        pair.sender, LivePayload{live, 42}, registered));
    auto&& _muxio_try_405 = blocked_result;
    if (!_muxio_try_405) co_return mx::fail(std::move(_muxio_try_405).error());
    auto blocked = std::move(*blocked_result);
    REQUIRE(blocked.valid());
    auto&& _muxio_try_408 = co_await registered.wait();
    if (!_muxio_try_408) co_return mx::fail(std::move(_muxio_try_408).error());
    blocked.cancel();
    auto cancelled = co_await blocked;
    REQUIRE(cancelled && !*cancelled &&
            is_error(cancelled->error(), std::errc::operation_canceled));
    REQUIRE(live.load(std::memory_order_relaxed) == 1);

    {
        auto preserved = co_await pair.receiver.recv();
        auto&& _muxio_try_417 = preserved;
        if (!_muxio_try_417) co_return mx::fail(std::move(_muxio_try_417).error());
        REQUIRE(preserved->value() == 41);
    }
    REQUIRE(live.load(std::memory_order_relaxed) == 0);
    auto&& _muxio_try_421 = co_await pair.sender.send(LivePayload{live, 43});
    if (!_muxio_try_421) co_return mx::fail(std::move(_muxio_try_421).error());
    {
        auto delivered = co_await pair.receiver.recv();
        auto&& _muxio_try_424 = delivered;
        if (!_muxio_try_424) co_return mx::fail(std::move(_muxio_try_424).error());
        REQUIRE(delivered->value() == 43);
    }
    REQUIRE(live.load(std::memory_order_relaxed) == 0);
    auto&& _muxio_try_428 = pair.sender.close();
    if (!_muxio_try_428) co_return mx::fail(std::move(_muxio_try_428).error());
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> canceled_receive_before_grant_preserves_message() {
    auto made = mx::channel::make_bounded<int>(1);
    auto&& _muxio_try_434 = made;
    if (!_muxio_try_434) co_return mx::fail(std::move(_muxio_try_434).error());
    auto pair = std::move(*made);
    ReceiveObservation observation;
    auto receiving_result = mx::spawn(observed_receive_int(pair.receiver, observation));
    auto&& _muxio_try_438 = receiving_result;
    if (!_muxio_try_438) co_return mx::fail(std::move(_muxio_try_438).error());
    auto receiving = std::move(*receiving_result);
    REQUIRE(receiving.valid());
    auto&& _muxio_try_441 = co_await observation.registered.wait();
    if (!_muxio_try_441) co_return mx::fail(std::move(_muxio_try_441).error());
    receiving.cancel();
    auto cancelled = co_await receiving;
    REQUIRE(cancelled && !*cancelled &&
            is_error(cancelled->error(), std::errc::operation_canceled));
    REQUIRE(observation.deliveries.load(std::memory_order_acquire) == 0);

    auto&& _muxio_try_448 = pair.sender.try_send(51);
    if (!_muxio_try_448) co_return mx::fail(std::move(_muxio_try_448).error());
    auto received = co_await pair.receiver.recv();
    auto&& _muxio_try_450 = received;
    if (!_muxio_try_450) co_return mx::fail(std::move(_muxio_try_450).error());
    REQUIRE(*received == 51);
    auto&& _muxio_try_452 = pair.sender.close();
    if (!_muxio_try_452) co_return mx::fail(std::move(_muxio_try_452).error());
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> receive_grant_cancellation_returns_message_exactly_once() {
    constexpr int iterations = 64;
    int granted = 0;
    int cancelled = 0;
    for (int iteration = 0; iteration < iterations; ++iteration) {
        auto made = mx::channel::make_bounded<int>(1);
        auto&& _muxio_try_462 = made;
        if (!_muxio_try_462) co_return mx::fail(std::move(_muxio_try_462).error());
        auto pair = std::move(*made);
        ReceiveObservation observation;
        auto receiving_result = mx::spawn(observed_receive_int(pair.receiver, observation));
    auto&& _muxio_try_466 = receiving_result;
    if (!_muxio_try_466) co_return mx::fail(std::move(_muxio_try_466).error());
    auto receiving = std::move(*receiving_result);
        REQUIRE(receiving.valid());
        auto&& _muxio_try_469 = co_await observation.registered.wait();
        if (!_muxio_try_469) co_return mx::fail(std::move(_muxio_try_469).error());

        auto&& _muxio_try_471 = pair.sender.try_send(iteration);
        if (!_muxio_try_471) co_return mx::fail(std::move(_muxio_try_471).error());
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
            auto&& _muxio_try_486 = preserved;
            if (!_muxio_try_486) co_return mx::fail(std::move(_muxio_try_486).error());
            REQUIRE(*preserved == iteration);
        }
        auto&& _muxio_try_489 = pair.sender.close();
        if (!_muxio_try_489) co_return mx::fail(std::move(_muxio_try_489).error());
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
    auto&& _muxio_try_505 = made;
    if (!_muxio_try_505) co_return mx::fail(std::move(_muxio_try_505).error());
    auto pair = std::move(*made);

    auto consumer_result = mx::spawn(consume_counted(pair.receiver, stats, total_values));
    auto&& _muxio_try_509 = consumer_result;
    if (!_muxio_try_509) co_return mx::fail(std::move(_muxio_try_509).error());
    auto consumer = std::move(*consumer_result);
    REQUIRE(consumer.valid());
    mx::sync::Event start;
    std::array<mx::JoinHandle<mx::status<mx::error_code>>, producer_count> producers{};
    for (int producer = 0; producer < producer_count; ++producer) {
        auto clone = clone_sender(pair.sender);
        auto&& _muxio_try_516 = clone;
        if (!_muxio_try_516) co_return mx::fail(std::move(_muxio_try_516).error());
        auto spawned = mx::spawn(produce_counted(
            std::move(*clone), start, stats, producer * values_per_producer,
            values_per_producer));
        auto&& _muxio_try_520 = spawned;
        if (!_muxio_try_520) co_return mx::fail(std::move(_muxio_try_520).error());
        producers[static_cast<std::size_t>(producer)] = std::move(*spawned);
        REQUIRE(producers[static_cast<std::size_t>(producer)].valid());
    }
    start.set();
    for (auto& producer : producers) {
        auto&& _muxio_try_526 = co_await producer;
        if (!_muxio_try_526) co_return mx::fail(std::move(_muxio_try_526).error());
    }
    auto&& _muxio_try_528 = pair.sender.close();
    if (!_muxio_try_528) co_return mx::fail(std::move(_muxio_try_528).error());
    auto&& _muxio_try_529 = co_await consumer;
    if (!_muxio_try_529) co_return mx::fail(std::move(_muxio_try_529).error());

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
    auto&& _muxio_try_544 = made;
    if (!_muxio_try_544) co_return mx::fail(std::move(_muxio_try_544).error());
    auto pair = std::move(*made);
    auto&& _muxio_try_546 = pair.sender.try_send(100);
    if (!_muxio_try_546) co_return mx::fail(std::move(_muxio_try_546).error());

    std::array<mx::sync::Event, sender_count> registered;
    std::array<mx::JoinHandle<mx::status<mx::error_code>>, sender_count> senders{};
    for (int index = 0; index < sender_count; ++index) {
        auto clone = clone_sender(pair.sender);
        auto&& _muxio_try_552 = clone;
        if (!_muxio_try_552) co_return mx::fail(std::move(_muxio_try_552).error());
        auto spawned = mx::spawn(observed_send_int(
            *clone, index, registered[static_cast<std::size_t>(index)]));
        auto&& _muxio_try_555 = spawned;
        if (!_muxio_try_555) co_return mx::fail(std::move(_muxio_try_555).error());
        senders[static_cast<std::size_t>(index)] = std::move(*spawned);
        REQUIRE(senders[static_cast<std::size_t>(index)].valid());
        auto&& _muxio_try_558 = co_await registered[static_cast<std::size_t>(index)].wait();
        if (!_muxio_try_558) co_return mx::fail(std::move(_muxio_try_558).error());
    }

    auto first = co_await pair.receiver.recv();
    auto&& _muxio_try_562 = first;
    if (!_muxio_try_562) co_return mx::fail(std::move(_muxio_try_562).error());
    REQUIRE(*first == 100);
    for (int expected = 0; expected < sender_count; ++expected) {
        auto next = co_await pair.receiver.recv();
        auto&& _muxio_try_566 = next;
        if (!_muxio_try_566) co_return mx::fail(std::move(_muxio_try_566).error());
        REQUIRE(*next == expected);
    }
    for (auto& sender : senders) {
        auto&& _muxio_try_570 = co_await sender;
        if (!_muxio_try_570) co_return mx::fail(std::move(_muxio_try_570).error());
    }
    auto&& _muxio_try_572 = pair.sender.close();
    if (!_muxio_try_572) co_return mx::fail(std::move(_muxio_try_572).error());
    auto closed = pair.receiver.try_recv();
    REQUIRE(!closed && is_closed(closed.error()));
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> foreign_thread_try_send_active_local_receiver() {
    auto made = mx::channel::make_bounded<int>(1);
    auto&& _muxio_try_580 = made;
    if (!_muxio_try_580) co_return mx::fail(std::move(_muxio_try_580).error());
    auto pair = std::move(*made);
    ReceiveObservation observation;
    auto receiving_result = mx::spawn(observed_receive_int(pair.receiver, observation));
    auto&& _muxio_try_584 = receiving_result;
    if (!_muxio_try_584) co_return mx::fail(std::move(_muxio_try_584).error());
    auto receiving = std::move(*receiving_result);
    REQUIRE(receiving.valid());
    auto&& _muxio_try_587 = co_await observation.registered.wait();
    if (!_muxio_try_587) co_return mx::fail(std::move(_muxio_try_587).error());

    mx::status<mx::error_code> foreign_result;
    std::jthread producer{[&]() noexcept { foreign_result = pair.sender.try_send(71); }};
    producer.join();
    auto&& _muxio_try_592 = foreign_result;
    if (!_muxio_try_592) co_return mx::fail(std::move(_muxio_try_592).error());
    auto&& _muxio_try_593 = co_await receiving;
    if (!_muxio_try_593) co_return mx::fail(std::move(_muxio_try_593).error());
    REQUIRE(observation.deliveries.load(std::memory_order_acquire) == 1);
    REQUIRE(observation.value == 71);
    auto&& _muxio_try_596 = pair.sender.close();
    if (!_muxio_try_596) co_return mx::fail(std::move(_muxio_try_596).error());
    std::fprintf(stderr, "EVIDENCE mpsc foreign_try_send scheduler=%.*s active_receiver=1\n",
                 static_cast<int>(active_scheduler.size()), active_scheduler.data());
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> repeated_close_send_recv_stress() {
    for (int iteration = 0; iteration < stress_iterations; ++iteration) {
        auto made = mx::channel::make_bounded<int>(1);
        auto&& _muxio_try_605 = made;
        if (!_muxio_try_605) co_return mx::fail(std::move(_muxio_try_605).error());
        auto pair = std::move(*made);
        switch (iteration % 4) {
        case 0: {
            auto&& _muxio_try_609 = pair.sender.try_send(iteration);
            if (!_muxio_try_609) co_return mx::fail(std::move(_muxio_try_609).error());
            auto&& _muxio_try_610 = pair.sender.close();
            if (!_muxio_try_610) co_return mx::fail(std::move(_muxio_try_610).error());
            auto&& _muxio_try_611 = pair.sender.close();
            if (!_muxio_try_611) co_return mx::fail(std::move(_muxio_try_611).error());
            auto value = co_await pair.receiver.recv();
            auto&& _muxio_try_613 = value;
            if (!_muxio_try_613) co_return mx::fail(std::move(_muxio_try_613).error());
            REQUIRE(*value == iteration);
            auto closed = co_await pair.receiver.recv();
            REQUIRE(!closed && is_closed(closed.error()));
            break;
        }
        case 1: {
            auto&& _muxio_try_620 = pair.receiver.close();
            if (!_muxio_try_620) co_return mx::fail(std::move(_muxio_try_620).error());
            auto&& _muxio_try_621 = pair.receiver.close();
            if (!_muxio_try_621) co_return mx::fail(std::move(_muxio_try_621).error());
            auto rejected = pair.sender.try_send(iteration);
            REQUIRE(!rejected && is_closed(rejected.error()));
            auto closed = pair.receiver.try_recv();
            REQUIRE(!closed && is_closed(closed.error()));
            auto&& _muxio_try_626 = pair.sender.close();
            if (!_muxio_try_626) co_return mx::fail(std::move(_muxio_try_626).error());
            break;
        }
        case 2: {
            auto&& _muxio_try_630 = pair.sender.try_send(iteration);
            if (!_muxio_try_630) co_return mx::fail(std::move(_muxio_try_630).error());
            auto&& _muxio_try_631 = pair.receiver.close();
            if (!_muxio_try_631) co_return mx::fail(std::move(_muxio_try_631).error());
            auto&& _muxio_try_632 = pair.receiver.close();
            if (!_muxio_try_632) co_return mx::fail(std::move(_muxio_try_632).error());
            auto rejected = co_await pair.sender.send(iteration + 1);
            REQUIRE(!rejected && is_closed(rejected.error()));
            auto&& _muxio_try_635 = pair.sender.close();
            if (!_muxio_try_635) co_return mx::fail(std::move(_muxio_try_635).error());
            break;
        }
        default: {
            auto&& _muxio_try_639 = pair.sender.try_send(iteration);
            if (!_muxio_try_639) co_return mx::fail(std::move(_muxio_try_639).error());
            mx::sync::Event registered;
            auto blocked_result = mx::spawn(observed_send_int(pair.sender, iteration, registered));
            auto&& _muxio_try_642 = blocked_result;
            if (!_muxio_try_642) co_return mx::fail(std::move(_muxio_try_642).error());
            auto blocked = std::move(*blocked_result);
            REQUIRE(blocked.valid());
            auto&& _muxio_try_645 = co_await registered.wait();
            if (!_muxio_try_645) co_return mx::fail(std::move(_muxio_try_645).error());
            auto&& _muxio_try_646 = pair.receiver.close();
            if (!_muxio_try_646) co_return mx::fail(std::move(_muxio_try_646).error());
            auto result = co_await blocked;
            REQUIRE(result && !*result && is_closed(result->error()));
            auto&& _muxio_try_649 = pair.sender.close();
            if (!_muxio_try_649) co_return mx::fail(std::move(_muxio_try_649).error());
            auto&& _muxio_try_650 = pair.receiver.close();
            if (!_muxio_try_650) co_return mx::fail(std::move(_muxio_try_650).error());
            break;
        }
        }
        auto&& _muxio_try_654 = co_await mx::yield_now();
        if (!_muxio_try_654) co_return mx::fail(std::move(_muxio_try_654).error());
    }
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> moved_from_endpoint_errors() {
    auto made = mx::channel::make_bounded<int>(1);
    auto&& _muxio_try_661 = made;
    if (!_muxio_try_661) co_return mx::fail(std::move(_muxio_try_661).error());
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
    auto&& _muxio_try_692 = clone;
    if (!_muxio_try_692) co_return mx::fail(std::move(_muxio_try_692).error());
    auto&& _muxio_try_693 = sender.close();
    if (!_muxio_try_693) co_return mx::fail(std::move(_muxio_try_693).error());
    auto&& _muxio_try_694 = receiver.close();
    if (!_muxio_try_694) co_return mx::fail(std::move(_muxio_try_694).error());
    auto&& _muxio_try_695 = clone->close();
    if (!_muxio_try_695) co_return mx::fail(std::move(_muxio_try_695).error());
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> capacity_edge_validation() {
    // This test documents the bounded-channel contract: zero capacity is
    // rejected with invalid_argument, rather than normalized to capacity one.
    auto zero = mx::channel::make_bounded<int>(0);
    REQUIRE(!zero && is_error(zero.error(), std::errc::invalid_argument));

    auto one = mx::channel::make_bounded<int>(1);
    auto&& _muxio_try_706 = one;
    if (!_muxio_try_706) co_return mx::fail(std::move(_muxio_try_706).error());
    auto pair = std::move(*one);
    auto&& _muxio_try_708 = pair.sender.try_send(91);
    if (!_muxio_try_708) co_return mx::fail(std::move(_muxio_try_708).error());
    auto full = pair.sender.try_send(92);
    REQUIRE(!full && is_error(full.error(), std::errc::resource_unavailable_try_again));
    auto value = pair.receiver.try_recv();
    auto&& _muxio_try_712 = value;
    if (!_muxio_try_712) co_return mx::fail(std::move(_muxio_try_712).error());
    REQUIRE(*value == 91);
    auto&& _muxio_try_714 = pair.sender.close();
    if (!_muxio_try_714) co_return mx::fail(std::move(_muxio_try_714).error());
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
