#include <muxio/muxio.hpp>

#include <array>
#include <atomic>
#include <concepts>
#include <cstddef>
#include <cstdio>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>

namespace mx = muxio;

namespace {

constexpr int repetitions = 3;
constexpr int race_iterations = 100;
std::string_view active_scheduler;

#define REQUIRE(condition)                                                     \
    do {                                                                       \
        if (!(condition)) {                                                    \
            std::fprintf(stderr, "FAIL %s:%d: %s\n",                         \
                         __FILE__, __LINE__, #condition);                       \
            co_return false;                                                   \
        }                                                                      \
    } while (false)

bool is_error(const mx::error_code& error, std::errc expected) noexcept {
    return error == std::make_error_code(expected);
}

bool is_closed(const mx::error_code& error) noexcept {
    return error == mx::channel_errc::closed;
}

// Registration is observed through the public awaiter protocol. In particular,
// an Event set before recv() would not prove that the receiver was queued.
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
        auto* const signal = registered;
        const bool suspended = inner.await_suspend(handle);
        if (signal != nullptr) {
            signal->set();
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

// Keeps the received result in the child until its JoinHandle is awaited. This
// makes a successful grant distinguishable from cancellation without polling
// JoinHandle::done() or exposing channel internals.
template <typename Receiver>
    requires requires(Receiver& receiver) { receiver.recv(); }
mx::task<mx::status<mx::error_code>> observed_receiver(Receiver& receiver, ReceiveObservation& state) {
    auto wait = receiver.recv();
    ObservedWait observed{wait, &state.registered};
    auto result = co_await observed;
    auto&& _muxio_try_81 = result;
    if (!_muxio_try_81) co_return mx::fail(std::move(_muxio_try_81).error());
    state.value = *result;
    state.deliveries.fetch_add(1, std::memory_order_release);
    co_return {};
}

class LivePayload {
public:
    explicit LivePayload(std::atomic<int>& live, int value = 0) noexcept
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
        if (auto* const live = std::exchange(live_, nullptr); live != nullptr) {
            live->fetch_sub(1, std::memory_order_relaxed);
        }
    }

    std::atomic<int>* live_ = nullptr;
    int value_ = 0;
};

mx::task<mx::expected<bool, mx::error_code>> send_before_receive() {
    auto made = mx::channel::make_oneshot<int>();
    auto&& _muxio_try_126 = made;
    if (!_muxio_try_126) co_return mx::fail(std::move(_muxio_try_126).error());
    auto pair = std::move(*made);
    static_assert(std::move_constructible<decltype(pair.sender)>);
    static_assert(std::move_constructible<decltype(pair.receiver)>);
    static_assert(!std::copy_constructible<decltype(pair.sender)>);
    static_assert(!std::copy_constructible<decltype(pair.receiver)>);
    static_assert(!std::copy_constructible<decltype(pair)>);
    auto empty = pair.receiver.try_recv();
    REQUIRE(!empty && is_error(empty.error(), std::errc::resource_unavailable_try_again));
    auto&& _muxio_try_135 = co_await pair.sender.send(41);
    if (!_muxio_try_135) co_return mx::fail(std::move(_muxio_try_135).error());
    auto duplicate = pair.sender.try_send(42);
    REQUIRE(!duplicate && is_closed(duplicate.error()));
    auto received = co_await pair.receiver.recv();
    auto&& _muxio_try_139 = received;
    if (!_muxio_try_139) co_return mx::fail(std::move(_muxio_try_139).error());
    REQUIRE(*received == 41);
    auto closed = pair.receiver.try_recv();
    REQUIRE(!closed && is_closed(closed.error()));
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> receive_before_send() {
    auto made = mx::channel::make_oneshot<int>();
    auto&& _muxio_try_148 = made;
    if (!_muxio_try_148) co_return mx::fail(std::move(_muxio_try_148).error());
    auto pair = std::move(*made);
    ReceiveObservation observation;
    auto receiving_result = mx::spawn(observed_receiver(pair.receiver, observation));
    auto&& _muxio_try_152 = receiving_result;
    if (!_muxio_try_152) co_return mx::fail(std::move(_muxio_try_152).error());
    auto receiving = std::move(*receiving_result);
    REQUIRE(receiving.valid());
    auto&& _muxio_try_155 = co_await observation.registered.wait();
    if (!_muxio_try_155) co_return mx::fail(std::move(_muxio_try_155).error());
    auto&& _muxio_try_156 = co_await pair.sender.send(73);
    if (!_muxio_try_156) co_return mx::fail(std::move(_muxio_try_156).error());
    auto&& _muxio_try_157 = co_await receiving;
    if (!_muxio_try_157) co_return mx::fail(std::move(_muxio_try_157).error());
    REQUIRE(observation.deliveries.load(std::memory_order_acquire) == 1);
    REQUIRE(observation.value == 73);
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> sender_close_drains_then_closed() {
    auto made = mx::channel::make_oneshot<int>();
    auto&& _muxio_try_165 = made;
    if (!_muxio_try_165) co_return mx::fail(std::move(_muxio_try_165).error());
    auto pair = std::move(*made);
    auto&& _muxio_try_167 = pair.sender.try_send(19);
    if (!_muxio_try_167) co_return mx::fail(std::move(_muxio_try_167).error());
    auto&& _muxio_try_168 = pair.sender.close();
    if (!_muxio_try_168) co_return mx::fail(std::move(_muxio_try_168).error());
    auto rejected = pair.sender.try_send(20);
    REQUIRE(!rejected && is_closed(rejected.error()));
    auto received = co_await pair.receiver.recv();
    auto&& _muxio_try_172 = received;
    if (!_muxio_try_172) co_return mx::fail(std::move(_muxio_try_172).error());
    REQUIRE(*received == 19);
    auto closed = co_await pair.receiver.recv();
    REQUIRE(!closed && is_closed(closed.error()));
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> receiver_close_rejects_send() {
    auto made = mx::channel::make_oneshot<int>();
    auto&& _muxio_try_181 = made;
    if (!_muxio_try_181) co_return mx::fail(std::move(_muxio_try_181).error());
    auto pair = std::move(*made);
    // A value already handed to the channel is discarded by receiver close.
    auto&& _muxio_try_184 = pair.sender.try_send(23);
    if (!_muxio_try_184) co_return mx::fail(std::move(_muxio_try_184).error());
    auto&& _muxio_try_185 = pair.receiver.close();
    if (!_muxio_try_185) co_return mx::fail(std::move(_muxio_try_185).error());
    auto dropped = pair.receiver.try_recv();
    REQUIRE(!dropped && is_closed(dropped.error()));
    auto rejected = pair.sender.try_send(24);
    REQUIRE(!rejected && is_closed(rejected.error()));
    auto async_rejected = co_await pair.sender.send(25);
    REQUIRE(!async_rejected && is_closed(async_rejected.error()));
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> canceled_receive_preserves_message_for_next_recv() {
    auto made = mx::channel::make_oneshot<int>();
    auto&& _muxio_try_197 = made;
    if (!_muxio_try_197) co_return mx::fail(std::move(_muxio_try_197).error());
    auto pair = std::move(*made);
    ReceiveObservation observation;
    auto receiving_result = mx::spawn(observed_receiver(pair.receiver, observation));
    auto&& _muxio_try_201 = receiving_result;
    if (!_muxio_try_201) co_return mx::fail(std::move(_muxio_try_201).error());
    auto receiving = std::move(*receiving_result);
    REQUIRE(receiving.valid());
    auto&& _muxio_try_204 = co_await observation.registered.wait();
    if (!_muxio_try_204) co_return mx::fail(std::move(_muxio_try_204).error());
    receiving.cancel();
    auto cancelled = co_await receiving;
    REQUIRE(cancelled && !*cancelled &&
            is_error(cancelled->error(), std::errc::operation_canceled));
    REQUIRE(observation.deliveries.load(std::memory_order_acquire) == 0);
    auto&& _muxio_try_210 = pair.sender.try_send(29);
    if (!_muxio_try_210) co_return mx::fail(std::move(_muxio_try_210).error());
    auto received = co_await pair.receiver.recv();
    auto&& _muxio_try_212 = received;
    if (!_muxio_try_212) co_return mx::fail(std::move(_muxio_try_212).error());
    REQUIRE(*received == 29);
    auto closed = pair.receiver.try_recv();
    REQUIRE(!closed && is_closed(closed.error()));
    co_return true;
}

mx::task<mx::status<mx::error_code>> send_live_payload(
    mx::channel::oneshot::Sender<LivePayload>& sender, LivePayload payload) {
    auto operation = sender.send(std::move(payload));
    auto&& _muxio_try_222 = co_await operation;
    if (!_muxio_try_222) co_return mx::fail(std::move(_muxio_try_222).error());
    co_return {};
}

mx::task<mx::status<mx::error_code>> send_live_payload_observed(
    mx::channel::oneshot::Sender<LivePayload>& sender, LivePayload payload,
    mx::sync::Event& registered) {
    auto operation = sender.send(std::move(payload));
    ObservedWait observed{operation, &registered};
    auto&& _muxio_try_231 = co_await observed;
    if (!_muxio_try_231) co_return mx::fail(std::move(_muxio_try_231).error());
    co_return {};
}

mx::task<mx::expected<bool, mx::error_code>> canceled_send_before_start_drops_payload_and_closes() {
    std::atomic<int> live{0};
    auto made = mx::channel::make_oneshot<LivePayload>();
    auto&& _muxio_try_238 = made;
    if (!_muxio_try_238) co_return mx::fail(std::move(_muxio_try_238).error());
    auto pair = std::move(*made);

    if (active_scheduler == "local") {
        // Constructing the operation eagerly places its payload in the lazy
        // child frame. LocalRuntime then makes cancel-before-first-poll exact.
        auto child_result = mx::spawn(
            send_live_payload(pair.sender, LivePayload{live, 31}));
        auto&& _muxio_try_246 = child_result;
        if (!_muxio_try_246) co_return mx::fail(std::move(_muxio_try_246).error());
        auto child = std::move(*child_result);
        REQUIRE(child.valid() && live.load(std::memory_order_relaxed) == 1);
        child.cancel();
        auto cancelled = co_await child;
        REQUIRE(cancelled && !*cancelled &&
                is_error(cancelled->error(), std::errc::operation_canceled));
    } else {
        // WorkStealing may start a spawned child before cancel() returns. Use
        // a named helper with a registered send awaiter; cancellation can race
        // its synchronous publication, so verify either terminal outcome.
        mx::sync::Event registered;
        auto child_result = mx::spawn(send_live_payload_observed(
            pair.sender, LivePayload{live, 31}, registered));
        auto&& _muxio_try_260 = child_result;
        if (!_muxio_try_260) co_return mx::fail(std::move(_muxio_try_260).error());
        auto child = std::move(*child_result);
        REQUIRE(child.valid());
        auto&& _muxio_try_263 = co_await registered.wait();
        if (!_muxio_try_263) co_return mx::fail(std::move(_muxio_try_263).error());
        child.cancel();
        auto result = co_await child;
        if (result && *result) {
            auto received = co_await pair.receiver.recv();
            auto&& _muxio_try_268 = received;
            if (!_muxio_try_268) co_return mx::fail(std::move(_muxio_try_268).error());
            REQUIRE(received->value() == 31);
            REQUIRE(live.load(std::memory_order_relaxed) == 1);
        } else {
            REQUIRE(!result || is_error(result.error(), std::errc::operation_canceled) ||
                    (!*result && is_error(result->error(), std::errc::operation_canceled)));
            auto closed = co_await pair.receiver.recv();
            REQUIRE(!closed && is_closed(closed.error()));
        }
    }
    REQUIRE(live.load(std::memory_order_relaxed) == 0);
    if (active_scheduler == "local") {
        auto closed = co_await pair.receiver.recv();
        REQUIRE(!closed && is_closed(closed.error()));
    }
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> receive_grant_cancellation_race_returns_exactly_once() {
    int cancellation_wins = 0;
    int grant_wins = 0;
    for (int iteration = 0; iteration < race_iterations; ++iteration) {
        auto made = mx::channel::make_oneshot<int>();
        auto&& _muxio_try_291 = made;
        if (!_muxio_try_291) co_return mx::fail(std::move(_muxio_try_291).error());
        auto pair = std::move(*made);
        ReceiveObservation observation;
        auto receiving_result = mx::spawn(observed_receiver(pair.receiver, observation));
    auto&& _muxio_try_295 = receiving_result;
    if (!_muxio_try_295) co_return mx::fail(std::move(_muxio_try_295).error());
    auto receiving = std::move(*receiving_result);
        REQUIRE(receiving.valid());
        auto&& _muxio_try_298 = co_await observation.registered.wait();
        if (!_muxio_try_298) co_return mx::fail(std::move(_muxio_try_298).error());
        if (iteration % 2 == 0) {
            receiving.cancel();
            auto cancelled = co_await receiving;
            REQUIRE(cancelled && !*cancelled &&
                    is_error(cancelled->error(), std::errc::operation_canceled));
            REQUIRE(observation.deliveries.load(std::memory_order_acquire) == 0);
            ++cancellation_wins;
            auto&& _muxio_try_306 = pair.sender.try_send(iteration);
            if (!_muxio_try_306) co_return mx::fail(std::move(_muxio_try_306).error());
            auto preserved = co_await pair.receiver.recv();
            auto&& _muxio_try_308 = preserved;
            if (!_muxio_try_308) co_return mx::fail(std::move(_muxio_try_308).error());
            REQUIRE(*preserved == iteration);
        } else {
            // Publication grants the already-registered receive. A subsequent
            // cancellation request must not turn that grant into a lost value.
            auto&& _muxio_try_313 = pair.sender.try_send(iteration);
            if (!_muxio_try_313) co_return mx::fail(std::move(_muxio_try_313).error());
            receiving.cancel();
            auto&& _muxio_try_315 = co_await receiving;
            if (!_muxio_try_315) co_return mx::fail(std::move(_muxio_try_315).error());
            REQUIRE(observation.deliveries.load(std::memory_order_acquire) == 1);
            REQUIRE(observation.value == iteration);
            ++grant_wins;
        }
        auto exactly_once = pair.receiver.try_recv();
        REQUIRE(!exactly_once && is_closed(exactly_once.error()));
    }
    std::fprintf(stderr, "EVIDENCE channel receive_races=%d cancelled=%d granted=%d\n",
                 race_iterations, cancellation_wins, grant_wins);
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> try_full_or_duplicate_and_empty_semantics() {
    auto made = mx::channel::make_oneshot<int>();
    auto&& _muxio_try_330 = made;
    if (!_muxio_try_330) co_return mx::fail(std::move(_muxio_try_330).error());
    auto pair = std::move(*made);
    auto empty = pair.receiver.try_recv();
    REQUIRE(!empty && is_error(empty.error(), std::errc::resource_unavailable_try_again));
    auto&& _muxio_try_334 = pair.sender.try_send(37);
    if (!_muxio_try_334) co_return mx::fail(std::move(_muxio_try_334).error());
    auto full = pair.sender.try_send(38);
    REQUIRE(!full && is_closed(full.error()));
    auto async_full = co_await pair.sender.send(39);
    REQUIRE(!async_full && is_closed(async_full.error()));
    auto received = pair.receiver.try_recv();
    auto&& _muxio_try_340 = received;
    if (!_muxio_try_340) co_return mx::fail(std::move(_muxio_try_340).error());
    REQUIRE(*received == 37);
    auto after_consume = pair.sender.try_send(40);
    REQUIRE(!after_consume && is_closed(after_consume.error()));

    auto moved_sender = std::move(pair.sender);
    auto moved_receiver = std::move(pair.receiver);
    auto moved_from_send = pair.sender.try_send(41);
    REQUIRE(!moved_from_send &&
            is_error(moved_from_send.error(), std::errc::operation_not_permitted));
    auto moved_from_async_send = co_await pair.sender.send(41);
    REQUIRE(!moved_from_async_send &&
            is_error(moved_from_async_send.error(), std::errc::operation_not_permitted));
    auto moved_from_sender_close = pair.sender.close();
    REQUIRE(!moved_from_sender_close &&
            is_error(moved_from_sender_close.error(), std::errc::operation_not_permitted));
    auto moved_from_recv = pair.receiver.try_recv();
    REQUIRE(!moved_from_recv &&
            is_error(moved_from_recv.error(), std::errc::operation_not_permitted));
    auto moved_from_async_recv = co_await pair.receiver.recv();
    REQUIRE(!moved_from_async_recv &&
            is_error(moved_from_async_recv.error(), std::errc::operation_not_permitted));
    auto moved_from_receiver_close = pair.receiver.close();
    REQUIRE(!moved_from_receiver_close &&
            is_error(moved_from_receiver_close.error(), std::errc::operation_not_permitted));
    auto&& _muxio_try_365 = moved_receiver.close();
    if (!_muxio_try_365) co_return mx::fail(std::move(_muxio_try_365).error());
    auto closed_send = moved_sender.try_send(42);
    REQUIRE(!closed_send && is_closed(closed_send.error()));
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> move_only_payload_live_count_exactly_once() {
    std::atomic<int> live{0};
    auto made = mx::channel::make_oneshot<LivePayload>();
    auto&& _muxio_try_374 = made;
    if (!_muxio_try_374) co_return mx::fail(std::move(_muxio_try_374).error());
    auto pair = std::move(*made);
    auto&& _muxio_try_376 = co_await pair.sender.send(LivePayload{live, 43});
    if (!_muxio_try_376) co_return mx::fail(std::move(_muxio_try_376).error());
    REQUIRE(live.load(std::memory_order_relaxed) == 1);
    {
        auto received = co_await pair.receiver.recv();
        auto&& _muxio_try_380 = received;
        if (!_muxio_try_380) co_return mx::fail(std::move(_muxio_try_380).error());
        REQUIRE(received->value() == 43);
        REQUIRE(live.load(std::memory_order_relaxed) == 1);
    }
    // The count observes the payload resource, not temporary destructor calls.
    REQUIRE(live.load(std::memory_order_relaxed) == 0);
    auto closed = pair.receiver.try_recv();
    REQUIRE(!closed && is_closed(closed.error()));
    REQUIRE(live.load(std::memory_order_relaxed) == 0);
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> close_send_recv_stress() {
    for (int iteration = 0; iteration < race_iterations; ++iteration) {
        auto made = mx::channel::make_oneshot<int>();
        auto&& _muxio_try_395 = made;
        if (!_muxio_try_395) co_return mx::fail(std::move(_muxio_try_395).error());
        auto pair = std::move(*made);
        ReceiveObservation observation;
        auto receiving_result = mx::spawn(observed_receiver(pair.receiver, observation));
    auto&& _muxio_try_399 = receiving_result;
    if (!_muxio_try_399) co_return mx::fail(std::move(_muxio_try_399).error());
    auto receiving = std::move(*receiving_result);
        REQUIRE(receiving.valid());
        auto&& _muxio_try_402 = co_await observation.registered.wait();
        if (!_muxio_try_402) co_return mx::fail(std::move(_muxio_try_402).error());
        if (iteration % 3 != 0) {
            const auto closed = iteration % 3 == 1
                ? pair.sender.close()
                : pair.receiver.close();
            auto&& _muxio_try_407 = closed;
            if (!_muxio_try_407) co_return mx::fail(std::move(_muxio_try_407).error());
            auto result = co_await receiving;
            REQUIRE(result && !*result && is_closed(result->error()));
            REQUIRE(observation.deliveries.load(std::memory_order_acquire) == 0);
            auto rejected = pair.sender.try_send(iteration);
            REQUIRE(!rejected && is_closed(rejected.error()));
        } else {
            auto sent = pair.sender.try_send(iteration);
            auto closed = pair.sender.close();
            auto&& _muxio_try_416 = sent;
            if (!_muxio_try_416) co_return mx::fail(std::move(_muxio_try_416).error());
            auto&& _muxio_try_417 = closed;
            if (!_muxio_try_417) co_return mx::fail(std::move(_muxio_try_417).error());
            auto&& _muxio_try_418 = co_await receiving;
            if (!_muxio_try_418) co_return mx::fail(std::move(_muxio_try_418).error());
            REQUIRE(observation.deliveries.load(std::memory_order_acquire) == 1);
            REQUIRE(observation.value == iteration);
        }
        auto terminal = pair.receiver.try_recv();
        REQUIRE(!terminal && is_closed(terminal.error()));
        auto&& _muxio_try_424 = co_await mx::yield_now();
        if (!_muxio_try_424) co_return mx::fail(std::move(_muxio_try_424).error());
    }
    co_return true;
}

mx::task<mx::expected<bool, mx::error_code>> foreign_thread_try_send_to_active_Local_receiver() {
    auto made = mx::channel::make_oneshot<int>();
    auto&& _muxio_try_431 = made;
    if (!_muxio_try_431) co_return mx::fail(std::move(_muxio_try_431).error());
    auto pair = std::move(*made);
    ReceiveObservation observation;
    auto receiving_result = mx::spawn(observed_receiver(pair.receiver, observation));
    auto&& _muxio_try_435 = receiving_result;
    if (!_muxio_try_435) co_return mx::fail(std::move(_muxio_try_435).error());
    auto receiving = std::move(*receiving_result);
    REQUIRE(receiving.valid());
    auto&& _muxio_try_438 = co_await observation.registered.wait();
    if (!_muxio_try_438) co_return mx::fail(std::move(_muxio_try_438).error());
    mx::status<mx::error_code> foreign_result;
    std::jthread producer{[&]() noexcept {
        foreign_result = pair.sender.try_send(47);
    }};
    producer.join();
    auto&& _muxio_try_444 = foreign_result;
    if (!_muxio_try_444) co_return mx::fail(std::move(_muxio_try_444).error());
    auto&& _muxio_try_445 = co_await receiving;
    if (!_muxio_try_445) co_return mx::fail(std::move(_muxio_try_445).error());
    REQUIRE(observation.deliveries.load(std::memory_order_acquire) == 1);
    REQUIRE(observation.value == 47);
    std::fprintf(stderr, "EVIDENCE channel foreign_try_send scheduler=%.*s active_receiver=1\n",
                 static_cast<int>(active_scheduler.size()), active_scheduler.data());
    co_return true;
}

using CaseFunction = mx::task<mx::expected<bool, mx::error_code>> (*)();
struct TestCase {
    std::string_view name;
    CaseFunction run;
};

constexpr std::array cases{
    TestCase{"send_before_receive", &send_before_receive},
    TestCase{"receive_before_send", &receive_before_send},
    TestCase{"sender_close_drains_then_closed", &sender_close_drains_then_closed},
    TestCase{"receiver_close_rejects_send", &receiver_close_rejects_send},
    TestCase{"canceled_receive_preserves_message_for_next_recv",
             &canceled_receive_preserves_message_for_next_recv},
    TestCase{"canceled_send_before_start_drops_payload_and_closes",
             &canceled_send_before_start_drops_payload_and_closes},
    TestCase{"receive_grant_cancellation_race_returns_exactly_once",
             &receive_grant_cancellation_race_returns_exactly_once},
    TestCase{"try_full_or_duplicate_and_empty_semantics",
             &try_full_or_duplicate_and_empty_semantics},
    TestCase{"move_only_payload_live_count_exactly_once",
             &move_only_payload_live_count_exactly_once},
    TestCase{"close_send_recv_stress", &close_send_recv_stress},
    TestCase{"foreign_thread_try_send_to_active_Local_receiver",
             &foreign_thread_try_send_to_active_Local_receiver},
};

template <mx::Scheduler S>
bool run_case(std::size_t workers, std::string_view scheduler, const TestCase& test) {
    for (int iteration = 0; iteration < repetitions; ++iteration) {
        std::fprintf(stderr, "BEGIN scheduler=%.*s case=%.*s repeat=%d/%d\n",
            static_cast<int>(scheduler.size()), scheduler.data(),
            static_cast<int>(test.name.size()), test.name.data(), iteration + 1, repetitions);
        // Each repetition owns a fresh Runtime, including all channel cases in
        // --all runs. No scheduler, reactor, or task state is reused by a suite.
        auto result = [&]() {
            if constexpr (std::same_as<S, mx::LocalScheduler>) {
                mx::LocalRuntime runtime;
                return runtime.block_on(test.run());
            } else {
                mx::Runtime<S> runtime{mx::WorkStealingOptions{.worker_threads = workers}};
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
    for (int i = 1; i < argc; ++i) {
        const std::string_view arg{argv[i]};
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
                : run_case<mx::WorkStealingScheduler>(scheduler == "1" ? 1 : 4, scheduler, test);
            failed += !passed;
        }
    }
    std::printf("SUMMARY cases=%d failed=%d repeats=%d\n", executed, failed, repetitions);
    return failed == 0 ? 0 : 1;
}
