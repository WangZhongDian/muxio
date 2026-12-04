#include <muxio/muxio.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <utility>
#include <vector>

namespace mx = muxio;
using Clock = std::chrono::steady_clock;

namespace {

void print_section(const char* title) {
    std::printf("\n================================================================================\n");
    std::printf(" %s\n", title);
    std::printf("================================================================================\n");
}

// ---------------------------------------------------------------------------
// 1. Oneshot Channel 10,000 Pair Stress
// ---------------------------------------------------------------------------

mx::task<mx::status<mx::error_code>> oneshot_producer(
    mx::channel::oneshot::Sender<std::uint64_t> tx,
    std::uint64_t value) {
    auto sent = co_await tx.send(value);
    if (!sent) {
        co_return mx::fail(std::move(sent).error());
    }
    co_return mx::status<mx::error_code>{};
}

template <mx::Scheduler S>
bool run_oneshot_stress(const char* label, mx::Runtime<S>& runtime, std::size_t count) {
    std::uint64_t sum = 0;
    const std::uint64_t expected = (static_cast<std::uint64_t>(count) * (count + 1)) / 2;

    auto driver = [&]() -> mx::task<mx::status<mx::error_code>> {
        std::vector<mx::channel::oneshot::Receiver<std::uint64_t>> receivers;
        std::vector<mx::JoinHandle<mx::status<mx::error_code>>> producers;
        receivers.reserve(count);
        producers.reserve(count);

        for (std::size_t i = 0; i < count; ++i) {
            auto pair = mx::channel::make_oneshot<std::uint64_t>();
            if (!pair) {
                co_return mx::fail(std::move(pair).error());
            }
            receivers.push_back(std::move(pair->receiver));
            auto submitted = mx::spawn(oneshot_producer(std::move(pair->sender), i + 1));
            if (!submitted) {
                for (auto& child : producers) {
                    child.cancel();
                }
                for (auto& child : producers) {
                    (void)co_await std::move(child);
                }
                co_return mx::fail(submitted.error());
            }
            producers.push_back(std::move(*submitted));
        }

        for (std::size_t i = 0; i < count; ++i) {
            auto val = co_await receivers[i].recv();
            if (!val) {
                co_return mx::fail(std::move(val).error());
            }
            sum += *val;
        }
        for (std::size_t i = 0; i < count; ++i) {
            auto r = co_await std::move(producers[i]);
            if (!r) {
                co_return mx::fail(std::move(r).error());
            }
        }
        co_return mx::status<mx::error_code>{};
    };

    const auto t0 = Clock::now();
    auto res = runtime.block_on(driver());
    const auto t1 = Clock::now();

    if (!res || sum != expected) {
        std::printf("  [FAIL] %s oneshot stress failed\n", label);
        return false;
    }

    const double total_ns = std::chrono::duration<double, std::nano>(t1 - t0).count();
    std::printf("  %-34s | %6zu pairs  | %8.2f ms | %7.1f ns/msg | %8.2f K msgs/s\n",
                label, count, total_ns / 1e6, total_ns / static_cast<double>(count),
                (static_cast<double>(count) * 1e6) / total_ns);
    return true;
}

// ---------------------------------------------------------------------------
// 2. Bounded MPSC Channel SPSC Streaming Throughput
// ---------------------------------------------------------------------------

mx::task<mx::status<mx::error_code>> mpsc_producer_loop(
    mx::channel::mpsc::Sender<std::uint64_t> tx,
    std::uint64_t start_val,
    std::size_t messages) {
    for (std::size_t i = 0; i < messages; ++i) {
        auto sent = co_await tx.send(start_val + i);
        if (!sent) {
            co_return mx::fail(std::move(sent).error());
        }
    }
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> mpsc_consumer_loop(
    mx::channel::mpsc::Receiver<std::uint64_t> rx,
    std::size_t expected_messages,
    std::uint64_t& sum_out) {
    std::uint64_t sum = 0;
    std::size_t received = 0;
    while (received < expected_messages) {
        auto msg = co_await rx.recv();
        if (!msg) {
            co_return mx::fail(std::move(msg).error());
        }
        sum += *msg;
        ++received;
    }
    sum_out = sum;
    co_return mx::status<mx::error_code>{};
}

template <mx::Scheduler S>
bool run_mpsc_spsc_bench(const char* label,
                         mx::Runtime<S>& runtime,
                         std::size_t capacity,
                         std::size_t messages) {
    std::uint64_t sum = 0;
    const std::uint64_t expected = (static_cast<std::uint64_t>(messages) * (messages + 1)) / 2;

    auto driver = [&]() -> mx::task<mx::status<mx::error_code>> {
        auto chan = mx::channel::make_bounded<std::uint64_t>(capacity);
        if (!chan) {
            co_return mx::fail(std::move(chan).error());
        }
        auto prod_submission = mx::spawn(mpsc_producer_loop(std::move(chan->sender), 1, messages));
        if (!prod_submission) {
            co_return mx::fail(prod_submission.error());
        }
        auto prod = std::move(*prod_submission);
        auto cons_submission = mx::spawn(mpsc_consumer_loop(std::move(chan->receiver), messages, sum));
        if (!cons_submission) {
            prod.cancel();
            (void)co_await std::move(prod);
            co_return mx::fail(cons_submission.error());
        }
        auto cons = std::move(*cons_submission);

        auto pr = co_await std::move(prod);
        if (!pr) {
            co_return mx::fail(std::move(pr).error());
        }
        auto cr = co_await std::move(cons);
        if (!cr) {
            co_return mx::fail(std::move(cr).error());
        }
        co_return mx::status<mx::error_code>{};
    };

    const auto t0 = Clock::now();
    auto res = runtime.block_on(driver());
    const auto t1 = Clock::now();

    if (!res || sum != expected) {
        std::printf("  [FAIL] %s mpsc spsc failed\n", label);
        return false;
    }

    const double total_ns = std::chrono::duration<double, std::nano>(t1 - t0).count();
    std::printf("  %-34s | cap=%4zu | %6zu msgs | %8.2f ms | %7.1f ns/msg | %7.2f M msgs/s\n",
                label, capacity, messages, total_ns / 1e6,
                total_ns / static_cast<double>(messages),
                (static_cast<double>(messages) * 1e3) / total_ns);
    return true;
}

// ---------------------------------------------------------------------------
// 3. MPSC High-Contention Multi-Producer Fan-In (1,000 & 10,000 Producers)
// ---------------------------------------------------------------------------

template <mx::Scheduler S>
bool run_mpsc_fan_in_stress(const char* label,
                            mx::Runtime<S>& runtime,
                            std::size_t producers_count,
                            std::size_t msgs_per_producer,
                            std::size_t capacity) {
    const std::size_t total_messages = producers_count * msgs_per_producer;
    std::uint64_t sum = 0;
    const std::uint64_t expected_sum =
        static_cast<std::uint64_t>(producers_count) *
        ((static_cast<std::uint64_t>(msgs_per_producer) * (msgs_per_producer + 1)) / 2);

    auto driver = [&]() -> mx::task<mx::status<mx::error_code>> {
        auto chan = mx::channel::make_bounded<std::uint64_t>(capacity);
        if (!chan) {
            co_return mx::fail(std::move(chan).error());
        }

        std::vector<mx::JoinHandle<mx::status<mx::error_code>>> producers;
        producers.reserve(producers_count);

        auto cons_submission = mx::spawn(mpsc_consumer_loop(std::move(chan->receiver), total_messages, sum));
        if (!cons_submission) {
            co_return mx::fail(cons_submission.error());
        }
        auto cons = std::move(*cons_submission);

        for (std::size_t p = 0; p + 1 < producers_count; ++p) {
            auto cloned = chan->sender.clone();
            if (!cloned) {
                cons.cancel();
                for (auto& child : producers) child.cancel();
                for (auto& child : producers) (void)co_await std::move(child);
                (void)co_await std::move(cons);
                co_return mx::fail(std::move(cloned).error());
            }
            auto submitted = mx::spawn(
                mpsc_producer_loop(std::move(*cloned), 1, msgs_per_producer));
            if (!submitted) {
                cons.cancel();
                for (auto& child : producers) {
                    child.cancel();
                }
                for (auto& child : producers) {
                    (void)co_await std::move(child);
                }
                (void)co_await std::move(cons);
                co_return mx::fail(submitted.error());
            }
            producers.push_back(std::move(*submitted));
        }
        {
            auto submitted = mx::spawn(
                mpsc_producer_loop(std::move(chan->sender), 1, msgs_per_producer));
            if (!submitted) {
                cons.cancel();
                for (auto& child : producers) {
                    child.cancel();
                }
                for (auto& child : producers) {
                    (void)co_await std::move(child);
                }
                (void)co_await std::move(cons);
                co_return mx::fail(submitted.error());
            }
            producers.push_back(std::move(*submitted));
        }

        for (std::size_t p = 0; p < producers_count; ++p) {
            auto pr = co_await std::move(producers[p]);
            if (!pr) {
                co_return mx::fail(std::move(pr).error());
            }
        }
        auto cr = co_await std::move(cons);
        if (!cr) {
            co_return mx::fail(std::move(cr).error());
        }
        co_return mx::status<mx::error_code>{};
    };

    const auto t0 = Clock::now();
    auto res = runtime.block_on(driver());
    const auto t1 = Clock::now();

    if (!res || sum != expected_sum) {
        std::printf("  [FAIL] %s mpsc fan-in failed (sum=%llu/%llu)\n",
                    label, static_cast<unsigned long long>(sum),
                    static_cast<unsigned long long>(expected_sum));
        return false;
    }

    const double total_ns = std::chrono::duration<double, std::nano>(t1 - t0).count();
    std::printf("  %-34s | %5zu P x %3zu (%6zu msgs, cap=%3zu) | %8.2f ms | %7.1f ns/msg | %7.2f M msgs/s\n",
                label, producers_count, msgs_per_producer, total_messages, capacity,
                total_ns / 1e6, total_ns / static_cast<double>(total_messages),
                (static_cast<double>(total_messages) * 1e3) / total_ns);
    return true;
}

} // namespace

int main() {
    std::printf("Muxio Channel (Oneshot & Bounded MPSC) Throughput & Backpressure Stress Suite\n");

    print_section("1. channel::oneshot 10,000 Pair Fan-Out / Fan-In Stress");
    {
        mx::LocalRuntime local_rt;
        mx::DefaultRuntime ws4_rt{mx::WorkStealingOptions{.worker_threads = 4}};
        if (!run_oneshot_stress("LocalRuntime (10k oneshot)", local_rt, 10'000) ||
            !run_oneshot_stress("WorkStealing 4W (10k oneshot)", ws4_rt, 10'000)) {
            return 1;
        }
    }

    print_section("2. channel::mpsc Bounded SPSC Throughput (200,000 Messages across Capacities)");
    {
        constexpr std::size_t msgs = 200'000;
        mx::LocalRuntime local_rt;
        mx::DefaultRuntime ws2_rt{mx::WorkStealingOptions{.worker_threads = 2}};
        if (!run_mpsc_spsc_bench("LocalRuntime (SPSC)", local_rt, 1, msgs) ||
            !run_mpsc_spsc_bench("LocalRuntime (SPSC)", local_rt, 64, msgs) ||
            !run_mpsc_spsc_bench("LocalRuntime (SPSC)", local_rt, 1024, msgs) ||
            !run_mpsc_spsc_bench("WorkStealing 2W (SPSC)", ws2_rt, 1, msgs) ||
            !run_mpsc_spsc_bench("WorkStealing 2W (SPSC)", ws2_rt, 64, msgs) ||
            !run_mpsc_spsc_bench("WorkStealing 2W (SPSC)", ws2_rt, 1024, msgs)) {
            return 1;
        }
    }

    print_section("3. channel::mpsc High-Contention Multi-Producer Fan-In (1k & 10k Producers)");
    {
        mx::LocalRuntime local_rt;
        mx::DefaultRuntime ws4_rt{mx::WorkStealingOptions{.worker_threads = 4}};
        if (!run_mpsc_fan_in_stress("LocalRuntime (1k producers)", local_rt, 1'000, 100, 128) ||
            !run_mpsc_fan_in_stress("WorkStealing 4W (1k producers)", ws4_rt, 1'000, 100, 128) ||
            !run_mpsc_fan_in_stress("LocalRuntime (10k producers)", local_rt, 10'000, 5, 64) ||
            !run_mpsc_fan_in_stress("WorkStealing 4W (10k producers)", ws4_rt, 10'000, 5, 64)) {
            return 1;
        }
    }

    return 0;
}
