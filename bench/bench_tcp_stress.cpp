#include <muxio/muxio.hpp>

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>
#include <utility>
#include <vector>

namespace mx = muxio;
namespace net = muxio::io::net;
using Clock = std::chrono::steady_clock;

namespace {

void print_section(const char* title) {
    std::printf("\n================================================================================\n");
    std::printf(" %s\n", title);
    std::printf("================================================================================\n");
}

// ---------------------------------------------------------------------------
// 1. Multi-Connection Concurrent TCP Echo Stress
// ---------------------------------------------------------------------------

mx::task<mx::status<mx::error_code>> echo_session_handler(net::TcpStream stream,
                                                          std::size_t rounds,
                                                          std::size_t payload_size) {
    std::vector<char> buf(payload_size, 0);
    for (std::size_t r = 0; r < rounds; ++r) {
        auto rd = co_await stream.read_exactly(buf.data(), buf.size());
        if (!rd) {
            co_return mx::fail(std::move(rd).error());
        }
        auto wr = co_await stream.write_all(buf.data(), buf.size());
        if (!wr) {
            co_return mx::fail(std::move(wr).error());
        }
    }
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> multi_accept_server(const net::TcpListener& listener,
                                                         std::size_t connections,
                                                         std::size_t rounds,
                                                         std::size_t payload_size) {
    std::vector<mx::JoinHandle<mx::status<mx::error_code>>> sessions;
    sessions.reserve(connections);

    for (std::size_t i = 0; i < connections; ++i) {
        auto accepted = co_await listener.accept();
        if (!accepted) {
            co_return mx::fail(std::move(accepted).error());
        }
        auto submitted = mx::spawn(
            echo_session_handler(std::move(*accepted), rounds, payload_size));
        if (!submitted) {
            for (auto& child : sessions) {
                child.cancel();
            }
            for (auto& child : sessions) {
                (void)co_await std::move(child);
            }
            co_return mx::fail(submitted.error());
        }
        sessions.push_back(std::move(*submitted));
    }

    for (std::size_t i = 0; i < connections; ++i) {
        auto r = co_await std::move(sessions[i]);
        if (!r) {
            co_return mx::fail(std::move(r).error());
        }
    }
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> echo_client_worker(net::Endpoint endpoint,
                                                        std::size_t client_id,
                                                        std::size_t rounds,
                                                        std::size_t payload_size) {
    auto connected = co_await net::connect(endpoint);
    if (!connected) {
        co_return mx::fail(std::move(connected).error());
    }
    auto stream = std::move(*connected);

    std::vector<char> tx(payload_size, static_cast<char>('A' + (client_id % 26)));
    std::vector<char> rx(payload_size, 0);

    for (std::size_t r = 0; r < rounds; ++r) {
        tx[0] = static_cast<char>(r & 0xff);
        auto wr = co_await stream.write_all(tx.data(), tx.size());
        if (!wr) {
            co_return mx::fail(std::move(wr).error());
        }
        auto rd = co_await stream.read_exactly(rx.data(), rx.size());
        if (!rd) {
            co_return mx::fail(std::move(rd).error());
        }
        if (rx[0] != tx[0] || rx[payload_size - 1] != tx[payload_size - 1]) {
            co_return mx::fail(std::errc::protocol_error);
        }
    }
    co_return mx::status<mx::error_code>{};
}

template <mx::Scheduler S>
bool run_concurrent_echo_stress(const char* label,
                                mx::Runtime<S>& runtime,
                                std::size_t connections,
                                std::size_t rounds,
                                std::size_t payload_size) {
    double elapsed_ms = 0.0;

    auto driver = [&]() -> mx::task<mx::status<mx::error_code>> {
        auto bound = net::TcpListener::bind(0);
        if (!bound) {
            co_return mx::fail(std::move(bound).error());
        }
        auto listener = std::move(*bound);
        const net::Endpoint ep = listener.local_endpoint();

        auto server_submission = mx::spawn(
            multi_accept_server(listener, connections, rounds, payload_size));
        if (!server_submission) {
            co_return mx::fail(server_submission.error());
        }
        auto server = std::move(*server_submission);

        std::vector<mx::JoinHandle<mx::status<mx::error_code>>> clients;
        clients.reserve(connections);

        const auto t0 = Clock::now();
        for (std::size_t i = 0; i < connections; ++i) {
            auto submitted = mx::spawn(echo_client_worker(ep, i, rounds, payload_size));
            if (!submitted) {
                for (auto& child : clients) {
                    child.cancel();
                }
                for (auto& child : clients) {
                    (void)co_await std::move(child);
                }
                if (server.valid()) {
                    server.cancel();
                    (void)co_await std::move(server);
                }
                co_return mx::fail(submitted.error());
            }
            clients.push_back(std::move(*submitted));
        }

        for (std::size_t i = 0; i < connections; ++i) {
            auto cr = co_await std::move(clients[i]);
            if (!cr) {
                if (server.valid()) {
                    server.cancel();
                    (void)co_await std::move(server);
                }
                co_return mx::fail(std::move(cr).error());
            }
        }
        auto sr = co_await std::move(server);
        if (!sr) {
            if (server.valid()) {
                server.cancel();
                (void)co_await std::move(server);
            }
            co_return mx::fail(std::move(sr).error());
        }
        const auto t1 = Clock::now();
        elapsed_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
        co_return mx::status<mx::error_code>{};
    };

    auto res = runtime.block_on(driver());
    if (!res) {
        std::printf("  [FAIL] %s concurrent echo stress failed\n", label);
        return false;
    }

    const std::size_t total_rtt = connections * rounds;
    const double qps = (static_cast<double>(total_rtt) * 1000.0) / elapsed_ms;
    const double avg_rtt_us = (elapsed_ms * 1000.0) / static_cast<double>(total_rtt);
    std::printf("  %-30s | %3zu conns x %3zu rounds (%5zu RTT, %3zuB) | %7.2f ms | %8.2f K req/s | %6.2f us/req\n",
                label, connections, rounds, total_rtt, payload_size,
                elapsed_ms, qps / 1e3, avg_rtt_us);
    return true;
}

// ---------------------------------------------------------------------------
// 2. Bulk TCP Streaming Throughput (64 MB in 32 KB Chunks)
// ---------------------------------------------------------------------------

mx::task<mx::status<mx::error_code>> stream_sink_server(const net::TcpListener& listener,
                                                        std::size_t chunk_size,
                                                        std::size_t chunk_count,
                                                        std::uint64_t& bytes_received) {
    auto accepted = co_await listener.accept();
    if (!accepted) {
        co_return mx::fail(std::move(accepted).error());
    }
    auto stream = std::move(*accepted);
    std::vector<char> buf(chunk_size, 0);

    std::uint64_t total = 0;
    for (std::size_t i = 0; i < chunk_count; ++i) {
        auto rd = co_await stream.read_exactly(buf.data(), buf.size());
        if (!rd) {
            co_return mx::fail(std::move(rd).error());
        }
        total += *rd;
    }
    char ack = 1;
    auto wr = co_await stream.write_all(&ack, 1);
    if (!wr) {
        co_return mx::fail(std::move(wr).error());
    }
    bytes_received = total;
    co_return mx::status<mx::error_code>{};
}

template <mx::Scheduler S>
bool run_bulk_stream_bench(const char* label,
                           mx::Runtime<S>& runtime,
                           std::size_t chunk_size,
                           std::size_t chunk_count) {
    const std::uint64_t total_bytes =
        static_cast<std::uint64_t>(chunk_size) * static_cast<std::uint64_t>(chunk_count);
    std::uint64_t bytes_received = 0;
    double elapsed_ms = 0.0;

    auto driver = [&]() -> mx::task<mx::status<mx::error_code>> {
        auto bound = net::TcpListener::bind(0);
        if (!bound) {
            co_return mx::fail(std::move(bound).error());
        }
        auto listener = std::move(*bound);

        auto server_submission = mx::spawn(
            stream_sink_server(listener, chunk_size, chunk_count, bytes_received));
        if (!server_submission) {
            co_return mx::fail(server_submission.error());
        }
        auto server = std::move(*server_submission);

        auto connected = co_await net::connect(listener.local_endpoint());
        if (!connected) {
            if (server.valid()) {
                server.cancel();
                (void)co_await std::move(server);
            }
            co_return mx::fail(std::move(connected).error());
        }
        auto client = std::move(*connected);
        std::vector<char> payload(chunk_size, 'M');

        const auto t0 = Clock::now();
        for (std::size_t i = 0; i < chunk_count; ++i) {
            auto wr = co_await client.write_all(payload.data(), payload.size());
            if (!wr) {
                if (server.valid()) {
                    server.cancel();
                    (void)co_await std::move(server);
                }
                co_return mx::fail(std::move(wr).error());
            }
        }
        char ack = 0;
        auto rd = co_await client.read_exactly(&ack, 1);
        if (!rd) {
            if (server.valid()) {
                server.cancel();
                (void)co_await std::move(server);
            }
            co_return mx::fail(std::move(rd).error());
        }
        if (ack != 1) {
            if (server.valid()) {
                server.cancel();
                (void)co_await std::move(server);
            }
            co_return mx::fail(std::errc::protocol_error);
        }
        const auto t1 = Clock::now();
        elapsed_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();

        auto sr = co_await std::move(server);
        if (!sr) {
            if (server.valid()) {
                server.cancel();
                (void)co_await std::move(server);
            }
            co_return mx::fail(std::move(sr).error());
        }
        co_return mx::status<mx::error_code>{};
    };

    auto res = runtime.block_on(driver());
    if (!res || bytes_received != total_bytes) {
        std::printf("  [FAIL] %s bulk stream benchmark failed\n", label);
        return false;
    }

    const double total_mb = static_cast<double>(total_bytes) / (1024.0 * 1024.0);
    const double mb_per_sec = (total_mb * 1000.0) / elapsed_ms;
    std::printf("  %-30s | %6.1f MB (%2zu KB x %4zu chunks) | %7.2f ms | %8.2f MB/s (%5.2f GB/s)\n",
                label, total_mb, chunk_size / 1024, chunk_count,
                elapsed_ms, mb_per_sec, mb_per_sec / 1024.0);
    return true;
}

// ---------------------------------------------------------------------------
// 3. Short-Lived TCP Connection Churn Stress
// ---------------------------------------------------------------------------

template <mx::Scheduler S>
bool run_connection_churn_stress(const char* label,
                                 mx::Runtime<S>& runtime,
                                 std::size_t waves,
                                 std::size_t conns_per_wave) {
    const std::size_t total_conns = waves * conns_per_wave;
    double elapsed_ms = 0.0;

    auto driver = [&]() -> mx::task<mx::status<mx::error_code>> {
        auto bound = net::TcpListener::bind(0);
        if (!bound) {
            co_return mx::fail(std::move(bound).error());
        }
        auto listener = std::move(*bound);
        const net::Endpoint ep = listener.local_endpoint();

        auto server_submission = mx::spawn(multi_accept_server(listener, total_conns, 1, 16));
        if (!server_submission) {
            co_return mx::fail(server_submission.error());
        }
        auto server = std::move(*server_submission);

        const auto t0 = Clock::now();
        for (std::size_t w = 0; w < waves; ++w) {
            std::vector<mx::JoinHandle<mx::status<mx::error_code>>> batch;
            batch.reserve(conns_per_wave);
            for (std::size_t c = 0; c < conns_per_wave; ++c) {
                auto submitted = mx::spawn(
                    echo_client_worker(ep, w * conns_per_wave + c, 1, 16));
                if (!submitted) {
                    for (auto& child : batch) {
                        child.cancel();
                    }
                    for (auto& child : batch) {
                        (void)co_await std::move(child);
                    }
                    if (server.valid()) {
                        server.cancel();
                        (void)co_await std::move(server);
                    }
                    co_return mx::fail(submitted.error());
                }
                batch.push_back(std::move(*submitted));
            }
            for (std::size_t c = 0; c < conns_per_wave; ++c) {
                auto r = co_await std::move(batch[c]);
                if (!r) {
                    if (server.valid()) {
                        server.cancel();
                        (void)co_await std::move(server);
                    }
                    co_return mx::fail(std::move(r).error());
                }
            }
        }
        auto sr = co_await std::move(server);
        if (!sr) {
            if (server.valid()) {
                server.cancel();
                (void)co_await std::move(server);
            }
            co_return mx::fail(std::move(sr).error());
        }
        const auto t1 = Clock::now();
        elapsed_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
        co_return mx::status<mx::error_code>{};
    };

    auto res = runtime.block_on(driver());
    if (!res) {
        std::printf("  [FAIL] %s connection churn stress failed\n", label);
        return false;
    }

    const double conns_per_sec = (static_cast<double>(total_conns) * 1000.0) / elapsed_ms;
    std::printf("  %-30s | %3zu waves x %2zu conns (%4zu total) | %7.2f ms | %8.2f conns/s | %6.1f us/conn\n",
                label, waves, conns_per_wave, total_conns, elapsed_ms, conns_per_sec,
                (elapsed_ms * 1000.0) / static_cast<double>(total_conns));
    return true;
}

} // namespace

int main() {
    std::printf("Muxio TCP Concurrent Connections, Bandwidth & Churn Stress Suite\n");

    print_section("1. Multi-Connection Concurrent TCP Echo Stress (64 Conns x 128 Rounds)");
    {
        mx::LocalRuntime local_rt;
        mx::DefaultRuntime ws4_rt{mx::WorkStealingOptions{.worker_threads = 4}};
        if (!run_concurrent_echo_stress("LocalRuntime (inline epoll)", local_rt, 64, 128, 64) ||
            !run_concurrent_echo_stress("WorkStealing 4W (bg epoll)", ws4_rt, 64, 128, 64)) {
            return 1;
        }
    }

    print_section("2. High-Bandwidth Loopback TCP Streaming (64 MB in 32 KB Chunks)");
    {
        mx::LocalRuntime local_rt;
        mx::DefaultRuntime ws2_rt{mx::WorkStealingOptions{.worker_threads = 2}};
        if (!run_bulk_stream_bench("LocalRuntime (stream)", local_rt, 32 * 1024, 2048) ||
            !run_bulk_stream_bench("WorkStealing 2W (stream)", ws2_rt, 32 * 1024, 2048)) {
            return 1;
        }
    }

    print_section("3. Short-Lived TCP Connection Churn Stress (256 Connect + Echo + Close Cycles)");
    {
        mx::LocalRuntime local_rt;
        mx::DefaultRuntime ws4_rt{mx::WorkStealingOptions{.worker_threads = 4}};
        if (!run_connection_churn_stress("LocalRuntime (churn)", local_rt, 16, 16) ||
            !run_connection_churn_stress("WorkStealing 4W (churn)", ws4_rt, 16, 16)) {
            return 1;
        }
    }

    return 0;
}
