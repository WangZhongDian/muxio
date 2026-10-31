#include <muxio/muxio.hpp>

#include <array>
#include <chrono>
#include <cstdio>
#include <numeric>

namespace mx = muxio;
namespace net = muxio::io::net;
using Clock = std::chrono::steady_clock;

static mx::task<void> echo_server(const net::TcpListener& listener, std::size_t rounds) {
    auto accepted = co_await listener.accept();
    MUXIO_CO_TRY(accepted);
    char byte;
    for (std::size_t i = 0; i < rounds; ++i) {
        auto n = co_await accepted->read_exactly(&byte, 1);
        MUXIO_CO_TRY(n);
        auto sent = co_await accepted->write_all(&byte, 1);
        MUXIO_CO_TRY(sent);
    }
    co_return {};
}

static mx::task<std::uint64_t> round_trip(std::size_t rounds, std::uint64_t* total_ns) {
    auto bound = net::TcpListener::bind(0);
    MUXIO_CO_TRY(bound);
    auto listener = std::move(*bound);
    auto server = mx::spawn(echo_server(listener, rounds));
    auto connected = co_await net::connect(
        "127.0.0.1:" + std::to_string(listener.local_port()));
    MUXIO_CO_TRY(connected);
    char sent = 'x';
    char received = 0;
    for (std::size_t i = 0; i < rounds; ++i) {
        const auto begin = Clock::now();
        auto n = co_await connected->write_all(&sent, 1);
        MUXIO_CO_TRY(n);
        auto r = co_await connected->read_exactly(&received, 1);
        MUXIO_CO_TRY(r);
        *total_ns += static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - begin).count());
    }
    while (!server.done()) {
        MUXIO_CO_TRY(co_await mx::sleep_for(std::chrono::microseconds{1}));
    }
    co_return received == sent ? 0 : 1;
}

int main() {
    constexpr std::size_t warmup = 128;
    constexpr std::size_t rounds = 2048;
    std::uint64_t total_ns = 0;
    auto r = mx::block_on(round_trip(warmup + rounds, &total_ns));
    if (!r || *r != 0) {
        std::printf("I/O benchmark failed\n");
        return 1;
    }
    std::printf("TCP 1-byte round trip: %.0f ns (%zu samples)\n",
                static_cast<double>(total_ns) / (warmup + rounds), warmup + rounds);
    return 0;
}
