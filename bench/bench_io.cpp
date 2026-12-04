#include <muxio/muxio.hpp>

#include <array>
#include <chrono>
#include <cstdio>
#include <numeric>

namespace mx = muxio;
namespace net = muxio::io::net;
using Clock = std::chrono::steady_clock;

static mx::task<mx::status<mx::error_code>> echo_server(const net::TcpListener& listener, std::size_t rounds) {
    auto accepted = co_await listener.accept();
    auto&& _muxio_try_14 = accepted;
    if (!_muxio_try_14) {
        co_return mx::fail(std::move(_muxio_try_14).error());
    }
    char byte;
    for (std::size_t i = 0; i < rounds; ++i) {
        auto n = co_await accepted->read_exactly(&byte, 1);
        auto&& _muxio_try_18 = n;
        if (!_muxio_try_18) {
            co_return mx::fail(std::move(_muxio_try_18).error());
        }
        auto sent = co_await accepted->write_all(&byte, 1);
        auto&& _muxio_try_20 = sent;
        if (!_muxio_try_20) {
            co_return mx::fail(std::move(_muxio_try_20).error());
        }
    }
    co_return mx::status<mx::error_code>{};
}

static mx::task<mx::status<mx::error_code>> round_trip(std::size_t rounds, std::uint64_t* total_ns) {
    auto bound = net::TcpListener::bind(0);
    auto&& _muxio_try_27 = bound;
    if (!_muxio_try_27) {
        co_return mx::fail(std::move(_muxio_try_27).error());
    }
    auto listener = std::move(*bound);
    auto server_submission = mx::spawn(echo_server(listener, rounds));
    if (!server_submission) {
        co_return mx::fail(server_submission.error());
    }
    auto server = std::move(*server_submission);
    auto connected = co_await net::connect(
        "127.0.0.1:" + std::to_string(listener.local_port()));
    auto&& _muxio_try_33 = connected;
    if (!_muxio_try_33) {
        server.cancel();
        (void)co_await std::move(server);
        co_return mx::fail(std::move(_muxio_try_33).error());
    }
    char sent = 'x';
    char received = 0;
    for (std::size_t i = 0; i < rounds; ++i) {
        const auto begin = Clock::now();
        auto n = co_await connected->write_all(&sent, 1);
        auto&& _muxio_try_39 = n;
        if (!_muxio_try_39) {
            server.cancel();
            (void)co_await std::move(server);
            co_return mx::fail(std::move(_muxio_try_39).error());
        }
        auto r = co_await connected->read_exactly(&received, 1);
        auto&& _muxio_try_41 = r;
        if (!_muxio_try_41) {
            server.cancel();
            (void)co_await std::move(server);
            co_return mx::fail(std::move(_muxio_try_41).error());
        }
        *total_ns += static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - begin).count());
    }
    while (!server.done()) {
        auto&& _muxio_try_46 = co_await mx::sleep_for(std::chrono::microseconds{1});
        if (!_muxio_try_46) {
            server.cancel();
            (void)co_await std::move(server);
            co_return mx::fail(std::move(_muxio_try_46).error());
        }
    }
    auto server_result = co_await std::move(server);
    if (!server_result) {
        co_return mx::fail(std::move(server_result).error());
    }
    if (received != sent) {
        co_return mx::fail(std::errc::protocol_error);
    }
    co_return mx::status<mx::error_code>{};
}

int main() {
    constexpr std::size_t warmup = 128;
    constexpr std::size_t rounds = 2048;
    std::uint64_t total_ns = 0;
    auto r = mx::block_on(round_trip(warmup + rounds, &total_ns));
    if (!r) {
        std::printf("I/O benchmark runtime failed: %s\n", r.error().message().c_str());
        return 1;
    }

    std::printf("TCP 1-byte round trip: %.0f ns (%zu samples)\n",
                static_cast<double>(total_ns) / (warmup + rounds), warmup + rounds);
    return 0;
}
