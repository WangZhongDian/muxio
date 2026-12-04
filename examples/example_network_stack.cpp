#include <muxio/muxio.hpp>

#include <array>
#include <cstdio>
#include <cstdint>
#include <string>
#include <string_view>
#include <system_error>
#include <unistd.h>
#include <utility>

namespace mx = muxio;
namespace net = muxio::io::net;

namespace {

mx::task<mx::status<mx::error_code>> framed_echo(net::TcpListener listener) {
    auto accepted = co_await listener.accept();
    if (!accepted) {
        co_return mx::fail(accepted.error());
    }
    mx::io::Framed<net::TcpStream, mx::io::LinesCodec> framed{std::move(*accepted)};
    auto line = co_await framed.next();
    if (!line) {
        co_return mx::fail(line.error());
    }
    auto echoed = co_await framed.send(*line);
    if (!echoed) {
        co_return mx::fail(echoed.error());
    }
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> unix_echo(net::UnixListener listener) {
    auto accepted = co_await listener.accept();
    if (!accepted) {
        co_return mx::fail(accepted.error());
    }
    std::array<char, 32> buffer{};
    auto read = co_await accepted->read_exactly(buffer.data(), 4);
    if (!read) {
        co_return mx::fail(read.error());
    }
    auto written = co_await accepted->write_all(
        std::string_view{buffer.data(), 4});
    if (!written) {
        co_return mx::fail(written.error());
    }
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::expected<bool, mx::error_code>> demo() {
    // CPU-bound work is moved off the scheduler workers entirely.
    auto work = mx::spawn_blocking([] {
        std::uint64_t sum = 0;
        for (std::uint64_t i = 1; i <= 5'000'000; ++i) {
            sum += i;
        }
        return sum;
    });
    auto sum = co_await std::move(work);
    if (!sum) {
        co_return mx::fail(sum.error());
    }
    std::printf("blocking pool: 1..5,000,000 = %llu\n",
                static_cast<unsigned long long>(*sum));

    // UDP datagrams carry the peer address with every receive.
    auto udp_server = net::UdpSocket::bind(net::Ipv4Endpoint::loopback(0));
    auto udp_client = net::UdpSocket::bind(net::Ipv4Endpoint::loopback(0));
    if (!udp_server || !udp_client) {
        co_return mx::fail(std::errc::state_not_recoverable);
    }
    auto sent = co_await udp_client->send_to("ping", udp_server->local_endpoint());
    if (!sent) {
        co_return mx::fail(sent.error());
    }
    std::array<char, 16> datagram{};
    auto received = co_await udp_server->recv_from(datagram.data(), datagram.size());
    if (!received) {
        co_return mx::fail(received.error());
    }
    std::printf("udp: %zu bytes from %s: %.*s\n", received->first,
                received->second.to_string().c_str(),
                static_cast<int>(received->first), datagram.data());
    auto replied = co_await udp_server->send_to("pong", received->second);
    if (!replied) {
        co_return mx::fail(replied.error());
    }
    auto answer = co_await udp_client->recv_from(datagram.data(), datagram.size());
    if (!answer) {
        co_return mx::fail(answer.error());
    }
    std::printf("udp reply: %.*s\n", static_cast<int>(answer->first), datagram.data());

    // Unix-domain streams share the same reactor registration and awaiters.
    const std::string path =
        "/tmp/muxio_example_" + std::to_string(::getpid()) + ".sock";
    ::unlink(path.c_str());
    auto unix_endpoint = net::UnixEndpoint::parse(path);
    if (!unix_endpoint) {
        co_return mx::fail(unix_endpoint.error());
    }
    auto unix_listener = net::UnixListener::bind(*unix_endpoint);
    if (!unix_listener) {
        co_return mx::fail(unix_listener.error());
    }
    auto unix_server_submission = mx::spawn(unix_echo(std::move(*unix_listener)));
    if (!unix_server_submission) {
        co_return mx::fail(unix_server_submission.error());
    }
    auto unix_server = std::move(*unix_server_submission);
    auto unix_client = co_await net::connect(*unix_endpoint);
    if (!unix_client) {
        co_return mx::fail(unix_client.error());
    }
    auto unix_written = co_await unix_client->write_all("unix");
    if (!unix_written) {
        co_return mx::fail(unix_written.error());
    }
    std::array<char, 8> unix_buffer{};
    auto unix_read = co_await unix_client->read_exactly(unix_buffer.data(), 4);
    if (!unix_read) {
        co_return mx::fail(unix_read.error());
    }
    std::printf("unix: %.*s\n", 4, unix_buffer.data());
    auto unix_joined = co_await std::move(unix_server);
    if (!unix_joined) {
        co_return mx::fail(std::errc::protocol_error);
    }
    ::unlink(path.c_str());

    // A codec turns the byte stream into whole lines on both sides.
    auto bound = net::TcpListener::bind(net::Ipv4Endpoint::loopback(0));
    if (!bound) {
        co_return mx::fail(bound.error());
    }
    const std::uint16_t port = bound->local_port();
    auto codec_server_submission = mx::spawn(framed_echo(std::move(*bound)));
    if (!codec_server_submission) {
        co_return mx::fail(codec_server_submission.error());
    }
    auto codec_server = std::move(*codec_server_submission);
    auto stream = co_await net::connect(
        net::Endpoint{net::Ipv4Endpoint::loopback(port)});
    if (!stream) {
        co_return mx::fail(stream.error());
    }
    mx::io::Framed<net::TcpStream, mx::io::LinesCodec> framed{std::move(*stream)};
    if (auto sent_line = co_await framed.send("hello codecs"); !sent_line) {
        co_return mx::fail(sent_line.error());
    }
    auto line = co_await framed.next();
    if (!line) {
        co_return mx::fail(line.error());
    }
    std::printf("codec: %s\n", line->c_str());
    auto codec_joined = co_await std::move(codec_server);
    if (!codec_joined) {
        co_return mx::fail(std::errc::protocol_error);
    }

    // Name resolution runs on the blocking pool and races every address.
    auto resolved = co_await net::resolve("localhost", 80);
    if (!resolved) {
        co_return mx::fail(resolved.error());
    }
    std::printf("dns: localhost -> %zu address(es)\n", resolved->size());
    co_return true;
}

} // namespace

int main() {
    mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 4}};
    auto result = runtime.block_on(demo());
    if (!result) {
        std::printf("runtime error: %s\n", result.error().message().c_str());
        return 1;
    }
    if (!*result) {
        std::printf("demo failed\n");
        return 1;
    }
    return 0;
}
