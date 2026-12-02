#include <muxio/muxio.hpp>

#include <array>
#include <cstddef>
#include <cstdio>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

namespace mx = muxio;
namespace net = muxio::io::net;

namespace {

constexpr std::size_t max_datagram = 2048;

/// Echo every datagram back to its source address. UDP has no connection, so
/// the sender endpoint returned by recv_from is the only reply address.
mx::task<mx::status<mx::error_code>> echo_loop(net::UdpSocket socket, int count) {
    std::array<char, max_datagram> buffer{};
    for (int i = 0; i < count; ++i) {
        auto received = co_await socket.recv_from(buffer.data(), buffer.size());
        if (!received) {
            std::printf("server: recv_from failed: %s\n",
                        received.error().message().c_str());
            co_return mx::fail(received.error());
        }
        std::printf("server <- %zu bytes from %s\n", received->first,
                    received->second.to_string().c_str());
        auto sent = co_await socket.send_to(buffer.data(), received->first,
                                            received->second);
        if (!sent) {
            std::printf("server: send_to failed: %s\n",
                        sent.error().message().c_str());
            co_return mx::fail(sent.error());
        }
    }
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::expected<bool, mx::error_code>> demo(net::Endpoint endpoint) {
    auto bound = net::UdpSocket::bind(endpoint);
    if (!bound) {
        co_return mx::fail(bound.error());
    }
    auto server = std::move(*bound);
    const net::Endpoint server_endpoint = server.local_endpoint();
    std::printf("udp echo server bound to %s\n",
                server_endpoint.to_string().c_str());

    auto server_task = mx::spawn(echo_loop(std::move(server), 3));
    if (!server_task) {
        co_return mx::fail(server_task.error());
    }

    auto client = server_endpoint.is_ipv6()
                      ? net::UdpSocket::bind(net::Ipv6Endpoint::loopback(0))
                      : net::UdpSocket::bind(net::Ipv4Endpoint::loopback(0));
    if (!client) {
        co_return mx::fail(client.error());
    }

    constexpr std::array<std::string_view, 3> messages{"ping", "muxio", "udp"};
    std::array<char, max_datagram> reply{};
    for (const std::string_view message : messages) {
        auto sent = co_await client->send_to(message, server_endpoint);
        if (!sent) {
            co_return mx::fail(sent.error());
        }
        std::printf("client -> %zu bytes to %s\n", *sent,
                    server_endpoint.to_string().c_str());

        auto received = co_await client->recv_from(reply.data(), reply.size());
        if (!received) {
            co_return mx::fail(received.error());
        }
        std::printf("client <- %zu bytes from %s: %.*s\n", received->first,
                    received->second.to_string().c_str(),
                    static_cast<int>(received->first), reply.data());
        if (received->first != message.size() ||
            std::string_view{reply.data(), received->first} != message) {
            co_return mx::fail(std::errc::protocol_error);
        }
    }

    auto joined = co_await std::move(*server_task);
    if (!joined) {
        co_return mx::fail(joined.error());
    }
    if (!*joined) {
        co_return mx::fail(joined->error());
    }
    co_return true;
}

} // namespace

int main(int argc, char** argv) {
    std::setvbuf(stdout, nullptr, _IOLBF, 4096);

    net::Endpoint endpoint = net::Endpoint::loopback(0);
    if (argc > 2) {
        std::fprintf(stderr, "usage: %s [host:port]\n", argv[0]);
        return 2;
    }
    if (argc == 2) {
        auto parsed = net::Endpoint::parse(argv[1]);
        if (!parsed) {
            std::fprintf(stderr, "invalid endpoint: %s\n", argv[1]);
            return 2;
        }
        endpoint = *parsed;
    }

    mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 2}};
    auto result = runtime.block_on(demo(endpoint));
    if (!result) {
        std::printf("runtime error: %s\n", result.error().message().c_str());
        return 1;
    }
    if (!*result) {
        std::printf("udp demo error: %s\n", result->error().message().c_str());
        return 1;
    }
    return 0;
}
