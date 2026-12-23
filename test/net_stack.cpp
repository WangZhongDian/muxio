#include <muxio/muxio.hpp>

#include <array>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#if !defined(_WIN32)
#  include <unistd.h>
#endif

using namespace std::chrono_literals;
namespace mx = muxio;
namespace net = muxio::io::net;

static int g_fail = 0;

#define CHECK(condition)                                                       \
    do {                                                                       \
        if (!(condition)) {                                                    \
            std::printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #condition);   \
            ++g_fail;                                                          \
        }                                                                      \
    } while (0)

#define REQUIRE(condition)                                                     \
    do {                                                                       \
        if (!(condition)) {                                                    \
            std::printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #condition);   \
            co_return false;                                                   \
        }                                                                      \
    } while (0)

using Probe = mx::task<mx::expected<bool, mx::error_code>> (*)();

#if !defined(_WIN32)
static std::string socket_path(const char* suffix) {
    return "/tmp/muxio_net_" + std::to_string(::getpid()) + "_" + suffix + ".sock";
}
#endif

static mx::task<mx::status<mx::error_code>> tcp_echo_once(net::TcpListener listener,
                                                          std::string payload) {
    auto accepted = co_await listener.accept();
    if (!accepted) {
        co_return mx::fail(accepted.error());
    }
    std::array<char, 64> buffer{};
    auto read = co_await accepted->read_exactly(buffer.data(), payload.size());
    if (!read) {
        co_return mx::fail(read.error());
    }
    if (*read != payload.size() ||
        std::string_view{buffer.data(), payload.size()} != payload) {
        co_return mx::fail(std::errc::protocol_error);
    }
    auto written = co_await accepted->write_all(payload);
    if (!written) {
        co_return mx::fail(written.error());
    }
    co_return mx::status<mx::error_code>{};
}

static mx::task<mx::expected<bool, mx::error_code>> endpoint_probe() {
    constexpr auto v4 = net::Ipv4Endpoint::parse("127.0.0.1:8080");
    static_assert(v4 && v4->port() == 8080);
    const auto v6 = net::Ipv6Endpoint::parse("[2001:db8::1]:443");
    REQUIRE(v6.has_value());
    REQUIRE(v6->port() == 443);
    REQUIRE(v6->address()[0] == 0x20 && v6->address()[1] == 0x01);
    REQUIRE(v6->address()[15] == 1);
    REQUIRE(v6->to_string() == "[2001:db8::1]:443");

    const auto mapped = net::Ipv6Endpoint::parse("[::ffff:127.0.0.1]:80");
    REQUIRE(mapped.has_value());
    REQUIRE(mapped->address()[10] == 0xFF && mapped->address()[11] == 0xFF);
    REQUIRE(mapped->address()[12] == 127);
    REQUIRE(mapped->to_string() == "[::ffff:7f00:1]:80");

    const auto scoped = net::Ipv6Endpoint::parse("[fe80::1%3]:80");
    REQUIRE(scoped.has_value());
    REQUIRE(scoped->scope_id() == 3);
    REQUIRE(scoped->to_string() == "[fe80::1%3]:80");
    REQUIRE(!net::Ipv6Endpoint::parse("[::1]"));
    REQUIRE(!net::Ipv6Endpoint::parse("[1:2:3:4:5:6:7:8:9]:1"));
    REQUIRE(!net::Ipv6Endpoint::parse("[1::2::3]:1"));
    REQUIRE(!net::Ipv6Endpoint::parse("[gggg::1]:1"));

    const auto unix_path = net::UnixEndpoint::parse("/tmp/muxio.sock");
    REQUIRE(unix_path.has_value() && !unix_path->is_abstract());
    const auto abstract_name = net::UnixEndpoint::parse("@muxio");
    REQUIRE(abstract_name.has_value() && abstract_name->is_abstract());
    REQUIRE(abstract_name->path() == "muxio");
    REQUIRE(!net::UnixEndpoint::parse("relative.sock"));

    const auto endpoint = net::Endpoint::parse("[::1]:9000");
    REQUIRE(endpoint.has_value());
    REQUIRE(endpoint->is_ipv6());
    REQUIRE(endpoint->family() == net::AddressFamily::ipv6);
    REQUIRE(endpoint->port() == 9000);
    REQUIRE(endpoint->as_ipv4() == nullptr);
    REQUIRE(endpoint->as_ipv6() != nullptr);
    REQUIRE(endpoint->to_string() == "[::1]:9000");

    const auto unix_endpoint = net::Endpoint::parse("@abstract");
    REQUIRE(unix_endpoint.has_value());
    REQUIRE(unix_endpoint->is_unix());
    REQUIRE(unix_endpoint->port() == 0);
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> ipv6_tcp_probe() {
    auto bound = net::TcpListener::bind(net::Ipv6Endpoint::loopback(0));
    if (!bound) {
        std::printf("SKIP ipv6_tcp: %s\n", bound.error().message().c_str());
        co_return true;
    }
    auto listener = std::move(*bound);
    REQUIRE(listener.local_endpoint().is_ipv6());
    const std::uint16_t port = listener.local_port();
    auto server_admission = mx::spawn(tcp_echo_once(std::move(listener), "ipv6"));
    if (!server_admission) co_return mx::fail(server_admission.error());
    auto server = std::move(*server_admission);
    auto client = co_await net::connect(net::Endpoint{net::Ipv6Endpoint::loopback(port)});
    REQUIRE(client.has_value());
    auto sent = co_await client->write_all("ipv6");
    REQUIRE(sent.has_value());
    std::array<char, 16> buffer{};
    auto read = co_await client->read_exactly(buffer.data(), 4);
    REQUIRE(read.has_value());
    REQUIRE((std::string_view{buffer.data(), 4} == "ipv6"));
    auto joined = co_await std::move(server);
    REQUIRE(joined.has_value());
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> dual_stack_probe() {
    auto bound = net::TcpListener::bind(
        net::Ipv6Endpoint::any(0),
        net::TcpListenerOptions{.backlog = 64, .dual_stack = true, .reuse_port = false});
    if (!bound) {
        std::printf("SKIP dual_stack: %s\n", bound.error().message().c_str());
        co_return true;
    }
    auto listener = std::move(*bound);
    const std::uint16_t port = listener.local_port();
    auto server_admission = mx::spawn(tcp_echo_once(std::move(listener), "dual"));
    if (!server_admission) co_return mx::fail(server_admission.error());
    auto server = std::move(*server_admission);
    auto client = co_await net::connect(net::Endpoint{net::Ipv4Endpoint::loopback(port)});
    REQUIRE(client.has_value());
    REQUIRE(client->local_endpoint().has_value());
    REQUIRE(client->local_endpoint()->is_ipv4());
    auto sent = co_await client->write_all("dual");
    REQUIRE(sent.has_value());
    std::array<char, 16> buffer{};
    auto read = co_await client->read_exactly(buffer.data(), 4);
    REQUIRE(read.has_value());
    REQUIRE((std::string_view{buffer.data(), 4} == "dual"));
    auto joined = co_await std::move(server);
    REQUIRE(joined.has_value());
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> udp_v4_probe() {
    auto server = net::UdpSocket::bind(net::Ipv4Endpoint::loopback(0));
    auto client = net::UdpSocket::bind(net::Ipv4Endpoint::loopback(0));
    REQUIRE(server.has_value());
    REQUIRE(client.has_value());
    REQUIRE(server->local_endpoint().is_ipv4());
    REQUIRE(client->local_endpoint().is_ipv4());

    auto sent = co_await client->send_to("ping", server->local_endpoint());
    REQUIRE(sent.has_value());
    REQUIRE(*sent == 4);

    std::array<char, 32> buffer{};
    auto received = co_await server->recv_from(buffer.data(), buffer.size());
    REQUIRE(received.has_value());
    REQUIRE(received->first == 4);
    REQUIRE((std::string_view{buffer.data(), 4} == "ping"));
    REQUIRE(received->second.is_ipv4());
    REQUIRE(received->second.port() == client->local_endpoint().port());

    auto reply = co_await server->send_to("pong", received->second);
    REQUIRE(reply.has_value());
    auto got = co_await client->recv_from(buffer.data(), buffer.size());
    REQUIRE(got.has_value());
    REQUIRE(got->first == 4);
    REQUIRE((std::string_view{buffer.data(), 4} == "pong"));
    REQUIRE(got->second.port() == server->local_endpoint().port());

    REQUIRE(client->connect(server->local_endpoint()).has_value());
    auto connected_send = co_await client->send("connected");
    REQUIRE(connected_send.has_value());
    auto second = co_await server->recv_from(buffer.data(), buffer.size());
    REQUIRE(second.has_value());
    REQUIRE(second->first == 9);
    REQUIRE((std::string_view{buffer.data(), 9} == "connected"));
    auto connected_reply = co_await server->send_to("back", second->second);
    REQUIRE(connected_reply.has_value());
    auto connected_recv = co_await client->recv(buffer.data(), buffer.size());
    REQUIRE(connected_recv.has_value());
    REQUIRE(*connected_recv == 4);
    REQUIRE((std::string_view{buffer.data(), 4} == "back"));
    co_return true;
}

static mx::task<mx::expected<std::pair<std::size_t, net::Endpoint>, mx::error_code>>
udp_recv_once(net::UdpSocket socket, char* buffer, std::size_t size) {
    using result_type = std::expected<std::pair<std::size_t, net::Endpoint>, mx::error_code>;
    auto received = co_await socket.recv_from(buffer, size);
    if (!received) {
        co_return mx::fail(received.error());
    }
    co_return result_type{std::move(*received)};
}

static mx::task<mx::expected<bool, mx::error_code>> udp_pending_recv_probe() {
    auto server = net::UdpSocket::bind(net::Ipv4Endpoint::loopback(0));
    auto client = net::UdpSocket::bind(net::Ipv4Endpoint::loopback(0));
    REQUIRE(server.has_value());
    REQUIRE(client.has_value());
    const net::Endpoint server_endpoint = server->local_endpoint();
    std::array<char, 32> buffer{};
    auto pending_admission = mx::spawn(
        udp_recv_once(std::move(*server), buffer.data(), buffer.size()));
    if (!pending_admission) co_return mx::fail(pending_admission.error());
    auto pending = std::move(*pending_admission);
    // Let the child submit its recv first; this is the EAGAIN path that a
    // completion backend must turn into a pending request rather than an
    // immediate operation_in_progress result.
    auto yielded = co_await mx::yield_now();
    REQUIRE(yielded.has_value());
    auto sent = co_await client->send_to("pending", server_endpoint);
    REQUIRE(sent.has_value());
    auto received = co_await std::move(pending);
    REQUIRE(received.has_value());
    REQUIRE(received->first == 7);
    REQUIRE((std::string_view{buffer.data(), 7} == "pending"));
    REQUIRE(received->second.is_ipv4());
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> udp_v6_probe() {
    auto server = net::UdpSocket::bind(net::Ipv6Endpoint::loopback(0));
    if (!server) {
        std::printf("SKIP udp_v6: %s\n", server.error().message().c_str());
        co_return true;
    }
    auto client = net::UdpSocket::bind(net::Ipv6Endpoint::loopback(0));
    REQUIRE(client.has_value());
    auto sent = co_await client->send_to("v6", server->local_endpoint());
    REQUIRE(sent.has_value());
    std::array<char, 16> buffer{};
    auto received = co_await server->recv_from(buffer.data(), buffer.size());
    REQUIRE(received.has_value());
    REQUIRE(received->first == 2);
    REQUIRE((std::string_view{buffer.data(), 2} == "v6"));
    REQUIRE(received->second.is_ipv6());
    co_return true;
}

#if !defined(_WIN32)
static mx::task<mx::status<mx::error_code>> unix_echo_once(net::UnixListener listener,
                                                           std::string payload) {
    auto accepted = co_await listener.accept();
    if (!accepted) {
        co_return mx::fail(accepted.error());
    }
    std::array<char, 64> buffer{};
    auto read = co_await accepted->read_exactly(buffer.data(), payload.size());
    if (!read) {
        co_return mx::fail(read.error());
    }
    auto written = co_await accepted->write_all(payload);
    if (!written) {
        co_return mx::fail(written.error());
    }
    co_return mx::status<mx::error_code>{};
}

static mx::task<mx::expected<bool, mx::error_code>> unix_stream_probe() {
    const std::string path = socket_path("stream");
    ::unlink(path.c_str());
    auto endpoint = net::UnixEndpoint::parse(path);
    REQUIRE(endpoint.has_value());
    auto bound = net::UnixListener::bind(*endpoint);
    REQUIRE(bound.has_value());
    auto listener = std::move(*bound);
    REQUIRE(listener.local_endpoint().is_unix());

    auto server_admission = mx::spawn(unix_echo_once(std::move(listener), "unix-stream"));
    if (!server_admission) co_return mx::fail(server_admission.error());
    auto server = std::move(*server_admission);
    auto client = co_await net::connect(*endpoint);
    REQUIRE(client.has_value());
    REQUIRE(client->peer_endpoint().has_value());
    REQUIRE(client->peer_endpoint()->is_unix());
    auto sent = co_await client->write_all("unix-stream");
    REQUIRE(sent.has_value());
    std::array<char, 32> buffer{};
    auto read = co_await client->read_exactly(buffer.data(), 11);
    REQUIRE(read.has_value());
    REQUIRE((std::string_view{buffer.data(), 11} == "unix-stream"));
    auto joined = co_await std::move(server);
    REQUIRE(joined.has_value());
    REQUIRE(client->shutdown(net::ShutdownMode::both).has_value());
    ::unlink(path.c_str());
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> unix_dgram_probe() {
    const std::string first = socket_path("dgram_a");
    const std::string second = socket_path("dgram_b");
    ::unlink(first.c_str());
    ::unlink(second.c_str());
    auto first_endpoint = net::UnixEndpoint::parse(first);
    auto second_endpoint = net::UnixEndpoint::parse(second);
    REQUIRE(first_endpoint.has_value());
    REQUIRE(second_endpoint.has_value());
    auto a = net::UnixDatagram::bind(*first_endpoint);
    auto b = net::UnixDatagram::bind(*second_endpoint);
    REQUIRE(a.has_value());
    REQUIRE(b.has_value());

    auto sent = co_await a->send_to("unix-dgram", *second_endpoint);
    REQUIRE(sent.has_value());
    std::array<char, 32> buffer{};
    auto received = co_await b->recv_from(buffer.data(), buffer.size());
    REQUIRE(received.has_value());
    REQUIRE(received->first == 10);
    REQUIRE((std::string_view{buffer.data(), 10} == "unix-dgram"));
    REQUIRE(received->second.path() == first);
    auto reply = co_await b->send_to("reply", received->second);
    REQUIRE(reply.has_value());
    auto got = co_await a->recv_from(buffer.data(), buffer.size());
    REQUIRE(got.has_value());
    REQUIRE(got->first == 5);
    REQUIRE((std::string_view{buffer.data(), 5} == "reply"));
    ::unlink(first.c_str());
    ::unlink(second.c_str());
    co_return true;
}
#endif

static mx::task<mx::expected<bool, mx::error_code>> socket_options_probe() {
    auto bound = net::TcpListener::bind(net::Ipv4Endpoint::loopback(0));
    REQUIRE(bound.has_value());
    auto listener = std::move(*bound);
    auto server_admission = mx::spawn(tcp_echo_once(std::move(listener), "opts"));
    if (!server_admission) co_return mx::fail(server_admission.error());
    auto server = std::move(*server_admission);
    auto client = co_await net::connect(
        net::Endpoint{net::Ipv4Endpoint::loopback(listener.local_port())});
    REQUIRE(client.has_value());

    REQUIRE(client->set_nodelay(true).has_value());
    REQUIRE(client->set_keepalive(true).has_value());
    REQUIRE(client->set_keepalive(
                net::KeepAliveOptions{.idle = 30s, .interval = 5s, .retries = 2})
                .has_value());
    REQUIRE(client->set_linger(false, 0).has_value());
    REQUIRE(client->set_recv_buffer_size(16 * 1024).has_value());
    REQUIRE(client->set_send_buffer_size(16 * 1024).has_value());
    auto peer = client->peer_endpoint();
    REQUIRE(peer.has_value());
    REQUIRE(peer->is_ipv4());
    REQUIRE(peer->port() == listener.local_port());
    auto local = client->local_endpoint();
    REQUIRE(local.has_value());
    REQUIRE(local->is_ipv4());
    REQUIRE(*local->as_ipv4() == net::Ipv4Endpoint::loopback(local->port()));

    auto sent = co_await client->write_all("opts");
    REQUIRE(sent.has_value());
    std::array<char, 8> buffer{};
    auto read = co_await client->read_exactly(buffer.data(), 4);
    REQUIRE(read.has_value());
    REQUIRE((std::string_view{buffer.data(), 4} == "opts"));
    auto joined = co_await std::move(server);
    REQUIRE(joined.has_value());

    REQUIRE(client->shutdown(net::ShutdownMode::write).has_value());
    auto eof = co_await client->read(buffer.data(), buffer.size());
    REQUIRE(eof.has_value());
    REQUIRE(*eof == 0);
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> reuse_port_probe() {
    const net::TcpListenerOptions options{
        .backlog = 64, .dual_stack = false, .reuse_port = true};
    auto first = net::TcpListener::bind(net::Ipv4Endpoint::loopback(0), options);
    if (!first) {
        std::printf("SKIP reuse_port: %s\n", first.error().message().c_str());
        co_return true;
    }
    const std::uint16_t port = first->local_port();
    auto second = net::TcpListener::bind(net::Ipv4Endpoint::loopback(port), options);
    REQUIRE(second.has_value());
    REQUIRE(second->local_port() == port);
    co_return true;
}

static mx::task<mx::expected<std::size_t, mx::error_code>> write_vectored_all(
    net::TcpStream& stream, std::vector<net::IoSlice>& slices) {
    std::size_t total = 0;
    while (!slices.empty()) {
        auto written = co_await stream.writev(
            std::span<const net::IoSlice>{slices.data(), slices.size()});
        if (!written) {
            co_return mx::fail(written.error());
        }
        if (*written == 0) {
            co_return mx::fail(std::errc::broken_pipe);
        }
        total += *written;
        std::size_t consumed = *written;
        while (!slices.empty() && consumed >= slices.front().size) {
            consumed -= slices.front().size;
            slices.erase(slices.begin());
        }
        if (!slices.empty()) {
            slices.front().data =
                static_cast<const char*>(slices.front().data) + consumed;
            slices.front().size -= consumed;
        }
    }
    co_return total;
}

static mx::task<mx::expected<std::size_t, mx::error_code>> read_vectored_exactly(
    net::TcpStream& stream, std::vector<net::IoSliceMut>& slices, std::size_t expected) {
    std::size_t total = 0;
    while (total < expected) {
        auto read = co_await stream.readv(std::span<net::IoSliceMut>{
            slices.data(), slices.size()});
        if (!read) {
            co_return mx::fail(read.error());
        }
        if (*read == 0) {
            co_return mx::fail(mx::detail::no_message_available_ec());
        }
        total += *read;
        std::size_t consumed = *read;
        while (!slices.empty() && consumed >= slices.front().size) {
            consumed -= slices.front().size;
            slices.erase(slices.begin());
        }
        if (!slices.empty()) {
            slices.front().data =
                static_cast<char*>(slices.front().data) + consumed;
            slices.front().size -= consumed;
        }
    }
    co_return total;
}

static mx::task<mx::status<mx::error_code>> vectored_echo_once(
    net::TcpListener listener, char* received, std::size_t size) {
    auto accepted = co_await listener.accept();
    if (!accepted) {
        co_return mx::fail(accepted.error());
    }
    std::array<net::IoSliceMut, 3> slices{{
        net::IoSliceMut{received, 3},
        net::IoSliceMut{received + 3, 3},
        net::IoSliceMut{received + 6, 5},
    }};
    std::vector<net::IoSliceMut> remaining{slices.begin(), slices.end()};
    auto total = co_await read_vectored_exactly(*accepted, remaining, size);
    if (!total) {
        co_return mx::fail(total.error());
    }
    auto written = co_await accepted->write_all(received, size);
    if (!written) {
        co_return mx::fail(written.error());
    }
    co_return mx::status<mx::error_code>{};
}

static mx::task<mx::expected<bool, mx::error_code>> vectored_probe() {
    auto bound = net::TcpListener::bind(net::Ipv4Endpoint::loopback(0));
    REQUIRE(bound.has_value());
    auto listener = std::move(*bound);
    const std::uint16_t port = listener.local_port();
    std::array<char, 11> received{};
    auto server_admission = mx::spawn(
        vectored_echo_once(std::move(listener), received.data(), received.size()));
    if (!server_admission) co_return mx::fail(server_admission.error());
    auto server = std::move(*server_admission);

    auto client = co_await net::connect(
        net::Endpoint{net::Ipv4Endpoint::loopback(port)});
    REQUIRE(client.has_value());

    constexpr std::string_view expected = "Hello-world";
    std::array<char, 3> first{'H', 'e', 'l'};
    std::array<char, 3> second{'l', 'o', '-'};
    std::array<char, 5> third{'w', 'o', 'r', 'l', 'd'};
    std::vector<net::IoSlice> writes{
        net::IoSlice{first.data(), first.size()},
        net::IoSlice{second.data(), second.size()},
        net::IoSlice{third.data(), third.size()},
    };
    auto written = co_await write_vectored_all(*client, writes);
    REQUIRE(written.has_value());
    REQUIRE(*written == expected.size());

    auto reply = co_await client->read_exactly(received.data(), received.size());
    REQUIRE(reply.has_value());
    REQUIRE((std::string_view{received.data(), received.size()} == expected));

    std::array<net::IoSlice, net::max_iovecs + 1> too_many{};
    auto rejected = co_await client->writev(
        std::span<const net::IoSlice>{too_many.data(), too_many.size()});
    REQUIRE(!rejected);
    REQUIRE(rejected.error() == std::make_error_code(std::errc::invalid_argument));

    auto joined = co_await std::move(server);
    REQUIRE(joined.has_value());
    co_return true;
}

static mx::task<mx::status<mx::error_code>> readable_peer_script(
    net::TcpStream peer, std::string_view payload, std::chrono::milliseconds delay,
    std::chrono::milliseconds hold_open) {
    auto slept = co_await mx::sleep_for(delay);
    if (!slept) co_return mx::fail(slept.error());
    if (!payload.empty()) {
        auto sent = co_await mx::timeout(5s, peer.write_all(payload));
        if (!sent) co_return mx::fail(sent.error());
        if (*sent != payload.size()) co_return mx::fail(std::errc::io_error);
    } else if (auto shut = peer.shutdown(net::ShutdownMode::write); !shut) {
        co_return shut;
    }
    if (hold_open > 0ms) {
        slept = co_await mx::sleep_for(hold_open);
        if (!slept) co_return mx::fail(slept.error());
    }
    co_return mx::status<mx::error_code>{};
}

static mx::task<mx::expected<net::TcpStream, mx::error_code>> readable_client_pair(
    net::TcpListener& listener) {
    auto client = co_await mx::timeout(
        5s, net::connect(net::Endpoint{net::Ipv4Endpoint::loopback(listener.local_port())}));
    if (!client) co_return mx::fail(client.error());
    co_return std::move(*client);
}

static mx::task<mx::expected<std::size_t, mx::error_code>> read_once(
    net::TcpStream& stream, void* buffer, std::size_t size) {
    co_return co_await stream.read(buffer, size);
}

static mx::task<mx::status<mx::error_code>> join_readable_peer(
    mx::JoinHandle<mx::status<mx::error_code>> handle) {
    co_return co_await std::move(handle);
}

static mx::task<mx::expected<bool, mx::error_code>> tcp_readable_probe() {
    // a) readable() must suspend while no data is available, complete with 0
    //    once data arrives, and leave the payload untouched for read_exactly.
    {
        auto bound = net::TcpListener::bind(net::Ipv4Endpoint::loopback(0));
        REQUIRE(bound.has_value());
        auto listener = std::move(*bound);
        auto client = co_await readable_client_pair(listener);
        REQUIRE(client.has_value());
        auto accepted = co_await mx::timeout(5s, listener.accept());
        REQUIRE(accepted.has_value());

        // No writer exists yet and the parent still owns `accepted`, so the
        // socket is guaranteed to be empty during this early timeout check.
        auto early = co_await mx::timeout(50ms, client->readable());
        REQUIRE(!early.has_value());
        REQUIRE(early.error() == std::errc::timed_out);

        constexpr std::string_view payload = "readiness-payload";
        auto writer_admission =
            mx::spawn(readable_peer_script(std::move(*accepted), payload, 20ms, 0ms));
        if (!writer_admission) co_return mx::fail(writer_admission.error());
        auto writer = std::move(*writer_admission);

        auto ready = co_await mx::timeout(5s, client->readable());
        REQUIRE(ready.has_value());
        REQUIRE(*ready == 0);

        std::array<char, 32> buffer{};
        auto read = co_await mx::timeout(5s, client->read_exactly(buffer.data(), payload.size()));
        REQUIRE(read.has_value());
        REQUIRE(*read == payload.size());
        REQUIRE((std::string_view{buffer.data(), payload.size()} == payload));

        auto joined = co_await mx::timeout(5s, join_readable_peer(std::move(writer)));
        REQUIRE(joined.has_value());
    }

    // b) Partial read clears the readiness latch while unread bytes remain
    //    buffered; readable() must still finish via muxio::timeout with 0 and
    //    the remaining bytes must arrive intact while `accepted` stays open.
    {
        auto bound = net::TcpListener::bind(net::Ipv4Endpoint::loopback(0));
        REQUIRE(bound.has_value());
        auto listener = std::move(*bound);
        auto client = co_await readable_client_pair(listener);
        REQUIRE(client.has_value());
        auto accepted = co_await mx::timeout(5s, listener.accept());
        REQUIRE(accepted.has_value());

        constexpr std::string_view payload = "0123456789";
        auto sent = co_await mx::timeout(5s, accepted->write_all(payload));
        REQUIRE(sent.has_value());
        REQUIRE(*sent == payload.size());

        auto ready = co_await mx::timeout(5s, client->readable());
        REQUIRE(ready.has_value());
        REQUIRE(*ready == 0);

        std::array<char, 32> buffer{};
        auto partial = co_await mx::timeout(5s, read_once(*client, buffer.data(), 3));
        REQUIRE(partial.has_value());
        REQUIRE(*partial >= 1 && *partial <= 3);
        REQUIRE(std::string_view(buffer.data(), *partial) == payload.substr(0, *partial));

        auto residual = co_await mx::timeout(5s, client->readable());
        REQUIRE(residual.has_value());
        REQUIRE(*residual == 0);

        const std::string_view remainder = payload.substr(*partial);
        auto rest = co_await mx::timeout(5s, client->read_exactly(buffer.data(), remainder.size()));
        REQUIRE(rest.has_value());
        REQUIRE(*rest == remainder.size());
        REQUIRE((std::string_view{buffer.data(), remainder.size()} == remainder));
    }

    // c) EOF/hangup completes readable() and subsequent reads still see EOF (0).
    {
        auto bound = net::TcpListener::bind(net::Ipv4Endpoint::loopback(0));
        REQUIRE(bound.has_value());
        auto listener = std::move(*bound);
        auto client = co_await readable_client_pair(listener);
        REQUIRE(client.has_value());
        auto accepted = co_await mx::timeout(5s, listener.accept());
        REQUIRE(accepted.has_value());

        auto writer_admission =
            mx::spawn(readable_peer_script(std::move(*accepted), {}, 50ms, 0ms));
        if (!writer_admission) co_return mx::fail(writer_admission.error());
        auto writer = std::move(*writer_admission);

        auto eof_ready = co_await mx::timeout(5s, client->readable());
        REQUIRE(eof_ready.has_value());
        REQUIRE(*eof_ready == 0);

        char byte = 0;
        auto eof = co_await mx::timeout(5s, read_once(*client, &byte, 1));
        REQUIRE(eof.has_value());
        REQUIRE(*eof == 0);

        auto repeated_eof_ready = co_await mx::timeout(5s, client->readable());
        REQUIRE(repeated_eof_ready.has_value());
        REQUIRE(*repeated_eof_ready == 0);

        auto joined = co_await mx::timeout(5s, join_readable_peer(std::move(writer)));
        REQUIRE(joined.has_value());
    }
    co_return true;
}

int main() {
    const Probe probes[] = {
        &endpoint_probe,
        &ipv6_tcp_probe,
        &dual_stack_probe,
        &udp_v4_probe,
        &udp_v6_probe,
        &udp_pending_recv_probe,
#if !defined(_WIN32)
        &unix_stream_probe,
        &unix_dgram_probe,
#endif
        &socket_options_probe,
        &reuse_port_probe,
        &vectored_probe,
        &tcp_readable_probe,
    };
    for (const Probe probe : probes) {
        mx::LocalRuntime local;
        auto local_result = local.block_on(probe());
        if (!local_result) {
            std::printf("FAIL local runtime: %s\n",
                        local_result.error().message().c_str());
            ++g_fail;
        } else if (!*local_result) {
            std::printf("FAIL local probe\n");
            ++g_fail;
        }
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 4}};
        auto result = runtime.block_on(probe());
        if (!result) {
            std::printf("FAIL ws4 runtime: %s\n", result.error().message().c_str());
            ++g_fail;
        } else if (!*result) {
            std::printf("FAIL ws4 probe\n");
            ++g_fail;
        }
    }
    if (g_fail == 0) {
        std::printf("ALL NET STACK TESTS PASSED\n");
        return 0;
    }
    std::printf("FAILED (%d)\n", g_fail);
    return 1;
}
