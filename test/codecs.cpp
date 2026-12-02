#include <muxio/muxio.hpp>

#include <array>
#include <cstdint>
#include <cstdio>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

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

static mx::task<mx::expected<net::TcpStream, mx::error_code>> accept_one(
    net::TcpListener listener) {
    co_return co_await listener.accept();
}

static mx::task<mx::expected<std::pair<net::TcpStream, net::TcpStream>, mx::error_code>>
tcp_pair() {
    using result_type = std::expected<std::pair<net::TcpStream, net::TcpStream>, mx::error_code>;
    auto bound = net::TcpListener::bind(net::Ipv4Endpoint::loopback(0));
    if (!bound) {
        co_return result_type{mx::fail(bound.error())};
    }
    auto listener = std::move(*bound);
    const std::uint16_t port = listener.local_port();
    auto server = mx::spawn(accept_one(std::move(listener)));
    if (!server) {
        co_return result_type{mx::fail(server.error())};
    }
    auto client = co_await net::connect(
        net::Endpoint{net::Ipv4Endpoint::loopback(port)});
    if (!client) {
        co_return result_type{mx::fail(client.error())};
    }
    auto accepted = co_await std::move(*server);
    if (!accepted) {
        co_return result_type{mx::fail(accepted.error())};
    }
    if (!*accepted) {
        co_return result_type{mx::fail((*accepted).error())};
    }
    co_return std::pair{std::move(*client), std::move(**accepted)};
}

static mx::task<mx::status<mx::error_code>> lines_echo_server(net::TcpStream stream,
                                                              int frames) {
    mx::io::Framed<net::TcpStream, mx::io::LinesCodec> framed{std::move(stream)};
    for (int i = 0; i < frames; ++i) {
        auto line = co_await framed.next();
        if (!line) {
            co_return mx::fail(line.error());
        }
        auto echo = co_await framed.send(*line);
        if (!echo) {
            co_return mx::fail(echo.error());
        }
    }
    co_return mx::status<mx::error_code>{};
}

static mx::task<mx::expected<bool, mx::error_code>> codec_unit_probe() {
    mx::io::LinesCodec lines;
    std::string buffer = "hel";
    auto partial = lines.decode(buffer);
    REQUIRE(partial.has_value());
    REQUIRE(!partial->has_value());
    REQUIRE(buffer == "hel");
    buffer += "lo\r\nrest";
    auto complete = lines.decode(buffer);
    REQUIRE(complete.has_value());
    REQUIRE(complete->has_value());
    REQUIRE(**complete == "hello");
    REQUIRE(buffer == "rest");

    std::string encoded;
    REQUIRE(lines.encode("out", encoded).has_value());
    REQUIRE(encoded == "out\n");
    REQUIRE((lines.encode(std::string(65 * 1024, 'x'), encoded).has_value() == false));

    mx::io::LinesCodec bounded{4};
    std::string too_long = "12345";
    auto bounded_result = bounded.decode(too_long);
    REQUIRE(!bounded_result);
    REQUIRE(bounded_result.error() == std::make_error_code(std::errc::message_size));
    REQUIRE(!bounded.encode("12345", encoded));

    mx::io::LengthDelimitedCodec length;
    std::string frame;
    REQUIRE(length.encode("abc", frame).has_value());
    REQUIRE(frame.size() == 7);
    REQUIRE(static_cast<unsigned char>(frame[0]) == 0);
    REQUIRE(static_cast<unsigned char>(frame[3]) == 3);
    REQUIRE(frame.substr(4) == "abc");

    std::string partial_frame = frame.substr(0, 2);
    auto waiting = length.decode(partial_frame);
    REQUIRE(waiting.has_value() && !waiting->has_value());
    partial_frame.append(frame.substr(2));
    auto decoded = length.decode(partial_frame);
    REQUIRE(decoded.has_value() && decoded->has_value());
    REQUIRE(**decoded == "abc");
    REQUIRE(partial_frame.empty());

    std::string two = frame + frame;
    auto first = length.decode(two);
    REQUIRE(first && first->has_value() && **first == "abc");
    auto second = length.decode(two);
    REQUIRE(second && second->has_value() && **second == "abc");
    REQUIRE(two.empty());

    mx::io::LengthDelimitedCodec small{2};
    std::string oversized;
    REQUIRE(!small.encode("abcd", oversized));
    oversized.assign(4, '\0');
    oversized[3] = 3;
    oversized.append("abc");
    auto rejected = small.decode(oversized);
    REQUIRE(!rejected);
    REQUIRE(rejected.error() == std::make_error_code(std::errc::message_size));
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> lines_framed_probe() {
    auto pair = co_await tcp_pair();
    REQUIRE(pair.has_value());
    auto [client_stream, server_stream] = std::move(*pair);
    auto server = mx::spawn(lines_echo_server(std::move(server_stream), 3));
    REQUIRE(server.has_value());

    mx::io::Framed<net::TcpStream, mx::io::LinesCodec> client{std::move(client_stream)};
    REQUIRE((co_await client.send("alpha")).has_value());
    REQUIRE((co_await client.send("beta")).has_value());
    REQUIRE((co_await client.send("gamma")).has_value());
    auto first = co_await client.next();
    auto second = co_await client.next();
    auto third = co_await client.next();
    REQUIRE(first.has_value() && second.has_value() && third.has_value());
    REQUIRE(*first == "alpha" && *second == "beta" && *third == "gamma");

    auto joined = co_await std::move(*server);
    REQUIRE(joined.has_value() && *joined);

    // Multiple raw frames arriving in one read are drained from the buffer
    // before a second read syscall is issued.
    auto pair2 = co_await tcp_pair();
    REQUIRE(pair2.has_value());
    auto [client_stream2, server_stream2] = std::move(*pair2);
    auto server2 = mx::spawn(lines_echo_server(std::move(server_stream2), 3));
    REQUIRE(server2.has_value());
    auto sent = co_await client_stream2.write_all("one\ntwo\nthree\n");
    REQUIRE(sent.has_value());
    mx::io::Framed<net::TcpStream, mx::io::LinesCodec> reader{std::move(client_stream2)};
    auto line1 = co_await reader.next();
    auto line2 = co_await reader.next();
    auto line3 = co_await reader.next();
    REQUIRE(line1 && line2 && line3);
    REQUIRE(*line1 == "one" && *line2 == "two" && *line3 == "three");
    auto joined2 = co_await std::move(*server2);
    REQUIRE(joined2.has_value() && *joined2);
    co_return true;
}

static mx::task<mx::status<mx::error_code>> length_echo_server(net::TcpStream stream,
                                                               int frames) {
    mx::io::Framed<net::TcpStream, mx::io::LengthDelimitedCodec> framed{
        std::move(stream)};
    for (int i = 0; i < frames; ++i) {
        auto message = co_await framed.next();
        if (!message) {
            co_return mx::fail(message.error());
        }
        auto echo = co_await framed.send(*message);
        if (!echo) {
            co_return mx::fail(echo.error());
        }
    }
    co_return mx::status<mx::error_code>{};
}

static mx::task<mx::expected<bool, mx::error_code>> length_framed_probe() {
    auto pair = co_await tcp_pair();
    REQUIRE(pair.has_value());
    auto [client_stream, server_stream] = std::move(*pair);
    auto server = mx::spawn(length_echo_server(std::move(server_stream), 2));
    REQUIRE(server.has_value());

    mx::io::Framed<net::TcpStream, mx::io::LengthDelimitedCodec> client{
        std::move(client_stream)};
    std::string large(8192, 'z');
    REQUIRE((co_await client.send("hello")).has_value());
    REQUIRE((co_await client.send(large)).has_value());
    auto first = co_await client.next();
    auto second = co_await client.next();
    REQUIRE(first.has_value() && second.has_value());
    REQUIRE(*first == "hello");
    REQUIRE(*second == large);

    auto joined = co_await std::move(*server);
    REQUIRE(joined.has_value() && *joined);

    // A frame split across two writes is assembled by the codec buffer.
    auto pair2 = co_await tcp_pair();
    REQUIRE(pair2.has_value());
    auto [client_stream2, server_stream2] = std::move(*pair2);
    auto server2 = mx::spawn(length_echo_server(std::move(server_stream2), 1));
    REQUIRE(server2.has_value());
    std::string encoded;
    mx::io::LengthDelimitedCodec codec;
    REQUIRE(codec.encode("split", encoded).has_value());
    REQUIRE((co_await client_stream2.write_all(encoded.substr(0, 2))).has_value());
    REQUIRE((co_await mx::sleep_for(std::chrono::milliseconds{2})).has_value());
    REQUIRE((co_await client_stream2.write_all(encoded.substr(2))).has_value());
    mx::io::Framed<net::TcpStream, mx::io::LengthDelimitedCodec> reader{
        std::move(client_stream2)};
    auto message = co_await reader.next();
    REQUIRE(message.has_value() && *message == "split");
    auto joined2 = co_await std::move(*server2);
    REQUIRE(joined2.has_value() && *joined2);
    co_return true;
}

// Kept separate so the EOF probe can close the peer without touching the
// framed reader's moved-from stream.
static mx::task<mx::expected<bool, mx::error_code>> eof_probe() {
    auto pair = co_await tcp_pair();
    REQUIRE(pair.has_value());
    auto [client_stream, server_stream] = std::move(*pair);
    mx::io::Framed<net::TcpStream, mx::io::LinesCodec> reader{std::move(client_stream)};
    server_stream.reset();
    auto eof = co_await reader.next();
    REQUIRE(!eof);
    REQUIRE(eof.error() == std::make_error_code(std::errc::no_message_available));
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> oversized_framed_probe() {
    auto pair = co_await tcp_pair();
    REQUIRE(pair.has_value());
    auto [client_stream, server_stream] = std::move(*pair);
    auto sent = co_await client_stream.write_all("123456789\n");
    REQUIRE(sent.has_value());
    mx::io::Framed<net::TcpStream, mx::io::LinesCodec> reader{
        std::move(server_stream), mx::io::LinesCodec{8}};
    auto line = co_await reader.next();
    REQUIRE(!line);
    REQUIRE(line.error() == std::make_error_code(std::errc::message_size));
    co_return true;
}

int main() {
    const Probe probes[] = {
        &codec_unit_probe,
        &lines_framed_probe,
        &length_framed_probe,
        &eof_probe,
        &oversized_framed_probe,
    };
    for (const Probe probe : probes) {
        mx::LocalRuntime local;
        auto local_result = local.block_on(probe());
        if (!local_result) {
            std::printf("FAIL local runtime: %s\n",
                        local_result.error().message().c_str());
            ++g_fail;
        } else if (!*local_result) {
            std::printf("FAIL local codec probe\n");
            ++g_fail;
        }
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 4}};
        auto result = runtime.block_on(probe());
        if (!result) {
            std::printf("FAIL ws4 runtime: %s\n", result.error().message().c_str());
            ++g_fail;
        } else if (!*result) {
            std::printf("FAIL ws4 codec probe\n");
            ++g_fail;
        }
    }
    if (g_fail == 0) {
        std::printf("ALL CODEC TESTS PASSED\n");
        return 0;
    }
    std::printf("FAILED (%d)\n", g_fail);
    return 1;
}
