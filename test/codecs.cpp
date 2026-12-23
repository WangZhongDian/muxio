#include <muxio/muxio.hpp>

#include <algorithm>
#include <array>
#include <coroutine>
#include <cstdint>
#include <cstdio>
#include <cstring>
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
    auto server_admission = mx::spawn(accept_one(std::move(listener)));
    if (!server_admission) co_return mx::fail(server_admission.error());
    auto server = std::move(*server_admission);
    auto client = co_await net::connect(
        net::Endpoint{net::Ipv4Endpoint::loopback(port)});
    if (!client) {
        co_return result_type{mx::fail(client.error())};
    }
    auto accepted = co_await std::move(server);
    if (!accepted) {
        co_return result_type{mx::fail(accepted.error())};
    }
    co_return std::pair{std::move(*client), std::move(*accepted)};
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
    // Named moves instead of structured bindings: GCC 15 -O3 leaks hidden
        // structured-binding variables in coroutine frames (see build docs).
        auto client_stream = std::move(pair->first);
        auto server_stream = std::move(pair->second);
    auto server_admission = mx::spawn(lines_echo_server(std::move(server_stream), 3));
    if (!server_admission) co_return mx::fail(server_admission.error());
    auto server = std::move(*server_admission);

    mx::io::Framed<net::TcpStream, mx::io::LinesCodec> client{std::move(client_stream)};
    REQUIRE((co_await client.send("alpha")).has_value());
    REQUIRE((co_await client.send("beta")).has_value());
    REQUIRE((co_await client.send("gamma")).has_value());
    auto first = co_await client.next();
    auto second = co_await client.next();
    auto third = co_await client.next();
    REQUIRE(first.has_value() && second.has_value() && third.has_value());
    REQUIRE(*first == "alpha" && *second == "beta" && *third == "gamma");

    auto joined = co_await std::move(server);
    REQUIRE(joined.has_value());

    // Multiple raw frames arriving in one read are drained from the buffer
    // before a second read syscall is issued.
    auto pair2 = co_await tcp_pair();
    REQUIRE(pair2.has_value());
    auto client_stream2 = std::move(pair2->first);
    auto server_stream2 = std::move(pair2->second);
    auto server2_admission = mx::spawn(lines_echo_server(std::move(server_stream2), 3));
    if (!server2_admission) co_return mx::fail(server2_admission.error());
    auto server2 = std::move(*server2_admission);
    auto sent = co_await client_stream2.write_all("one\ntwo\nthree\n");
    REQUIRE(sent.has_value());
    mx::io::Framed<net::TcpStream, mx::io::LinesCodec> reader{std::move(client_stream2)};
    auto line1 = co_await reader.next();
    auto line2 = co_await reader.next();
    auto line3 = co_await reader.next();
    REQUIRE(line1 && line2 && line3);
    REQUIRE(*line1 == "one" && *line2 == "two" && *line3 == "three");
    auto joined2 = co_await std::move(server2);
    REQUIRE(joined2.has_value());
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
    // Named moves instead of structured bindings: GCC 15 -O3 leaks hidden
        // structured-binding variables in coroutine frames (see build docs).
        auto client_stream = std::move(pair->first);
        auto server_stream = std::move(pair->second);
    auto server_admission = mx::spawn(length_echo_server(std::move(server_stream), 2));
    if (!server_admission) co_return mx::fail(server_admission.error());
    auto server = std::move(*server_admission);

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

    auto joined = co_await std::move(server);
    REQUIRE(joined.has_value());

    // A frame split across two writes is assembled by the codec buffer.
    auto pair2 = co_await tcp_pair();
    REQUIRE(pair2.has_value());
    auto client_stream2 = std::move(pair2->first);
    auto server_stream2 = std::move(pair2->second);
    auto server2_admission = mx::spawn(length_echo_server(std::move(server_stream2), 1));
    if (!server2_admission) co_return mx::fail(server2_admission.error());
    auto server2 = std::move(*server2_admission);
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
    auto joined2 = co_await std::move(server2);
    REQUIRE(joined2.has_value());
    co_return true;
}

// Kept separate so the EOF probe can close the peer without touching the
// framed reader's moved-from stream.
static mx::task<mx::expected<bool, mx::error_code>> eof_probe() {
    auto pair = co_await tcp_pair();
    REQUIRE(pair.has_value());
    // Named moves instead of structured bindings: GCC 15 -O3 leaks hidden
        // structured-binding variables in coroutine frames (see build docs).
        auto client_stream = std::move(pair->first);
        auto server_stream = std::move(pair->second);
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
    // Named moves instead of structured bindings: GCC 15 -O3 leaks hidden
        // structured-binding variables in coroutine frames (see build docs).
        auto client_stream = std::move(pair->first);
        auto server_stream = std::move(pair->second);
    auto sent = co_await client_stream.write_all("123456789\n");
    REQUIRE(sent.has_value());
    mx::io::Framed<net::TcpStream, mx::io::LinesCodec> reader{
        std::move(server_stream), mx::io::LinesCodec{8}};
    auto line = co_await reader.next();
    REQUIRE(!line);
    REQUIRE(line.error() == std::make_error_code(std::errc::message_size));
    co_return true;
}

// In-memory stream for framing edge cases. Reads copy the available prefix,
// then report a clean EOF.
struct MemoryStream {
    std::string data;
    std::size_t position = 0;

    struct ReadAwaiter {
        MemoryStream* self;
        void* buffer;
        std::size_t size;

        [[nodiscard]] bool await_ready() const noexcept { return true; }
        void await_suspend(std::coroutine_handle<>) const noexcept {}
        [[nodiscard]] mx::expected<std::size_t, mx::error_code> await_resume() noexcept {
            const std::size_t available = self->data.size() - self->position;
            const std::size_t copied = std::min(size, available);
            if (copied != 0) {
                std::memcpy(buffer, self->data.data() + self->position, copied);
                self->position += copied;
            }
            return copied;
        }
    };

    [[nodiscard]] ReadAwaiter read(void* buffer, std::size_t size) {
        return ReadAwaiter{this, buffer, size};
    }
};

// Reports a complete value without consuming anything, violating the codec
// progress contract that Framed must detect.
struct NonProgressCodec {
    using value_type = int;

    [[nodiscard]] mx::expected<std::optional<value_type>, mx::error_code>
    decode(std::string&) const {
        return std::optional<value_type>{1};
    }
    [[nodiscard]] mx::status<mx::error_code> encode(const value_type&,
                                                    std::string&) const {
        return {};
    }
};

// Fails the second write and succeeds afterwards. Used to prove BufWriter keeps
// the unsent suffix instead of dropping data on a failed flush.
struct FlakyWriter {
    std::string written;
    int calls = 0;

    struct WriteAwaiter {
        FlakyWriter* self;
        const char* data;
        std::size_t size;

        [[nodiscard]] bool await_ready() const noexcept { return true; }
        void await_suspend(std::coroutine_handle<>) const noexcept {}
        [[nodiscard]] mx::expected<std::size_t, mx::error_code> await_resume() noexcept {
            ++self->calls;
            if (self->calls == 2) {
                return mx::fail(std::errc::io_error);
            }
            const std::size_t n = std::min<std::size_t>(size, 2);
            self->written.append(data, n);
            return n;
        }
    };

    [[nodiscard]] WriteAwaiter write(const void* buffer, std::size_t size) {
        return WriteAwaiter{this, static_cast<const char*>(buffer), size};
    }
};

static mx::task<mx::expected<bool, mx::error_code>> framing_edges_probe() {
    {
        mx::io::Framed<MemoryStream, mx::io::LinesCodec> clean{MemoryStream{}};
        auto frame = co_await clean.next();
        REQUIRE(!frame);
        REQUIRE(frame.error() == std::make_error_code(std::errc::no_message_available));
    }
    {
        // EOF in the middle of a frame must be distinguishable from clean EOF.
        mx::io::Framed<MemoryStream, mx::io::LinesCodec> truncated{
            MemoryStream{.data = "half", .position = 0}};
        auto frame = co_await truncated.next();
        REQUIRE(!frame);
        REQUIRE(frame.error() == std::make_error_code(std::errc::bad_message));
        auto again = co_await truncated.next();
        REQUIRE(!again);
        REQUIRE(again.error() == std::make_error_code(std::errc::bad_message));
    }
    {
        // A peer that withholds a terminator cannot grow the buffer past the
        // configured bound.
        mx::io::Framed<MemoryStream, mx::io::LinesCodec> bounded{
            MemoryStream{.data = "abcdef", .position = 0}, mx::io::LinesCodec{}, 4};
        auto frame = co_await bounded.next();
        REQUIRE(!frame);
        REQUIRE(frame.error() == std::make_error_code(std::errc::message_size));
    }
    {
        mx::io::Framed<MemoryStream, NonProgressCodec> stuck{
            MemoryStream{.data = "xxxx", .position = 0}};
        auto frame = co_await stuck.next();
        REQUIRE(!frame);
        REQUIRE(frame.error() == std::make_error_code(std::errc::bad_message));
    }
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> buf_writer_flush_probe() {
    mx::io::BufWriter<FlakyWriter> writer{FlakyWriter{}};
    auto buffered = co_await writer.write("abcd", 4);
    REQUIRE(buffered.has_value());
    REQUIRE(*buffered == 4);
    REQUIRE(writer.buffered() == 4);

    auto failed = co_await writer.flush();
    REQUIRE(!failed);
    REQUIRE(writer.buffered() == 2); // the unsent suffix survives the failure

    auto retried = co_await writer.flush();
    REQUIRE(retried.has_value());
    REQUIRE(writer.buffered() == 0);
    REQUIRE(writer.stream().written == "abcd");
    co_return true;
}

int main() {
    const Probe probes[] = {
        &codec_unit_probe,
        &lines_framed_probe,
        &length_framed_probe,
        &eof_probe,
        &oversized_framed_probe,
        &framing_edges_probe,
        &buf_writer_flush_probe,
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
