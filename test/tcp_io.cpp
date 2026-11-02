#include <muxio/muxio.hpp>

#include <array>
#include <chrono>
#include <cstdio>
#include <string>
#include <system_error>

using namespace std::chrono_literals;
namespace mx = muxio;
namespace net = muxio::io::net;

template <typename T>
auto run(mx::task<T> t) {
    mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 4}};
    return runtime.block_on(std::move(t));
}

static int g_fail = 0;

#define CHECK(cond)                                                          \
    do {                                                                     \
        if (!(cond)) {                                                       \
            std::printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);      \
            ++g_fail;                                                        \
        }                                                                    \
    } while (0)
#define CHECK_TASK(r)                                                         \
    do {                                                                     \
        if (!(r)) {                                                          \
            std::printf("TASK ERROR line %d: %s\n", __LINE__,                \
                        (r).error().message().c_str());                      \
        } else if (!*(r)) {                                                   \
            std::printf("TASK RESULT ERROR line %d: %s\n", __LINE__,          \
                        (r)->error().message().c_str());                      \
        }                                                                      \
        CHECK((r).has_value() && *(r) && (r)->has_value() && **(r));           \
    } while (0)

static mx::task<mx::expected<void, mx::error_code>> fail_step() {
    co_return mx::fail(std::errc::operation_would_block);
}
static mx::task<mx::expected<bool, mx::error_code>> propagate_error() {
    auto r = co_await fail_step();
    MUXIO_CO_TRY(r);
    co_return true;
}

static mx::task<mx::status<mx::error_code>> echo_server(const net::TcpListener& listener, std::string payload) {
    auto accepted = co_await listener.accept();
    MUXIO_CO_TRY(accepted);
    net::TcpStream stream = std::move(*accepted);
    char request[5];
    auto n = co_await stream.read(request, sizeof(request));
    MUXIO_CO_TRY(n);
    if (*n != sizeof(request) || std::string_view{request, *n} != "hello") {
        co_return mx::fail(std::errc::protocol_error);
    }
    auto written = co_await stream.write_all(payload);
    MUXIO_CO_TRY(written);
    co_return {};
}

static mx::task<mx::expected<bool, mx::error_code>> echo_round_trip() {
    auto bound = net::TcpListener::bind(0);
    MUXIO_CO_TRY(bound);
    net::TcpListener listener = std::move(*bound);
    std::string payload(512 * 1024, '\0');
    for (std::size_t i = 0; i < payload.size(); ++i) {
        payload[i] = static_cast<char>(i * 31);
    }
    auto server_result = mx::spawn(echo_server(listener, payload));
    MUXIO_CO_TRY(server_result);
    auto server = std::move(*server_result);
    auto connected = co_await net::connect(
        "127.0.0.1:" + std::to_string(listener.local_port()));
    MUXIO_CO_TRY(connected);
    net::TcpStream stream = std::move(*connected);
    auto sent = co_await stream.write_all("hello");
    MUXIO_CO_TRY(sent);
    std::string received;
    received.resize(payload.size());
    std::size_t offset = 0;
    while (offset < received.size()) {
        auto n = co_await stream.read(received.data() + offset, received.size() - offset);
        MUXIO_CO_TRY(n);
        if (*n == 0) {
            co_return false;
        }
        offset += *n;
    }
    if (!server.done()) {
        co_await mx::sleep_for(1ms);
    }
    co_return server.done() && received == payload;
}

static mx::task<mx::status<mx::error_code>> eof_server(const net::TcpListener& listener, bool* eof) {
    auto accepted = co_await listener.accept();
    MUXIO_CO_TRY(accepted);
    char byte;
    auto n = co_await accepted->read(&byte, 1);
    MUXIO_CO_TRY(n);
    *eof = *n == 0;
    co_return {};
}

static mx::task<mx::expected<bool, mx::error_code>> peer_close() {
    auto bound = net::TcpListener::bind(0);
    MUXIO_CO_TRY(bound);
    net::TcpListener listener = std::move(*bound);
    bool eof = false;
    auto server_result = mx::spawn(eof_server(listener, &eof));
    MUXIO_CO_TRY(server_result);
    auto server = std::move(*server_result);
    auto connected = co_await net::connect(
        "127.0.0.1:" + std::to_string(listener.local_port()));
    MUXIO_CO_TRY(connected);
    connected->reset();
    while (!server.done()) {
        co_await mx::sleep_for(1ms);
    }
    co_return eof;
}

static mx::task<mx::expected<bool, mx::error_code>> cancelled_accept_does_not_leak() {
    auto bound = net::TcpListener::bind(0);
    MUXIO_CO_TRY(bound);
    net::TcpListener listener = std::move(*bound);
    auto expired = co_await mx::timeout(5ms, listener.accept());
    if (expired || expired.error() != std::make_error_code(std::errc::timed_out)) {
        co_return false;
    }
    auto pending_result = mx::spawn(listener.accept());
    MUXIO_CO_TRY(pending_result);
    auto pending = std::move(*pending_result);
    auto connected = co_await net::connect(
        "127.0.0.1:" + std::to_string(listener.local_port()));
    MUXIO_CO_TRY(connected);
    while (!pending.done()) {
        co_await mx::sleep_for(1ms);
    }
    co_return pending.done();
}

static mx::task<mx::expected<bool, mx::error_code>> refused_connection() {
    auto bound = net::TcpListener::bind(0);
    MUXIO_CO_TRY(bound);
    const std::uint16_t port = bound->local_port();
    bound->reset();
    auto connected = co_await net::connect("127.0.0.1:" + std::to_string(port));
    co_return !connected && connected.error() == std::make_error_code(std::errc::connection_refused);
}

static mx::task<mx::expected<bool, mx::error_code>> read_until_preserves_remainder() {
    auto bound = net::TcpListener::bind(0);
    MUXIO_CO_TRY(bound);
    net::TcpListener listener = std::move(*bound);
    auto connected = co_await net::connect(listener.local_endpoint());
    MUXIO_CO_TRY(connected);
    auto accepted = co_await listener.accept();
    MUXIO_CO_TRY(accepted);
    auto sent = co_await accepted->write_all("first\nsecond\n");
    MUXIO_CO_TRY(sent);
    auto first = co_await connected->read_until('\n');
    MUXIO_CO_TRY(first);
    auto second = co_await connected->read_until('\n');
    MUXIO_CO_TRY(second);
    co_return *first == "first\n" && *second == "second\n";
}

int main() {
    {
        auto r = run(propagate_error());
        CHECK(r && !*r && r->error() == std::make_error_code(std::errc::operation_would_block));
    }
    {
        auto r = run(echo_round_trip());
        CHECK_TASK(r);
    }
    {
        auto r = run(peer_close());
        CHECK_TASK(r);
    }
    {
        auto r = run(cancelled_accept_does_not_leak());
        CHECK_TASK(r);
    }
    {
        auto r = run(refused_connection());
        CHECK_TASK(r);
    }
    {
        auto r = run(read_until_preserves_remainder());
        CHECK_TASK(r);
    }
    {
        constexpr auto endpoint = net::Endpoint::parse("127.0.0.1:8080");
        static_assert(endpoint && endpoint->port() == 8080);
        static_assert(endpoint->address() == std::array<std::uint8_t, 4>{127, 0, 0, 1});
        CHECK(!net::Endpoint::parse("127.0.1:80"));
        CHECK(!net::Endpoint::parse("256.0.0.1:80"));
        CHECK(!net::Endpoint::parse("localhost:80"));
    }
    if (g_fail == 0) {
        std::printf("ALL TCP I/O TESTS PASSED\n");
        return 0;
    }
    std::printf("FAILED (%d)\n", g_fail);
    return 1;
}
