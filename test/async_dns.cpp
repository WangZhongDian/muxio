#include <muxio/muxio.hpp>

#include <array>
#include <cstdio>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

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

static mx::task<mx::status<mx::error_code>> echo_once(net::TcpListener listener,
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
    if (std::string_view{buffer.data(), payload.size()} != payload) {
        co_return mx::fail(std::errc::protocol_error);
    }
    auto written = co_await accepted->write_all(payload);
    if (!written) {
        co_return mx::fail(written.error());
    }
    co_return mx::status<mx::error_code>{};
}

static mx::task<mx::expected<bool, mx::error_code>> resolve_probe() {
    auto localhost = co_await net::resolve("localhost", 8080);
    REQUIRE(localhost.has_value());
    REQUIRE(!localhost->empty());
    bool has_ipv4 = false;
    bool has_ipv6 = false;
    for (const auto& endpoint : *localhost) {
        REQUIRE(endpoint.port() == 8080);
        has_ipv4 = has_ipv4 || endpoint.is_ipv4();
        has_ipv6 = has_ipv6 || endpoint.is_ipv6();
    }
    REQUIRE(has_ipv4 || has_ipv6);

    auto numeric = co_await net::resolve("127.0.0.1", 1234);
    REQUIRE(numeric.has_value());
    REQUIRE(numeric->size() == 1);
    REQUIRE((*numeric)[0].is_ipv4());
    REQUIRE((*numeric)[0].port() == 1234);
    REQUIRE(*(*numeric)[0].as_ipv4() == net::Ipv4Endpoint::loopback(1234));

    auto missing = co_await net::resolve("muxio-does-not-exist.invalid", 80);
    REQUIRE(!missing);
    REQUIRE(missing.error() ==
            net::make_error_code(net::resolve_errc::host_not_found));

    const auto parsed = net::parse_host_port("[::1]:80");
    REQUIRE(parsed.has_value());
    REQUIRE(parsed->host == "::1" && parsed->port == 80);
    REQUIRE(!net::parse_host_port("no-port"));
    REQUIRE(!net::parse_host_port("host:70000"));
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> hostname_connect_probe() {
    auto bound = net::TcpListener::bind(net::Ipv4Endpoint::loopback(0));
    REQUIRE(bound.has_value());
    auto listener = std::move(*bound);
    const std::uint16_t port = listener.local_port();
    auto server_admission = mx::spawn(echo_once(std::move(listener), "dns"));
    if (!server_admission) co_return mx::fail(server_admission.error());
    auto server = std::move(*server_admission);

    auto client = co_await net::connect("localhost", port);
    REQUIRE(client.has_value());
    auto sent = co_await client->write_all("dns");
    REQUIRE(sent.has_value());
    std::array<char, 8> buffer{};
    auto read = co_await client->read_exactly(buffer.data(), 3);
    REQUIRE(read.has_value());
    REQUIRE((std::string_view{buffer.data(), 3} == "dns"));
    auto joined = co_await std::move(server);
    REQUIRE(joined.has_value());
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> string_connect_probe() {
    auto bound = net::TcpListener::bind(net::Ipv4Endpoint::loopback(0));
    REQUIRE(bound.has_value());
    auto listener = std::move(*bound);
    const std::uint16_t port = listener.local_port();
    auto server_admission = mx::spawn(echo_once(std::move(listener), "string"));
    if (!server_admission) co_return mx::fail(server_admission.error());
    auto server = std::move(*server_admission);

    auto client = co_await net::connect("127.0.0.1:" + std::to_string(port));
    REQUIRE(client.has_value());
    auto sent = co_await client->write_all("string");
    REQUIRE(sent.has_value());
    std::array<char, 8> buffer{};
    auto read = co_await client->read_exactly(buffer.data(), 6);
    REQUIRE(read.has_value());
    REQUIRE((std::string_view{buffer.data(), 6} == "string"));
    auto joined = co_await std::move(server);
    REQUIRE(joined.has_value());

    auto bad = co_await net::connect("no-port");
    REQUIRE(!bad);
    REQUIRE(bad.error() == std::make_error_code(std::errc::invalid_argument));
    auto unknown = co_await net::connect("muxio-does-not-exist.invalid:" +
                                         std::to_string(port));
    REQUIRE(!unknown);
    REQUIRE(unknown.error() ==
            net::make_error_code(net::resolve_errc::host_not_found));
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> ipv6_string_connect_probe() {
    auto bound = net::TcpListener::bind(net::Ipv6Endpoint::loopback(0));
    if (!bound) {
        std::printf("SKIP ipv6_string_connect: %s\n", bound.error().message().c_str());
        co_return true;
    }
    auto listener = std::move(*bound);
    const std::uint16_t port = listener.local_port();
    auto server_admission = mx::spawn(echo_once(std::move(listener), "v6dns"));
    if (!server_admission) co_return mx::fail(server_admission.error());
    auto server = std::move(*server_admission);
    auto client = co_await net::connect("[::1]:" + std::to_string(port));
    REQUIRE(client.has_value());
    auto sent = co_await client->write_all("v6dns");
    REQUIRE(sent.has_value());
    std::array<char, 8> buffer{};
    auto read = co_await client->read_exactly(buffer.data(), 5);
    REQUIRE(read.has_value());
    REQUIRE((std::string_view{buffer.data(), 5} == "v6dns"));
    auto joined = co_await std::move(server);
    REQUIRE(joined.has_value());
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> race_probe() {
    auto bound = net::TcpListener::bind(net::Ipv6Endpoint::loopback(0));
    if (!bound) {
        std::printf("SKIP race_connect: %s\n", bound.error().message().c_str());
        co_return true;
    }
    auto listener = std::move(*bound);
    const std::uint16_t port = listener.local_port();
    auto server_admission = mx::spawn(echo_once(std::move(listener), "race"));
    if (!server_admission) co_return mx::fail(server_admission.error());
    auto server = std::move(*server_admission);

    // The IPv4 candidate has no listener and must lose; the IPv6 candidate
    // succeeds, and the failing attempt is drained before the winner escapes.
    std::vector<net::Endpoint> candidates{
        net::Endpoint{net::Ipv4Endpoint::loopback(port)},
        net::Endpoint{net::Ipv6Endpoint::loopback(port)},
    };
    auto raced = co_await net::detail::race_connect(std::move(candidates));
    REQUIRE(raced.has_value());
    auto sent = co_await raced->write_all("race");
    REQUIRE(sent.has_value());
    std::array<char, 8> buffer{};
    auto read = co_await raced->read_exactly(buffer.data(), 4);
    REQUIRE(read.has_value());
    REQUIRE((std::string_view{buffer.data(), 4} == "race"));
    auto joined = co_await std::move(server);
    REQUIRE(joined.has_value());
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> refusal_probe() {
    auto bound = net::TcpListener::bind(net::Ipv4Endpoint::loopback(0));
    REQUIRE(bound.has_value());
    const std::uint16_t port = bound->local_port();
    bound->reset();
    auto refused = co_await net::connect("127.0.0.1", port);
    REQUIRE(!refused);
    REQUIRE(refused.error() ==
            std::make_error_code(std::errc::connection_refused));
    co_return true;
}

int main() {
    const Probe probes[] = {
        &resolve_probe,
        &hostname_connect_probe,
        &string_connect_probe,
        &ipv6_string_connect_probe,
        &race_probe,
        &refusal_probe,
    };
    for (const Probe probe : probes) {
        mx::LocalRuntime local;
        auto local_result = local.block_on(probe());
        if (!local_result) {
            std::printf("FAIL local runtime: %s\n",
                        local_result.error().message().c_str());
            ++g_fail;
        } else if (!*local_result) {
            std::printf("FAIL local DNS probe\n");
            ++g_fail;
        }
        mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 4}};
        auto result = runtime.block_on(probe());
        if (!result) {
            std::printf("FAIL ws4 runtime: %s\n", result.error().message().c_str());
            ++g_fail;
        } else if (!*result) {
            std::printf("FAIL ws4 DNS probe\n");
            ++g_fail;
        }
    }
    if (g_fail == 0) {
        std::printf("ALL ASYNC DNS TESTS PASSED\n");
        return 0;
    }
    std::printf("FAILED (%d)\n", g_fail);
    return 1;
}
