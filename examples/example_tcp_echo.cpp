#include <muxio/muxio.hpp>

#include <array>
#include <cstdio>
#include <string_view>

namespace mx = muxio;
namespace net = muxio::io::net;

mx::task<void> echo_server(const net::TcpListener& listener) {
    auto accepted = co_await listener.accept();
    MUXIO_CO_TRY(accepted);
    auto stream = std::move(*accepted);

    std::array<char, 5> request{};
    MUXIO_CO_TRY(co_await stream.read_exactly(request.data(), request.size()));
    if (std::string_view{request.data(), request.size()} != "hello") {
        co_return mx::fail(std::errc::protocol_error);
    }
    MUXIO_CO_TRY(co_await stream.write_all("hello back"));
    co_return {};
}

mx::task<void> demo() {
    auto bound = net::TcpListener::bind(0);
    MUXIO_CO_TRY(bound);
    auto listener = std::move(*bound);
    auto server = mx::spawn(echo_server(listener));

    auto connected = co_await net::connect(listener.local_endpoint());
    MUXIO_CO_TRY(connected);
    auto client = std::move(*connected);
    MUXIO_CO_TRY(co_await client.write_all("hello"));

    std::array<char, 10> response{};
    MUXIO_CO_TRY(co_await client.read_exactly(response.data(), response.size()));
    std::printf("echo response: %.*s\n", static_cast<int>(response.size()), response.data());

    MUXIO_CO_TRY(co_await server);
    co_return {};
}

int main() {
    mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 2}};
    auto result = runtime.block_on(demo());
    if (!result) {
        std::printf("TCP error: %s\n", result.error().message().c_str());
        return 1;
    }
    return 0;
}
