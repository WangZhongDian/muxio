#include <muxio/muxio.hpp>

#include <array>
#include <csignal>
#include <cstddef>
#include <cstdio>
#include <string>
#include <utility>

namespace mx = muxio;
namespace net = muxio::io::net;

namespace {

constexpr std::size_t echo_buffer_size = 4096;

void print_endpoint(const net::Endpoint& endpoint) {
    const std::string text = endpoint.to_string();
    std::printf("%s", text.c_str());
}

} // namespace

/// Echo every byte back until the client closes its side. A stream is owned by
/// exactly one coroutine and each step awaits before the next starts, so the
/// descriptor never has two backend operations in flight.
mx::task<mx::status<mx::error_code>> echo_connection(std::size_t id,
                                                     net::TcpStream stream) {
    std::array<char, echo_buffer_size> buffer{};
    std::size_t echoed = 0;
    while (true) {
        auto received = co_await stream.read(buffer.data(), buffer.size());
        if (!received) {
            std::printf("connection %zu: read failed: %s\n", id,
                        received.error().message().c_str());
            co_return mx::fail(received.error());
        }
        if (*received == 0) {
            std::printf("connection %zu closed after %zu bytes\n", id, echoed);
            co_return mx::status<mx::error_code>{};
        }
        auto written = co_await stream.write_all(buffer.data(), *received);
        if (!written) {
            std::printf("connection %zu: write failed: %s\n", id,
                        written.error().message().c_str());
            co_return mx::fail(written.error());
        }
        echoed += *written;
    }
}

/// Accept forever: every connection becomes an independent detached handler.
mx::task<mx::status<mx::error_code>> serve(net::Endpoint endpoint) {
    auto bound = net::TcpListener::bind(endpoint);
    if (!bound) {
        co_return mx::fail(std::move(bound).error());
    }
    auto listener = std::move(*bound);

    std::printf("echo server listening on ");
    print_endpoint(listener.local_endpoint());
    std::printf(" (Ctrl-C to stop)\n");
    // MSVC does not line-buffer a redirected stdout reliably; flush before
    // blocking in accept() so a remote run sees the startup line immediately.
    std::fflush(stdout);

    std::size_t next_id = 0;
    while (true) {
        auto accepted_result = co_await listener.accept();
        if (!accepted_result) {
            co_return mx::fail(std::move(accepted_result).error());
        }
        auto accepted = std::move(*accepted_result);

        const std::size_t id = ++next_id;
        std::printf("connection %zu accepted\n", id);
        std::fflush(stdout);
        auto detached = mx::detach(echo_connection(id, std::move(accepted)));
        if (!detached) {
            co_return mx::fail(std::move(detached).error());
        }
    }
}

int main(int argc, char** argv) {
    // Keep server logs visible when stdout is a pipe or a file.
    std::setvbuf(stdout, nullptr, _IOLBF, 4096);
    // An abruptly closed peer must not terminate the server. The writes go
    // through ::write, so ignoring SIGPIPE surfaces the case as an EPIPE error.
#if defined(SIGPIPE)
    // Windows has no SIGPIPE; Winsock reports a closed peer as an error.
    std::signal(SIGPIPE, SIG_IGN);
#endif

    net::Endpoint endpoint = net::Endpoint::loopback(8080);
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
    auto result = runtime.block_on(serve(endpoint));
    if (!result) {
        std::printf("runtime error: %s\n", result.error().message().c_str());
        return 1;
    }
    if (!*result) {
        std::printf("echo server error: %s\n", result->error().message().c_str());
        return 1;
    }
    return 0;
}
