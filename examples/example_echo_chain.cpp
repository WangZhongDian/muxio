// A TCP echo demo written with task error-handling chains.
//
// The boundary between the two propagation styles is the point of this example:
//
//   * a client session is a one-shot linear pipeline (connect → send → read →
//     verify), so it is a chain and needs no propagation statement at all;
//   * a server connection handler repeats rounds until the peer closes, so the
//     framing loop stays an ordinary coroutine and each round is a chain.
//
// The program is self-contained: an echo server and a client run in the same
// runtime, so `xmake run example_echo_chain` prints a deterministic trace and
// exits. The last client pipeline targets a port that was bound and then closed,
// which demonstrates `recover` handling a real connect failure.

#include <muxio/muxio.hpp>

#include <array>
#include <csignal>
#include <cstddef>
#include <cstdio>
#include <expected>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

namespace mx = muxio;
namespace net = muxio::io::net;

namespace {

constexpr std::size_t echo_buffer_size = 256;

constexpr std::array<std::string_view, 3> messages = {
    "hello from a chain",
    "one connection per message",
    "goodbye",
};

/// Server-side error domain. Connection failures are logged where they happen,
/// so the stage that failed is worth keeping; converting the system `error_code`
/// once at the round boundary lets the rest of the chain stay in this domain.
enum class echo_stage { read, write };

struct EchoError {
    echo_stage stage;
    mx::error_code cause;
};

const char* name_of(echo_stage stage) noexcept {
    switch (stage) {
    case echo_stage::read:
        return "read";
    case echo_stage::write:
        return "write";
    }
    return "unknown";
}

EchoError read_error(mx::error_code cause) noexcept { return EchoError{echo_stage::read, cause}; }
EchoError write_error(mx::error_code cause) noexcept {
    return EchoError{echo_stage::write, cause};
}

void print_endpoint(const net::Endpoint& endpoint) {
    const auto& address = endpoint.address();
    std::printf("%u.%u.%u.%u:%u", static_cast<unsigned>(address[0]),
                static_cast<unsigned>(address[1]), static_cast<unsigned>(address[2]),
                static_cast<unsigned>(address[3]), static_cast<unsigned>(endpoint.port()));
}

/// `TcpStream::read` is a single-use awaiter while chains compose tasks, so a
/// read is lifted into a task once and then reused by every pipeline below.
mx::task<std::expected<std::size_t, mx::error_code>> read_chunk(net::TcpStream& stream,
                                                                char* data, std::size_t size) {
    co_return co_await stream.read(data, size);
}

// ---------------------------------------------------------------------------
// Server: a connection is a loop of one-shot echo rounds.
// ---------------------------------------------------------------------------

/// One echo round as a chain: read, then write the same bytes back. A zero-byte
/// read is an orderly peer close, which is a value rather than an error; only
/// real read/write failures reach `tap_error`.
mx::task<std::expected<std::size_t, EchoError>> echo_round(std::size_t id,
                                                           net::TcpStream& stream, char* data,
                                                           std::size_t capacity) {
    return mx::flow(read_chunk(stream, data, capacity))
        .map_error(read_error)
        .and_then([&stream, data](std::size_t received)
                      -> mx::task<std::expected<std::size_t, EchoError>> {
            if (received == 0) {
                co_return std::size_t{0};
            }
            co_return co_await mx::flow(stream.write_all(data, received))
                .map_error(write_error)
                .run();
        })
        .tap_error([id](const EchoError& error) {
            std::printf("connection %zu: %s failed: %s\n", id, name_of(error.stage),
                        error.cause.message().c_str());
        })
        .run();
}

/// The framing loop is the only reason this is a coroutine: one iteration is one
/// chain, and the loop explicitly propagates that iteration's result.
mx::task<mx::status<EchoError>> handle_connection(std::size_t id, net::TcpStream stream) {
    std::array<char, echo_buffer_size> buffer{};
    std::size_t forwarded = 0;
    while (true) {
        auto echoed_result = co_await echo_round(id, stream, buffer.data(), buffer.size());
        if (!echoed_result) {
            co_return mx::fail(std::move(echoed_result).error());
        }
        auto echoed = std::move(*echoed_result);
        if (echoed == 0) {
            std::printf("server: connection %zu closed after %zu bytes\n", id, forwarded);
            co_return mx::status<EchoError>{};
        }
        forwarded += echoed;
    }
}

/// Accepts a fixed number of connections; each becomes an independent detached
/// handler. This is the same shape as `example_tcp_echo.cpp`; the chains live one
/// level down, where the per-connection work is linear again.
mx::task<mx::status<mx::error_code>> serve(net::TcpListener listener, std::size_t connections) {
    for (std::size_t id = 1; id <= connections; ++id) {
        auto accepted_result = co_await listener.accept();
        if (!accepted_result) {
            co_return mx::fail(std::move(accepted_result).error());
        }
        auto accepted = std::move(*accepted_result);
        std::printf("server: connection %zu accepted\n", id);
        auto detached = mx::detach(handle_connection(id, std::move(accepted)));
        if (!detached) {
            co_return mx::fail(std::move(detached).error());
        }
    }
    co_return mx::status<mx::error_code>{};
}

// ---------------------------------------------------------------------------
// Client: a connection is one linear pipeline.
// ---------------------------------------------------------------------------

/// connect → send → read → verify → log, as a single chain. The async node keeps
/// the socket it was given: it moves into the node frame and closes when the
/// exchange is over.
mx::task<std::expected<std::string, mx::error_code>> echo_client(net::Endpoint endpoint,
                                                                 std::string_view message) {
    return mx::flow(net::connect(endpoint))
        .and_then([message](net::TcpStream stream)
                      -> mx::task<std::expected<std::string, mx::error_code>> {
            std::array<char, echo_buffer_size> echoed{};
            auto written = co_await stream.write_all(message);
            if (!written) {
                co_return mx::fail(std::move(written).error());
            }
            auto received_result = co_await read_chunk(stream, echoed.data(), echoed.size());
            if (!received_result) {
                co_return mx::fail(std::move(received_result).error());
            }
            auto received = std::move(*received_result);
            co_return std::string(echoed.data(), received);
        })
        .and_then([message](std::string echoed) -> std::expected<std::string, mx::error_code> {
            if (std::string_view{echoed} != message) {
                std::printf("client: echo mismatch for \"%s\"\n", message.data());
                return mx::fail(std::errc::protocol_error);
            }
            return echoed;
        })
        .tap([](const std::string& echoed) {
            std::printf("client: echoed \"%s\"\n", echoed.c_str());
        })
        .run();
}

/// Drives one chain per message. `echo_client` is one-shot, so the driver only
/// has to iterate; no connection state is carried between rounds.
mx::task<mx::status<mx::error_code>> run_client(net::Endpoint endpoint) {
    for (const std::string_view message : messages) {
        auto echoed = co_await echo_client(endpoint, message);
        if (!echoed) {
            co_return mx::fail(std::move(echoed).error());
        }
    }
    co_return mx::status<mx::error_code>{};
}

/// Nothing listens on this port, so `connect` fails and `recover` replaces the
/// failure with an ordinary value: the pipeline stays one chain either way.
mx::task<std::expected<std::string, mx::error_code>> recovered_client(net::Endpoint endpoint) {
    return mx::flow(echo_client(endpoint, "are you still there?"))
        .recover([](mx::error_code cause)
                     -> mx::task<std::expected<std::string, mx::error_code>> {
            std::printf("client: connect failed (%s), recover supplies a value\n",
                        cause.message().c_str());
            co_return std::string{"<offline>"};
        })
        .run();
}

/// The demo tail is a genuine one-shot linear pipeline - recover, log the
/// recovered value, map the value away - so it is written as a chain.
mx::task<mx::status<mx::error_code>> recovered_demo(net::Endpoint offline) {
    return mx::flow(recovered_client(offline))
        .tap([](const std::string& recovered) {
            std::printf("demo: recovered value \"%s\" from a port without a listener\n",
                        recovered.c_str());
        })
        .map([](const std::string&) {})
        .run();
}

// ---------------------------------------------------------------------------
// Demo driver
// ---------------------------------------------------------------------------

/// Why this driver stays a coroutine instead of a chain:
///
///   * it is not one value pipeline but a fan-out/join: bind, spawn two tasks,
///     join both, and only then run the recovery demo;
///   * its head is synchronous - `TcpListener::bind` and `mx::spawn` return
///     `expected`, and chains exist only on `task<...>`;
///   * `co_await JoinHandle` yields `expected<status<E>, E>`, two error layers
///     that a chain cannot flatten, so a join node needs a manual inner check;
///   * a chain threads exactly one value, so the listener/handles would have to
///     be smuggled through a context struct between nodes.
///
/// The parts that *are* linear are chains (`echo_client`, `recovered_demo`), so
/// the driver only sequences them.
mx::task<mx::status<mx::error_code>> demo(net::Endpoint endpoint) {
    auto bound = net::TcpListener::bind(endpoint);
    if (!bound) {
        co_return mx::fail(std::move(bound).error());
    }
    auto listener = std::move(*bound);
    const net::Endpoint local = listener.local_endpoint();
    std::printf("chain echo demo: listening on ");
    print_endpoint(local);
    std::printf("\n");

    auto server_result = mx::spawn(serve(std::move(listener), messages.size()));
    if (!server_result) {
        co_return mx::fail(std::move(server_result).error());
    }
    auto server = std::move(*server_result);
    auto client_result = mx::spawn(run_client(local));
    if (!client_result) {
        co_return mx::fail(std::move(client_result).error());
    }
    auto client = std::move(*client_result);

    // Both are joined, so a failed session or accept loop is reported here
    // instead of disappearing into the runtime's drain.
    auto client_status_result = co_await std::move(client);
    if (!client_status_result) {
        co_return mx::fail(std::move(client_status_result).error());
    }
    if (!*client_status_result) {
        co_return mx::fail(std::move(*client_status_result).error());
    }
    auto server_status_result = co_await std::move(server);
    if (!server_status_result) {
        co_return mx::fail(std::move(server_status_result).error());
    }
    if (!*server_status_result) {
        co_return mx::fail(std::move(*server_status_result).error());
    }

    // Reserve a loopback port and close it immediately: `recovered_demo` below
    // then exercises the real connect-failure path regardless of timing.
    auto closed_listener_result = net::TcpListener::bind(net::Endpoint::loopback(0));
    if (!closed_listener_result) {
        co_return mx::fail(std::move(closed_listener_result).error());
    }
    auto closed_listener = std::move(*closed_listener_result);
    const net::Endpoint offline = closed_listener.local_endpoint();
    closed_listener.reset();

    auto recovered = co_await recovered_demo(offline);
    if (!recovered) {
        co_return mx::fail(std::move(recovered).error());
    }
    co_return mx::status<mx::error_code>{};
}

} // namespace

int main(int argc, char** argv) {
    // Keep the trace visible when stdout is a pipe or a file.
    std::setvbuf(stdout, nullptr, _IOLBF, 0);
    // A peer that disappears must surface as EPIPE, not terminate the process.
    std::signal(SIGPIPE, SIG_IGN);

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

    mx::LocalRuntime runtime;
    auto result = runtime.block_on(demo(endpoint));
    if (!result) {
        std::printf("runtime error: %s\n", result.error().message().c_str());
        return 1;
    }
    if (!*result) {
        std::printf("echo pipeline failed: %s\n", result->error().message().c_str());
        return 1;
    }
    std::printf("chain echo demo finished\n");
    return 0;
}
