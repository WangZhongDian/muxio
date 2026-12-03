#include <muxio/muxio.hpp>

#include <array>
#include <atomic>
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
    auto&& _muxio_try_45 = r;
    if (!_muxio_try_45) co_return mx::fail(std::move(_muxio_try_45).error());
    co_return true;
}

static mx::task<mx::status<mx::error_code>> echo_server(const net::TcpListener& listener, std::string payload) {
    auto accepted = co_await listener.accept();
    auto&& _muxio_try_51 = accepted;
    if (!_muxio_try_51) co_return mx::fail(std::move(_muxio_try_51).error());
    net::TcpStream stream = std::move(*accepted);
    char request[5];
    auto n = co_await stream.read(request, sizeof(request));
    auto&& _muxio_try_55 = n;
    if (!_muxio_try_55) co_return mx::fail(std::move(_muxio_try_55).error());
    if (*n != sizeof(request) || std::string_view{request, *n} != "hello") {
        co_return mx::fail(std::errc::protocol_error);
    }
    auto written = co_await stream.write_all(payload);
    auto&& _muxio_try_60 = written;
    if (!_muxio_try_60) co_return mx::fail(std::move(_muxio_try_60).error());
    co_return {};
}

static mx::task<mx::expected<bool, mx::error_code>> echo_round_trip() {
    auto bound = net::TcpListener::bind(0);
    auto&& _muxio_try_66 = bound;
    if (!_muxio_try_66) co_return mx::fail(std::move(_muxio_try_66).error());
    net::TcpListener listener = std::move(*bound);
    std::string payload(512 * 1024, '\0');
    for (std::size_t i = 0; i < payload.size(); ++i) {
        payload[i] = static_cast<char>(i * 31);
    }
    auto server_result = mx::spawn(echo_server(listener, payload));
    auto&& _muxio_try_73 = server_result;
    if (!_muxio_try_73) co_return mx::fail(std::move(_muxio_try_73).error());
    auto server = std::move(*server_result);
    auto connected = co_await net::connect(
        "127.0.0.1:" + std::to_string(listener.local_port()));
    auto&& _muxio_try_77 = connected;
    if (!_muxio_try_77) co_return mx::fail(std::move(_muxio_try_77).error());
    net::TcpStream stream = std::move(*connected);
    auto sent = co_await stream.write_all("hello");
    auto&& _muxio_try_80 = sent;
    if (!_muxio_try_80) co_return mx::fail(std::move(_muxio_try_80).error());
    std::string received;
    received.resize(payload.size());
    std::size_t offset = 0;
    while (offset < received.size()) {
        auto n = co_await stream.read(received.data() + offset, received.size() - offset);
        auto&& _muxio_try_86 = n;
        if (!_muxio_try_86) co_return mx::fail(std::move(_muxio_try_86).error());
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
    auto&& _muxio_try_100 = accepted;
    if (!_muxio_try_100) co_return mx::fail(std::move(_muxio_try_100).error());
    char byte;
    auto n = co_await accepted->read(&byte, 1);
    auto&& _muxio_try_103 = n;
    if (!_muxio_try_103) co_return mx::fail(std::move(_muxio_try_103).error());
    *eof = *n == 0;
    co_return {};
}

static mx::task<mx::expected<bool, mx::error_code>> peer_close() {
    auto bound = net::TcpListener::bind(0);
    auto&& _muxio_try_110 = bound;
    if (!_muxio_try_110) co_return mx::fail(std::move(_muxio_try_110).error());
    net::TcpListener listener = std::move(*bound);
    bool eof = false;
    auto server_result = mx::spawn(eof_server(listener, &eof));
    auto&& _muxio_try_114 = server_result;
    if (!_muxio_try_114) co_return mx::fail(std::move(_muxio_try_114).error());
    auto server = std::move(*server_result);
    auto connected = co_await net::connect(
        "127.0.0.1:" + std::to_string(listener.local_port()));
    auto&& _muxio_try_118 = connected;
    if (!_muxio_try_118) co_return mx::fail(std::move(_muxio_try_118).error());
    connected->reset();
    while (!server.done()) {
        co_await mx::sleep_for(1ms);
    }
    co_return eof;
}

static mx::task<mx::expected<bool, mx::error_code>> cancelled_accept_does_not_leak() {
    auto bound = net::TcpListener::bind(0);
    auto&& _muxio_try_128 = bound;
    if (!_muxio_try_128) co_return mx::fail(std::move(_muxio_try_128).error());
    net::TcpListener listener = std::move(*bound);
    auto expired = co_await mx::timeout(5ms, listener.accept());
    if (expired || expired.error() != std::make_error_code(std::errc::timed_out)) {
        co_return false;
    }
    auto pending_result = mx::spawn(listener.accept());
    auto&& _muxio_try_135 = pending_result;
    if (!_muxio_try_135) co_return mx::fail(std::move(_muxio_try_135).error());
    auto pending = std::move(*pending_result);
    auto connected = co_await net::connect(
        "127.0.0.1:" + std::to_string(listener.local_port()));
    auto&& _muxio_try_139 = connected;
    if (!_muxio_try_139) co_return mx::fail(std::move(_muxio_try_139).error());
    while (!pending.done()) {
        co_await mx::sleep_for(1ms);
    }
    co_return pending.done();
}

static mx::task<mx::expected<bool, mx::error_code>> refused_connection() {
    auto bound = net::TcpListener::bind(0);
    auto&& _muxio_try_148 = bound;
    if (!_muxio_try_148) co_return mx::fail(std::move(_muxio_try_148).error());
    const std::uint16_t port = bound->local_port();
    bound->reset();
    auto connected = co_await net::connect("127.0.0.1:" + std::to_string(port));
    co_return !connected && connected.error() == std::make_error_code(std::errc::connection_refused);
}

static mx::task<mx::expected<bool, mx::error_code>> read_until_preserves_remainder() {
    auto bound = net::TcpListener::bind(0);
    auto&& _muxio_try_157 = bound;
    if (!_muxio_try_157) co_return mx::fail(std::move(_muxio_try_157).error());
    net::TcpListener listener = std::move(*bound);
    auto connected = co_await net::connect(listener.local_endpoint());
    auto&& _muxio_try_160 = connected;
    if (!_muxio_try_160) co_return mx::fail(std::move(_muxio_try_160).error());
    auto accepted = co_await listener.accept();
    auto&& _muxio_try_162 = accepted;
    if (!_muxio_try_162) co_return mx::fail(std::move(_muxio_try_162).error());
    auto sent = co_await accepted->write_all("first\nsecond\n");
    auto&& _muxio_try_164 = sent;
    if (!_muxio_try_164) co_return mx::fail(std::move(_muxio_try_164).error());
    muxio::io::BufReader<net::TcpStream> reader{std::move(*connected)};
    auto first = co_await reader.read_until('\n');
    auto&& _muxio_try_166 = first;
    if (!_muxio_try_166) co_return mx::fail(std::move(_muxio_try_166).error());
    auto second = co_await reader.read_until('\n');
    auto&& _muxio_try_168 = second;
    if (!_muxio_try_168) co_return mx::fail(std::move(_muxio_try_168).error());
    co_return *first == "first\n" && *second == "second\n" && reader.buffered().empty();
}

static mx::task<mx::expected<std::size_t, mx::error_code>> read_exactly_from(
    net::TcpReadHalf& reader, char* buffer, std::size_t size) {
    co_return co_await reader.read_exactly(buffer, size);
}

static mx::task<mx::expected<bool, mx::error_code>> split_full_duplex() {
    auto bound = net::TcpListener::bind(0);
    if (!bound) {
        co_return mx::fail(bound.error());
    }
    net::TcpListener listener = std::move(*bound);
    auto server_result = mx::spawn(echo_server(listener, "hello"));
    if (!server_result) {
        co_return mx::fail(server_result.error());
    }
    auto server = std::move(*server_result);
    auto connected = co_await net::connect(listener.local_endpoint());
    if (!connected) {
        co_return mx::fail(connected.error());
    }
    auto [reader, writer] = std::move(*connected).split();
    char echoed[5]{};
    auto read_task = mx::spawn(read_exactly_from(reader, echoed, sizeof(echoed)));
    if (!read_task) {
        co_return mx::fail(read_task.error());
    }
    auto sent = co_await writer.write_all("hello");
    if (!sent) {
        co_return mx::fail(sent.error());
    }
    auto read_result = co_await std::move(*read_task);
    if (!read_result) {
        co_return mx::fail(read_result.error());
    }
    if (!*read_result) {
        co_return mx::fail((*read_result).error());
    }
    while (!server.done()) {
        auto slept = co_await mx::sleep_for(1ms);
        if (!slept) {
            co_return mx::fail(slept.error());
        }
    }
    if (**read_result != sizeof(echoed) ||
        std::string_view{echoed, sizeof(echoed)} != "hello") {
        const std::string_view view{echoed, sizeof(echoed)};
        std::fprintf(stderr,
                     "split mismatch: size=%zu view=%zu bytes=%d,%d,%d,%d,%d data=%.*s\n",
                     **read_result, view.size(), int(view[0]), int(view[1]),
                     int(view[2]), int(view[3]), int(view[4]),
                     static_cast<int>(view.size()), view.data());
        co_return false;
    }
    co_return true;
}

static mx::task<mx::expected<net::TcpStream, mx::error_code>> connect_only(net::Endpoint endpoint) {
    co_return co_await net::connect(endpoint);
}

struct ReadyReadState {
    std::atomic<bool> peer_started{false};
    std::atomic<int> observed_peer_at{-1};
};

static mx::task<void> mark_peer(ReadyReadState& state) {
    state.peer_started.store(true, std::memory_order_release);
    co_return {};
}

static mx::task<mx::status<mx::error_code>> burst_server(net::TcpListener listener,
                                                         std::string payload) {
    auto accepted = co_await listener.accept();
    if (!accepted) {
        co_return mx::fail(accepted.error());
    }
    auto sent = co_await accepted->write_all(payload);
    if (!sent) {
        co_return mx::fail(sent.error());
    }
    co_return {};
}

// Consecutive immediately-ready reads must feed the cooperative budget. Without
// it, a socket with buffered data can monopolize its worker and starve peers.
static mx::task<mx::expected<bool, mx::error_code>> ready_read_budget_probe(
    ReadyReadState& state) {
    auto bound = net::TcpListener::bind(0);
    if (!bound) {
        co_return mx::fail(bound.error());
    }
    const std::uint16_t port = bound->local_port();
    std::string payload(8192, 'x');
    auto server = mx::spawn(burst_server(std::move(*bound), payload));
    if (!server) {
        co_return mx::fail(server.error());
    }
    auto connected = co_await net::connect(
        net::Endpoint{net::Ipv4Endpoint::loopback(port)});
    if (!connected) {
        co_return mx::fail(connected.error());
    }
    auto peer = mx::spawn(mark_peer(state));
    if (!peer) {
        co_return mx::fail(peer.error());
    }
    std::size_t total = 0;
    char byte = 0;
    while (total < payload.size()) {
        auto n = co_await connected->read(&byte, 1);
        if (!n) {
            co_return mx::fail(n.error());
        }
        if (*n == 0) {
            break;
        }
        ++total;
        if (state.observed_peer_at.load(std::memory_order_acquire) < 0 &&
            state.peer_started.load(std::memory_order_acquire)) {
            state.observed_peer_at.store(static_cast<int>(total),
                                         std::memory_order_release);
        }
    }
    auto server_joined = co_await std::move(*server);
    auto peer_joined = co_await std::move(*peer);
    const bool server_ok = server_joined.has_value() && *server_joined;
    const bool peer_ok = peer_joined.has_value();
    const auto snapshot = mx::t_runtime->metrics_snapshot();
    const int observed = state.observed_peer_at.load(std::memory_order_acquire);
    const bool fairness =
        observed >= 0 && observed < static_cast<int>(payload.size());
#if defined(_WIN32)
    // IOCP always submits an overlapped operation, even when data is already
    // buffered, so every read is a scheduler suspension and there is no
    // always-ready syscall fast path to charge against the budget.
    const bool budget_ok = true;
#else
    const bool budget_ok = snapshot.budget_yields > 0;
#endif
    if (!fairness || !budget_ok) {
        std::printf("ready-read budget: yields=%llu observed=%d total=%zu\n",
                    static_cast<unsigned long long>(snapshot.budget_yields),
                    observed, total);
    }
    co_return total == payload.size() && server_ok && peer_ok && fairness &&
              budget_ok;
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
        // Budget fairness for always-ready reads on both scheduler policies.
        ReadyReadState state;
        mx::LocalRuntime runtime;
        auto r = runtime.block_on(ready_read_budget_probe(state));
        CHECK_TASK(r);
    }
    {
        ReadyReadState state;
        auto r = run(ready_read_budget_probe(state));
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
        auto r = run(split_full_duplex());
        CHECK_TASK(r);
    }
    {
        constexpr auto endpoint = net::Ipv4Endpoint::parse("127.0.0.1:8080");
        static_assert(endpoint && endpoint->port() == 8080);
        static_assert(endpoint->address() == std::array<std::uint8_t, 4>{127, 0, 0, 1});
        const auto generic = net::Endpoint::parse("127.0.0.1:8080");
        CHECK(generic && generic->is_ipv4() && generic->port() == 8080);
        CHECK(!net::Endpoint::parse("127.0.1:80"));
        CHECK(!net::Endpoint::parse("256.0.0.1:80"));
        CHECK(!net::Endpoint::parse("localhost:80"));
        const auto v6 = net::Endpoint::parse("[::1]:8080");
        CHECK(v6 && v6->is_ipv6() && v6->port() == 8080);
        CHECK(v6 && v6->as_ipv6() != nullptr &&
              v6->as_ipv6()->address()[15] == 1);
        CHECK(!net::Endpoint::parse("[::1]"));
        CHECK(!net::Endpoint::parse("[1:2:3:4:5:6:7:8:9]:80"));
    }
    {
        // A socket may outlive its Runtime. Registration detachment must make
        // descriptor cleanup safe without touching the destroyed event loop.
        auto bound = net::TcpListener::bind(0);
        CHECK(bound.has_value());
        if (bound) {
            auto connected = run(connect_only(bound->local_endpoint()));
            CHECK(connected.has_value() && *connected && (*connected)->valid());
            if (connected && *connected) {
                (*connected)->reset();
            }
        }
    }
    if (g_fail == 0) {
        std::printf("ALL TCP I/O TESTS PASSED\n");
        return 0;
    }
    std::printf("FAILED (%d)\n", g_fail);
    return 1;
}
