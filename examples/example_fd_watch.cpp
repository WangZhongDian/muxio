#include <muxio/muxio.hpp>

#include <cstdio>
#include <string>
#include <utility>

namespace mx = muxio;
namespace io = mx::io;
namespace net = io::net;

namespace {

// Stand-in for an external nonblocking driver. Only this driver reads bytes;
// FdWatch knows nothing about its protocol or its result buffer.
class LineDriver {
public:
    explicit LineDriver(mx::pal::NativeHandle handle) noexcept : handle_(handle) {}

    [[nodiscard]] mx::expected<bool, mx::error_code> advance() {
        for (;;) {
            char byte = 0;
            const auto count = ::recv(mx::pal::to_socket(handle_), &byte, 1, 0);
            if (count == 1) {
                if (byte == '\n') return true;
                if (line_.size() == 128) return mx::fail(std::errc::message_size);
                line_ += byte;
                continue;
            }
            if (count == 0) return mx::fail(mx::detail::no_message_available_ec());
            const auto error = mx::pal::last_error();
            if (error == std::errc::interrupted) continue;
            if (error == std::errc::operation_would_block ||
                error == std::errc::resource_unavailable_try_again) return false;
            return mx::fail(error);
        }
    }

    [[nodiscard]] const std::string& line() const noexcept { return line_; }

private:
    mx::pal::NativeHandle handle_;
    std::string line_;
};

mx::task<mx::expected<std::string, mx::error_code>> connect_and_read(
    mx::pal::NativeHandle handle, net::Endpoint endpoint) {
    LineDriver driver{handle};
    io::FdWatch watch{handle, io::Interest::readable | io::Interest::writable,
                      mx::pal::HandleKind::socket};
    auto address = mx::pal::to_native(endpoint);
    if (!address) co_return mx::fail(address.error());
    // The external driver starts its own native operation. The runtime's
    // internal start_connect may only prepare a later completion request.
    if (::connect(mx::pal::to_socket(handle), address->addr(), address->length) != 0) {
        const auto error = mx::pal::last_error();
        if (error != std::errc::operation_would_block &&
            error != std::errc::resource_unavailable_try_again &&
            error != std::errc::operation_in_progress &&
            error != std::errc::interrupted) co_return mx::fail(error);
        auto ready = co_await watch.wait(io::Interest::writable);
        if (!ready) co_return mx::fail(ready.error());
        auto finished = mx::pal::finish_connect(mx::pal::to_socket(handle));
        if (!finished) co_return mx::fail(finished.error());
    }
    for (;;) {
        auto advanced = driver.advance();
        if (!advanced) co_return mx::fail(advanced.error());
        if (*advanced) co_return driver.line();

        auto ready = co_await watch.wait(io::Interest::readable);
        if (!ready) co_return mx::fail(ready.error());
        // Readiness, including hangup, is only a hint. Advance the driver again
        // so it can consume buffered bytes or interpret EOF itself.
    }
}

mx::task<mx::status<mx::error_code>> write_line(net::TcpListener listener) {
    auto accepted = co_await listener.accept();
    if (!accepted) co_return mx::fail(accepted.error());
    auto written = co_await accepted->write_all("external driver ready\n");
    if (!written) co_return mx::fail(written.error());
    co_return mx::status<mx::error_code>{};
}

// The external driver owns its native socket. There is no platform branch in
// the coroutine or scheduler; only PAL converts the native representation.
struct NativeOwner {
    mx::pal::NativeHandle handle;
    ~NativeOwner() { mx::pal::close_handle(handle, mx::pal::HandleKind::socket); }
};

mx::task<mx::status<mx::error_code>> demo() {
    auto listener = net::TcpListener::bind(net::Ipv4Endpoint::loopback(0));
    if (!listener) co_return mx::fail(listener.error());
    const auto endpoint = listener->local_endpoint();
    auto socket = mx::pal::tcp_socket(AF_INET);
    if (!socket) co_return mx::fail(socket.error());
    NativeOwner owner{mx::pal::from_socket(*socket)};
    auto admitted = mx::spawn(write_line(std::move(*listener)));
    if (!admitted) co_return mx::fail(admitted.error());
    auto writer = std::move(*admitted);
    auto line = co_await connect_and_read(owner.handle, endpoint);
    if (!line) writer.cancel();
    auto written = co_await writer;
    if (!line) co_return mx::fail(line.error());
    if (!written) co_return mx::fail(written.error());
    std::printf("%s\n", line->c_str());
    co_return mx::status<mx::error_code>{};
}

} // namespace

int main() {
    mx::LocalRuntime runtime;
    auto result = runtime.block_on(demo());
    if (!result) {
        std::fprintf(stderr, "%s\n", result.error().message().c_str());
        return 1;
    }
    return 0;
}
