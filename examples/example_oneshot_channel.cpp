#include <muxio/muxio.hpp>

#include <cstdio>
#include <string>

namespace mx = muxio;

mx::task<mx::status<mx::error_code>> demo() {
    auto made = mx::channel::make_oneshot<std::string>();
    if (!made) {
        co_return mx::fail(std::move(made).error());
    }
    auto pair = std::move(*made);

    auto sent = co_await pair.sender.send(std::string{"hello from oneshot"});
    if (!sent) {
        co_return mx::fail(std::move(sent).error());
    }
    auto received = co_await pair.receiver.recv();
    if (!received) {
        co_return mx::fail(std::move(received).error());
    }
    std::printf("received: %s\n", received->c_str());

    auto closed = pair.receiver.try_recv();
    if (!closed) {
        std::printf("channel finished: %s\n", closed.error().message().c_str());
    }
    co_return mx::status<mx::error_code>{};
}

int main() {
    mx::LocalRuntime runtime;
    auto result = runtime.block_on(demo());
    return result.has_value() ? 0 : 1;
}
