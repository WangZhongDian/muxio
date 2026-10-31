#include <muxio/muxio.hpp>

#include <cstdio>
#include <string>

namespace mx = muxio;

mx::task<void> demo() {
    auto made = mx::channel::make_oneshot<std::string>();
    MUXIO_CO_TRY(made);
    auto pair = std::move(*made);

    MUXIO_CO_TRY(co_await pair.sender.send(std::string{"hello from oneshot"}));
    auto received = co_await pair.receiver.recv();
    MUXIO_CO_TRY(received);
    std::printf("received: %s\n", received->c_str());

    auto closed = pair.receiver.try_recv();
    if (!closed) {
        std::printf("channel finished: %s\n", closed.error().message().c_str());
    }
    co_return {};
}

int main() {
    mx::LocalRuntime runtime;
    auto result = runtime.block_on(demo());
    return result ? 0 : 1;
}
