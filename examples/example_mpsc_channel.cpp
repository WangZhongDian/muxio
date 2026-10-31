#include <muxio/muxio.hpp>

#include <cstdio>

namespace mx = muxio;

mx::task<void> produce(mx::channel::mpsc::Sender<int> sender, int first) {
    for (int value = first; value < first + 2; ++value) {
        MUXIO_CO_TRY(co_await sender.send(value));
    }
    co_return {};
}

mx::task<void> demo() {
    auto made = mx::channel::make_bounded<int>(2);
    MUXIO_CO_TRY(made);
    auto pair = std::move(*made);

    auto first_sender = pair.sender.clone();
    auto second_sender = pair.sender.clone();
    MUXIO_CO_TRY(first_sender);
    MUXIO_CO_TRY(second_sender);

    auto first = mx::spawn(produce(std::move(*first_sender), 10));
    auto second = mx::spawn(produce(std::move(*second_sender), 20));

    for (int index = 0; index < 4; ++index) {
        auto received = co_await pair.receiver.recv();
        MUXIO_CO_TRY(received);
        std::printf("received: %d\n", *received);
    }

    MUXIO_CO_TRY(co_await first);
    MUXIO_CO_TRY(co_await second);
    MUXIO_CO_TRY(pair.sender.close());
    std::puts("all producers finished; channel closed");
    co_return {};
}

int main() {
    mx::LocalRuntime runtime;
    auto result = runtime.block_on(demo());
    return result ? 0 : 1;
}
