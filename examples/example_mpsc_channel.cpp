#include <muxio/muxio.hpp>

#include <cstdio>

namespace mx = muxio;

mx::task<mx::status<mx::error_code>> produce(mx::channel::mpsc::Sender<int> sender, int first) {
    for (int value = first; value < first + 2; ++value) {
        MUXIO_CO_TRY(co_await sender.send(value));
    }
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> demo() {
    auto made = mx::channel::make_bounded<int>(2);
    MUXIO_CO_TRY(made);
    auto pair = std::move(*made);

    auto first_sender = pair.sender.clone();
    auto second_sender = pair.sender.clone();
    MUXIO_CO_TRY(first_sender);
    MUXIO_CO_TRY(second_sender);

    auto first = mx::spawn(produce(std::move(*first_sender), 10));
    MUXIO_CO_TRY(first);
    auto second = mx::spawn(produce(std::move(*second_sender), 20));
    MUXIO_CO_TRY(second);

    for (int index = 0; index < 4; ++index) {
        auto received = co_await pair.receiver.recv();
        MUXIO_CO_TRY(received);
        std::printf("received: %d\n", *received);
    }

    auto first_result = co_await std::move(*first);
    MUXIO_CO_TRY(first_result);
    MUXIO_CO_TRY(*first_result);
    auto second_result = co_await std::move(*second);
    MUXIO_CO_TRY(second_result);
    MUXIO_CO_TRY(*second_result);
    MUXIO_CO_TRY(pair.sender.close());
    std::puts("all producers finished; channel closed");
    co_return mx::status<mx::error_code>{};
}

int main() {
    mx::LocalRuntime runtime;
    auto result = runtime.block_on(demo());
    return result && *result ? 0 : 1;
}
