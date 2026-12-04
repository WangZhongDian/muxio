#include <muxio/muxio.hpp>

#include <cstdio>

namespace mx = muxio;

mx::task<mx::status<mx::error_code>> produce(mx::channel::mpsc::Sender<int> sender, int first) {
    for (int value = first; value < first + 2; ++value) {
        auto sent = co_await sender.send(value);
        if (!sent) {
            co_return mx::fail(std::move(sent).error());
        }
    }
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::status<mx::error_code>> demo() {
    auto made = mx::channel::make_bounded<int>(2);
    if (!made) {
        co_return mx::fail(std::move(made).error());
    }
    auto pair = std::move(*made);

    auto first_sender = pair.sender.clone();
    auto second_sender = pair.sender.clone();
    if (!first_sender) {
        co_return mx::fail(std::move(first_sender).error());
    }
    if (!second_sender) {
        co_return mx::fail(std::move(second_sender).error());
    }

    auto first_submission = mx::spawn(produce(std::move(*first_sender), 10));
    if (!first_submission) {
        co_return mx::fail(first_submission.error());
    }
    auto first = std::move(*first_submission);
    auto second_submission = mx::spawn(produce(std::move(*second_sender), 20));
    if (!second_submission) {
        first.cancel();
        (void)co_await std::move(first);
        co_return mx::fail(second_submission.error());
    }
    auto second = std::move(*second_submission);

    for (int index = 0; index < 4; ++index) {
        auto received = co_await pair.receiver.recv();
        if (!received) {
            first.cancel();
            second.cancel();
            (void)co_await std::move(first);
            (void)co_await std::move(second);
            co_return mx::fail(std::move(received).error());
        }
        std::printf("received: %d\n", *received);
    }

    auto first_result = co_await std::move(first);
    if (!first_result) {
        second.cancel();
        (void)co_await std::move(second);
        co_return mx::fail(std::move(first_result).error());
    }
    auto second_result = co_await std::move(second);
    if (!second_result) {
        co_return mx::fail(std::move(second_result).error());
    }
    auto closed = pair.sender.close();
    if (!closed) {
        co_return mx::fail(std::move(closed).error());
    }
    std::puts("all producers finished; channel closed");
    co_return mx::status<mx::error_code>{};
}

int main() {
    mx::LocalRuntime runtime;
    auto result = runtime.block_on(demo());
    return result.has_value() ? 0 : 1;
}
