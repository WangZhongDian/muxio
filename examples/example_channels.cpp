#include <muxio/muxio.hpp>

#include <chrono>
#include <cstdio>
#include <system_error>
#include <utility>

namespace mx = muxio;

namespace {

mx::task<mx::status<mx::error_code>> demo() {
    std::printf("unbounded mpsc\n");
    auto unbounded = mx::channel::make_unbounded<int>();
    if (!unbounded) {
        co_return mx::fail(unbounded.error());
    }
    for (int index = 0; index < 4; ++index) {
        auto sent = co_await unbounded->sender.send(index);
        if (!sent) {
            co_return mx::fail(sent.error());
        }
    }
    for (int index = 0; index < 4; ++index) {
        auto received = co_await unbounded->receiver.recv();
        if (!received) {
            co_return mx::fail(received.error());
        }
        std::printf("  received %d\n", *received);
    }

    std::printf("watch\n");
    auto watch = mx::channel::make_watch<int>(1);
    if (!watch) {
        co_return mx::fail(watch.error());
    }
    auto observer = watch->receiver.clone();
    if (!observer) {
        co_return mx::fail(observer.error());
    }
    auto changed = watch->sender.send(2);
    if (!changed) {
        co_return mx::fail(changed.error());
    }
    auto waited = co_await watch->receiver.changed();
    if (!waited) {
        co_return mx::fail(waited.error());
    }
    auto value = watch->receiver.borrow();
    if (!value) {
        co_return mx::fail(value.error());
    }
    std::printf("  watch value: %d, observer pending: %d\n", *value,
                observer->has_changed());

    std::printf("broadcast\n");
    auto broadcast = mx::channel::make_broadcast<int>(2);
    if (!broadcast) {
        co_return mx::fail(broadcast.error());
    }
    auto second = broadcast->receiver.clone();
    if (!second) {
        co_return mx::fail(second.error());
    }
    for (int index = 0; index < 3; ++index) {
        auto sent = broadcast->sender.send(index);
        if (!sent) {
            co_return mx::fail(sent.error());
        }
    }
    // Capacity 2 makes the first receiver lag behind the retained window.
    auto lagged = co_await broadcast->receiver.recv();
    if (lagged) {
        co_return mx::fail(std::errc::state_not_recoverable);
    }
    std::printf("  first receive: %s\n", lagged.error().message().c_str());
    auto oldest = co_await broadcast->receiver.recv();
    auto second_lagged = co_await second->recv();
    auto copy = co_await second->recv();
    if (!oldest || second_lagged || !copy) {
        co_return mx::fail(std::errc::state_not_recoverable);
    }
    std::printf("  retained pair: %d, %d\n", *oldest, *copy);
    co_return mx::status<mx::error_code>{};
}

} // namespace

int main() {
    mx::LocalRuntime runtime;
    auto result = runtime.block_on(demo());
    if (!result || !*result) {
        std::printf("demo failed\n");
        return 1;
    }
    return 0;
}
