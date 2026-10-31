#include <muxio/muxio.hpp>

#include <chrono>
#include <cstdio>
#include <coroutine>
#include <thread>

namespace mx = muxio;
using namespace std::chrono_literals;

class ThreadSignal {
public:
    [[nodiscard]] bool await_ready() const noexcept { return false; }

    template <mx::PromiseWithWaker Promise>
    bool await_suspend(std::coroutine_handle<Promise> handle) noexcept {
        waker_ = handle.promise().waker();
        worker_ = std::thread{[this]() noexcept {
            std::this_thread::sleep_for(10ms);
            waker_.wake();
        }};
        return true;
    }

    void await_resume() const noexcept {}

    ~ThreadSignal() {
        if (worker_.joinable()) {
            worker_.join();
        }
    }

private:
    mx::Waker waker_{};
    std::thread worker_{};
};

mx::task<void> demo() {
    std::puts("waiting for a custom awaitable");
    co_await ThreadSignal{};
    std::puts("custom awaitable resumed the task");
    co_return {};
}

int main() {
    mx::LocalRuntime runtime;
    auto result = runtime.block_on(demo());
    return result ? 0 : 1;
}
