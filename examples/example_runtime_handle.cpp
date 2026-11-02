#include <muxio/muxio.hpp>

#include <atomic>
#include <cstdio>
#include <thread>

namespace mx = muxio;

mx::task<mx::status<mx::error_code>> increment(std::atomic<int>& value) {
    value.fetch_add(1, std::memory_order_relaxed);
    co_return mx::status<mx::error_code>{};
}

struct Submission {
    mx::expected<mx::JoinHandle<mx::status<mx::error_code>>, mx::error_code> child;
};

mx::task<mx::status<mx::error_code>> submit_from_foreign_thread(mx::RuntimeHandle handle,
                                                std::atomic<int>& value,
                                                Submission& submission) {
    std::thread producer{[&]() noexcept {
        submission.child = handle.spawn(increment(value));
    }};
    producer.join();

    if (!submission.child) {
        co_return mx::fail(std::move(submission.child).error());
    }
    auto completed = co_await std::move(*submission.child);
    if (!completed) {
        co_return mx::fail(std::move(completed).error());
    }
    if (!*completed) {
        co_return mx::fail(std::move(*completed).error());
    }
    std::puts("foreign thread submitted and joined a task");
    co_return mx::status<mx::error_code>{};
}

int main() {
    mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 2}};
    auto handle = runtime.handle();
    std::atomic<int> value{0};
    Submission submission;

    auto result = runtime.block_on(
        submit_from_foreign_thread(handle, value, submission));
    if (!result) {
        std::printf("submission runtime failed: %s\n", result.error().message().c_str());
        return 1;
    }
    if (!*result) {
        std::printf("submission failed: %s\n", result->error().message().c_str());
        return 1;
    }

    std::printf("value after submission: %d\n", value.load(std::memory_order_relaxed));
    auto after_run = handle.spawn(increment(value));
    if (!after_run) {
        std::printf("inactive handle: %s\n", after_run.error().message().c_str());
    }
    return 0;
}
