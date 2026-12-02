# 常见模式与配方

这一页把前文的原语组合成可直接套用的模式。所有片段都假定位于协程体内，并且已经 `#include <muxio/muxio.hpp>`。

## 1. 可被 Ctrl-C 中断的 accept 循环

`select` 让“等待连接”和“等待退出信号”互斥，输掉的分支会被取消并 join：

```cpp
muxio::task<muxio::status<muxio::error_code>> serve(net::Endpoint endpoint) {
    auto bound = net::TcpListener::bind(endpoint);
    if (!bound) co_return muxio::fail(bound.error());
    auto listener = std::move(*bound);

    for (;;) {
        auto next = co_await muxio::select(
            [&] { return listener.accept(); },       // task<expected<TcpStream, error_code>>
            [] { return muxio::signal::ctrl_c(); }); // task<status<error_code>>

        if (!next) co_return muxio::fail(next.error());
        if (next->index() == 1) break;               // Ctrl-C：accept 已被取消

        auto accepted = std::get<0>(std::move(*next));
        if (!accepted) co_return muxio::fail(accepted.error());

        auto detached = muxio::detach(handle_connection(std::move(*accepted)));
        if (!detached) co_return muxio::fail(detached.error());
    }
    co_return {};
}
```

注意 `select` 的分支值类型：`accept()` 返回 `task<expected<TcpStream, error_code>>`，所以变体里放的是 `expected<TcpStream, error_code>`；`ctrl_c()` 是 `status`，映射为 `std::monostate`。

## 2. 有界并发 + 动态收集

信号量限制同时在途的数量，`JoinSet` 动态收集结果：

```cpp
muxio::task<muxio::expected<int, muxio::error_code>> work(int id) {
    auto slept = co_await muxio::sleep_for(10ms);
    if (!slept) co_return muxio::fail(slept.error());
    co_return id * 2;
}

muxio::task<muxio::status<muxio::error_code>> run_bounded() {
    muxio::sync::Semaphore slots{4};
    muxio::JoinSet<muxio::expected<int, muxio::error_code>> set;
    int total = 0;

    for (int i = 0; i < 16; ++i) {
        auto added = set.spawn(
            [&slots, i]() -> muxio::task<muxio::expected<int, muxio::error_code>> {
                auto acquired = co_await slots.acquire();
                if (!acquired) co_return muxio::fail(acquired.error());
                auto permit = std::move(*acquired);
                co_return co_await work(i);
            }());
        if (!added) co_return muxio::fail(added.error());
    }

    for (;;) {
        auto next = co_await set.join_next();
        if (!next) {
            if (next.error() == std::make_error_code(std::errc::state_not_recoverable)) {
                break;                     // 没有剩余子任务
            }
            co_return muxio::fail(next.error());
        }
        if (!*next) continue;              // 子任务的运行时错误（取消等）
        if (!**next) continue;             // 业务错误
        total += ***next;                  // 三层：集合 -> 子任务结果 -> expected
    }

    std::printf("total=%d\n", total);
    co_return {};
}
```

三层解引用看起来笨拙，但每一层含义不同：集合状态、子任务运行时结果、业务值。需要短路错误时，在 `!*next` / `!**next` 分支里 `co_return fail(...)`，而不是 `continue`。

## 3. 超时 + 重试

```cpp
muxio::task<muxio::expected<std::string, muxio::error_code>> request(
    net::Endpoint endpoint) {
    // ... 一次完整的连接、发送、读取 ...
}

muxio::task<muxio::expected<std::string, muxio::error_code>> fetch_with_retry(
    net::Endpoint endpoint) {
    muxio::error_code last = std::make_error_code(std::errc::timed_out);

    for (int attempt = 0; attempt < 3; ++attempt) {
        auto result = co_await muxio::timeout(2s, request(endpoint));

        if (!result) {                     // 超时层
            last = result.error();
            if (last == std::errc::operation_canceled) {
                co_return muxio::fail(last);   // 父任务被取消，不再重试
            }
            continue;
        }
        if (*result) {
            co_return **result;            // 业务成功
        }
        last = (*result).error();          // 业务失败
    }
    co_return muxio::fail(last);
}
```

关键点：`timeout` 返回 `expected<expected<T, error_code>, error_code>`；**取消不重试**，只有超时或业务失败才重试。

## 4. 长度前缀协议

服务端与客户端使用同一个 `LengthDelimitedCodec`：

```cpp
muxio::task<muxio::status<muxio::error_code>> session(net::TcpStream stream) {
    muxio::io::Framed<net::TcpStream, muxio::io::LengthDelimitedCodec> framed{
        std::move(stream), muxio::io::LengthDelimitedCodec{1 << 20}};

    for (;;) {
        auto frame = co_await framed.next();
        if (!frame) break;                     // EOF 或协议错误
        auto sent = co_await framed.send(*frame);   // 原样回显
        if (!sent) co_return muxio::fail(sent.error());
    }
    co_return {};
}
```

`Framed` 内部缓冲可以一次读出多帧；`next()` 只在确实需要更多字节时才读 socket。

## 5. 确定性测试超时

用 `ManualClock` 让时间由执行器推进，测试无需真实等待：

```cpp
bool request_times_out() {
    muxio::ManualClock clock;
    muxio::LocalRuntime runtime;
    runtime.set_clock(clock);

    auto slow = []() -> muxio::task<int> {
        auto slept = co_await muxio::sleep_for(std::chrono::hours{1});
        if (!slept) co_return -1;          // 被 timeout 取消
        co_return 7;
    };

    auto result = runtime.block_on(
        muxio::timeout(std::chrono::seconds{30}, slow()));

    return !result && result.error() == std::errc::timed_out;
}
```

`ManualClock` 只在执行器既没有可运行任务、也没有在途 poll 时前进，因此顺序是确定的。基准测试仍应使用 `muxio::Clock::now()`，它永远是真实墙钟。

## 6. 关闭后台任务

```cpp
muxio::sync::CancellationSource shutdown;
muxio::JoinSet<int> workers;

for (int i = 0; i < 4; ++i) {
    auto added = workers.spawn(worker(i, shutdown.token()));
    if (!added) co_return muxio::fail(added.error());
}

// ... 运行一段时间，或等待某个触发条件 ...

shutdown.cancel();                  // 广播给所有观察令牌的 worker
co_await workers.shutdown();        // 等它们真正退出
```

`shutdown.cancel()` 只是请求；`workers.shutdown()` 是屏障。两者都不能省略。

## 反模式

| 写法 | 问题 | 替代 |
| --- | --- | --- |
| 在任务里 `std::this_thread::sleep_for` | 阻塞调度器线程 | `muxio::sleep_for` |
| 在 `block_on` 之外 `co_await` | 没有运行时上下文 | `RuntimeHandle` 提交 |
| 用 `atomic<bool>` 轮询退出 | 空转、不可取消 | `CancellationSource` / `select` |
| 在 `spawn_blocking` 中捕获引用 | 等待者取消后函数仍在访问 | 按值捕获 |
| 丢弃 `JoinSet` 等待析构 | 析构不等待，可能提前离开作用域 | 显式 `co_await shutdown()` |
| 在高频路径上创建 `flow` | 每包一次流水线开销 | 手写协程循环，用 `muxio_bench_chain` 验证 |
