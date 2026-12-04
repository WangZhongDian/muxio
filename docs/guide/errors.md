# 错误处理与 flow

Muxio 在编译期禁用异常。可恢复的环境、准入和启动失败是普通返回值：系统边界用 `std::error_code`，业务边界用你选择的错误类型。OOM、内部不变量和无效/已消费的 join handle 仍会诊断后终止。

## 基本词汇

```cpp
using error_code = std::error_code;                       // muxio::error_code
template <typename T, typename E>
using expected = std::expected<T, E>;                     // muxio::expected

template <typename E>
using status = std::expected<void, E>;                    // muxio::status

template <typename E>
auto fail(E&& error);                                     // 构造 unexpected
```

- valueless 成功：`co_return {};`，类型是 `status<error_code>`。
- 失败：`co_return muxio::fail(std::errc::invalid_argument);` 或 `muxio::fail(ec)`。
- 系统 API 的签名统一固定为 `task<expected<T, muxio::error_code>>`。

```cpp
muxio::task<muxio::status<muxio::error_code>> flush() {
    auto written = co_await file.write(buffer);
    if (!written) {
        co_return muxio::fail(std::move(written).error());
    }
    co_return {};
}
```

## await 透明，执行入口只有一层结果

| 任务类型 | `co_await task` / `co_await JoinHandle` | `block_on` |
| --- | --- | --- |
| `task<int>` | `int` | `expected<int, error_code>` |
| `task<void>` | `void` | `status<error_code>` |
| `task<expected<T, E>>` | `expected<T, E>` | `expected<T, E>` |

`block_on` 必须能报告启动、准入和运行时故障，所以已有错误域的 `E` 必须可由 `error_code` 构造。`timeout`、`spawn_blocking` 的等待结果使用同样的扁平化规则，不再嵌套一层。

`spawn(task<T>)` 的**提交结果**是 `expected<JoinHandle<T>, error_code>`；`detach(task)` 是 `status<error_code>`。先检查提交，再 await 真正的 handle，得到任务实际的 `T`。没有活动运行时、无效根任务和并发 `block_on` 都返回错误；无效/已消费的 join handle 不会被伪造成任务结果。

业务内部可以使用不能从系统错误构造的类型，只在执行边界映射：

```cpp
struct BusinessError { int code; }; // 不可由 error_code 构造
struct EntryError {
    std::variant<BusinessError, muxio::error_code> cause;
    explicit EntryError(BusinessError error) : cause(error) {}
    explicit EntryError(muxio::error_code error) : cause(error) {}
};

// business() -> task<expected<int, BusinessError>>
auto result = runtime.block_on(
    muxio::flow(business())
        .map_error([](BusinessError error) { return EntryError{error}; })
        .run()); // expected<int, EntryError>

// 编译期拒绝：BusinessError 不满足入口的 RuntimeError 约束
// auto invalid = runtime.block_on(business());
```

可选 `runtime.start()` 提前启动 worker 与事件服务，构造函数不创建 OS 线程；`block_on` 使用相同的启动路径，也返回启动失败。首次后端故障粘性毒化 Runtime 并请求根任务取消，达到静默后覆盖根任务成功结果。排空是协作式的，不能保证内核无法退休请求或不合作任务也能安全恢复，见[运行时](/guide/runtime)。

## 两种传播风格

### 协程体内：显式检查

适用于有循环、分支、多次 join 或清理逻辑的函数：

```cpp
muxio::task<muxio::expected<int, muxio::error_code>> sum_all() {
    int total = 0;
    for (int i = 0; i < 10; ++i) {
        auto part = co_await fetch(i);
        if (!part) co_return muxio::fail(std::move(part).error());
        total += *part;
    }
    co_return total;
}
```

这里没有宏，也没有 `?` 运算符。显式检查让取消点、循环边界和清理顺序都留在源码里。

### 一次性线性流水线：flow

当流程是“一步接一步、成功就继续、失败就短路”时，用 `flow`：

```cpp
return muxio::flow(connect(endpoint))
    .map_error(to_app_error)     // error_code -> AppError
    .and_then(send_request)      // 异步或同步的 fallible 步骤
    .and_then(parse_response)
    .map(normalize)              // 不会失败的值变换
    .recover(cached_response)    // 失败时恢复
    .tap_error([](const AppError& e) { log(e); })
    .run();                      // 返回普通 task
```

## flow 的成员

| 方法 | 续体形状 | 结果 |
| --- | --- | --- |
| `and_then(f)` | `V -> task<expected<U, E>>` 或 `V -> expected<U, E>` | `task<expected<U, E>>` |
| `map(f)` | `V -> U`（同步，`U` 可为 `void`） | `task<expected<U, E>>` |
| `map_error(f)` | `E -> E2`（同步） | `task<expected<V, E2>>` |
| `recover(f)` | `E -> task<expected<V, E2>>` 或 `E -> expected<V, E2>` | `task<expected<V, E2>>` |
| `tap(f)` | `const V& -> 可忽略` | `task<expected<V, E>>` |
| `tap_error(f)` | `const E& -> 可忽略` | `task<expected<V, E>>` |

`run()` 产生一个普通的惰性 `task`；await 和准入 API 的规则不变，`block_on` / `timeout` 仍要求运行时可表达的错误域。

### 错误域是显式的

- `and_then` 要求续体返回**相同的** `E`。它不会隐式转换错误。
- 只有 `map_error`（保留值，换错误类型）和 `recover`（尝试恢复，可换错误类型）能跨错误域。
- 需要混用不同错误类型时，先 `map_error` 到统一域，再继续链。

### void 与 status

当流水线的值是 `void`（即 `muxio::status<E>`）时，续体使用无参形式：

```cpp
muxio::flow(ok_tick())
    .and_then(step)        // step() -> task<status<E>>
    .and_then(finish)
    .run();
```

### 从同步结果起步

`flow` 可以直接接受一个已经算好的 `expected`，所以像 `TcpListener::bind` 这样的同步构造不需要额外协程包装：

```cpp
return muxio::flow(muxio::io::net::TcpListener::bind(endpoint))
    .and_then(serve)
    .run();
```

## 完整例子

```cpp
struct AppError {
    int code;
    explicit AppError(int value) : code(value) {}
    explicit AppError(muxio::error_code error) : code(error.value()) {}
};

AppError to_app_error(muxio::error_code error) {
    return AppError{error.value()};
}

muxio::task<std::expected<int, AppError>> send_request(int connection) {
    auto slept = co_await muxio::sleep_for(1ms);
    if (!slept) {
        co_return muxio::fail(AppError{slept.error().value()});
    }
    co_return connection * 10;
}

std::expected<std::string, AppError> parse_response(int payload) {
    return std::string{"response-"} + std::to_string(payload);
}

muxio::task<std::expected<std::string, AppError>> fetch() {
    return muxio::flow(connect())            // task<expected<int, error_code>>
        .map_error(to_app_error)             // error_code -> AppError
        .and_then(send_request)              // 异步步骤
        .and_then(parse_response)            // 同步步骤
        .map([](std::string body) { return body; })
        .run();
}
```

完整可运行版本见 `examples/example_async_chain.cpp`。

## 什么时候不要用 flow

| 场景 | 建议 |
| --- | --- |
| 循环、状态机、条件分支 | 普通协程体 + 显式检查 |
| `spawn` 两个任务再 join | 协程体：扇出/汇合没有链式等价形状 |
| 极热路径（每包一次） | 手写协程循环；用 `muxio_bench_chain` 对比每节点开销 |

`flow` 的节点本身不创建协程帧，`run()` 只创建一个执行器帧；但每个异步回调仍会在被调用时创建自己的任务帧。它的定位是**一次性线性管道**，不是通用 monadic 框架。

## 取消与 flow

取消不是独立的错误通道。`timeout(duration, flow(...).run())` 会取消当前正在等待的步骤；步骤返回 `operation_canceled`，随后按普通错误沿链传播。想区分“业务错误”和“被取消”，检查 `error() == std::errc::operation_canceled`。

## 常见错误码

| `std::errc` | 出现场景 |
| --- | --- |
| `operation_canceled` | 任何取消感知等待点 |
| `timed_out` | `timeout` 到期 |
| `operation_not_permitted` | 没有活动运行时、空 handle、无效 token |
| `state_not_recoverable` | 可报告的运行时服务状态故障（不包括无效 join 契约） |
| `message_size` | 编解码器超过长度上限 |
| `no_message_available` | 对端关闭 / EOF |
| `operation_in_progress` | epoll/kqueue 上同一方向已有并发操作 |

名称解析有独立的 `muxio::io::net::resolve_errc`：`host_not_found`、`temporary_failure`、`service_not_found`，避免把 DNS 语义塞进通用 errno。
