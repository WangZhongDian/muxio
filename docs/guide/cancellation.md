# 取消、超时与定时器

## 协作式取消

Muxio 不抢占、不抛异常。取消是一个**任务局部的粘性请求**：

1. `JoinHandle::cancel()` 或父任务被取消时，请求被发布到目标任务。
2. 目标下一次到达内建等待点时，等待点回滚未完成的操作，恢复协程，并返回 `std::errc::operation_canceled`。
3. 协程体自行决定：处理、清理、继续传播，或者忽略。

```cpp
auto slept = co_await muxio::sleep_for(1s);
if (!slept) {
    std::puts("cancelled; running cleanup");
    co_return muxio::fail(std::move(slept).error());
}
```

所有内建等待点——定时器、yield、同步原语、通道、socket——都遵循这一约定。用户自己实现的 awaiter 如果从不检查取消，就无法被打断。

等待一个子 `task<T>` **本身不是取消检查点**。`co_await child_task()` 会把父任务的取消根交给子任务，但不会替子任务执行一次检查；取消只有在子任务到达它自己的内建等待点（或显式 `cancellation_point()`）时才生效。没有等待点的纯计算子任务链不会响应取消，需要可中断时请在循环中加入 `cancellation_point()`/`yield_now()`，或改为 `spawn` + `cancel()` + join。

`flow` 的同步 `map`、`and_then`、`recover`、`tap` 阶段同理：阶段边界只消耗协作预算并让出，不会伪造取消错误（flow 的错误类型不要求能由 `error_code` 构造）。取消应通过 source task 或异步阶段返回的错误传播。

::: tip 取消不覆盖成功
如果任务收到取消请求，但在退出前完成了有意义的清理并返回成功，那么 join 的父任务看到的是成功结果。取消是请求，不是强制结果。
:::

::: danger abort_unsafe() 不是取消
`JoinHandle::abort_unsafe()`（旧名 `abort()`）会跳过协程体的清理直接回收帧，只用于永远无法响应协作取消的自定义 awaiter。普通任务应使用 `cancel()`；需要保证清理完成时用 `cancellation_shield()`。`abort_unsafe()` 不会运行用户析构逻辑，可能泄漏任务持有的外部资源。
:::

## 三个等待点

```cpp
// 立即检查粘性请求；不挂起
auto point = co_await muxio::cancellation_point();
if (!point) co_return muxio::fail(std::move(point).error());

// 让出一次调度；同时是可取消点
auto yielded = co_await muxio::yield_now();
if (!yielded) co_return muxio::fail(std::move(yielded).error());

// 睡眠
auto slept = co_await muxio::sleep_for(10ms);
auto until = co_await muxio::sleep_until(muxio::Clock::now() + 10ms);
```

三者都返回 `status<error_code>`，必须检查。忽略返回值意味着忽略取消，也意味着编译器可能对 `nodiscard` 报警。

## 屏蔽取消

清理阶段常常需要“即使已被取消也要把这几步做完”。`cancellation_shield()` 返回一个 move-only 的 RAII 掩码：

```cpp
{
    auto shield = co_await muxio::cancellation_shield();
    auto flushed = co_await muxio::sleep_for(1ms);   // 不会被取消打断
    if (!flushed) co_return muxio::fail(std::move(flushed).error());
}   // 掩码析构，恢复投递

auto cancellation = co_await muxio::cancellation_point();
if (!cancellation) co_return muxio::fail(std::move(cancellation).error());
```

- 掩码可以跨异步清理存活。
- 丢弃最后一个掩码只是**重新允许投递**，不会清除粘性请求。
- 因此清理结束后通常需要一个显式 `cancellation_point()` 来决定是否继续传播。

## 超时

```cpp
auto timed = co_await muxio::timeout(10ms, slow_task());
// timed: expected<expected<int, error_code>, error_code>
```

`timeout` 到期时取消并 join 内部任务，**等待它真正退出**后才返回 `timed_out`。父任务自己被取消时，同样先等待清理，再返回 `operation_canceled`。

::: warning 超时不能救回不合作的代码
一个从不到达取消点的 CPU 循环、阻塞调用或自定义 awaiter 会让 `timeout`、join 和 `block_on` 无限期等待。CPU 密集工作应放入 `spawn_blocking` 或显式 `yield_now()`。
:::

## 周期性定时器

`Interval` 是抗漂移的周期定时器，每次 `tick()` 是一个可取消的协程：

```cpp
muxio::Interval ticker{100ms};
for (;;) {
    auto ticked = co_await ticker.tick();
    if (!ticked) co_return muxio::fail(std::move(ticked).error());
    // 每 100ms 执行一次
}
```

落后时的补偿策略：

| `MissedTickBehavior` | 行为 |
| --- | --- |
| `burst`（默认） | 为每个错过的周期补发一次，不产生漂移 |
| `delay` | 跳过错过的周期，从当前时间重新计一个完整周期 |
| `skip` | 跳过错过的周期，但保持原始相位 |

```cpp
muxio::Interval ticker{100ms, muxio::MissedTickBehavior::skip};
ticker.reset();   // 下一次 tick 从当前时间重新对齐
```

取消 `tick()` 不会推进 deadline，下一次调用会继续等待同一个截止时间。

## 取消令牌

`sync::CancellationSource` 拥有共享的取消标志，`CancellationToken` 是可复制的观察句柄。令牌形成显式的父子层级：

```cpp
muxio::sync::CancellationSource shutdown;
auto token = shutdown.token();
auto child = shutdown.child();     // 父取消时一并取消

muxio::task<muxio::status<muxio::error_code>> observe(
    muxio::sync::CancellationToken token) {
    auto waited = co_await token.cancelled();   // 令牌取消时成功返回
    if (!waited) co_return muxio::fail(std::move(waited).error());
    co_return {};
}
```

`token.cancelled()` 同时注册在两个取消源上：

- **令牌被取消** → 等待成功完成。
- **等待者所在任务被取消** → 返回 `operation_canceled`。

这正是 `select`、`when_any` 和 `JoinSet` 分支使用的桥接机制。被移动或默认构造的空令牌返回 `operation_not_permitted`。

## 组合示例：可取消的优雅退出

```cpp
muxio::task<muxio::status<muxio::error_code>> serve() {
    muxio::sync::CancellationSource shutdown;
    muxio::JoinSet<int> workers;

    for (int i = 0; i < 4; ++i) {
        auto added = workers.spawn(worker(i, shutdown.token()));
        if (!added) co_return muxio::fail(added.error());
    }

    // Ctrl-C 或任意退出信号触发取消
    auto interrupted = co_await muxio::select(
        [] { return muxio::signal::ctrl_c(); },
        [&] { return muxio::sleep_for(std::chrono::hours{24}); });
    if (!interrupted) co_return muxio::fail(interrupted.error());

    shutdown.cancel();
    return workers.shutdown();   // 等所有 worker 真正退出
}
```

这里 `select` 的失败分支（例如 Ctrl-C）会取消另一个分支；随后 `shutdown.cancel()` 再向所有 worker 广播。

## 检查清单

- 每个内建等待点的返回值都检查了吗？
- `timeout` 的内层 `expected` 展平了吗？
- 清理期间需要屏蔽取消吗？屏蔽后补了 `cancellation_point()` 吗？
- 后台任务是否响应取消，还是会让 `block_on` 永久等待？
- 跨线程的退出信号是否用 `CancellationSource`，而不是裸 `atomic<bool>` 轮询？
