# 任务与结构化并发

## task 是惰性的

`task<T>` 创建时不会运行任何代码；它在被 `co_await`、`spawn` 或 `block_on` 接管后才开始。

```cpp
muxio::task<int> answer() {
    co_return 42;
}

// 此时什么都没发生
auto t = answer();
```

属性：

- **move-only**，不可复制。
- `co_await task<T>` 直接得到 `T`，不会再包一层 `task`。
- 错误必须显式出现在值类型里，例如 `task<expected<T, E>>`；库不会把异常或隐式错误通道塞进 `task`。
- `task<void>` 的成功写法是 `co_return {};`。**不要写 `co_return;`**。

## spawn、join、detach

```cpp
auto child = muxio::spawn(work());     // expected<JoinHandle<T>, error_code>
if (!child) {
    co_return muxio::fail(std::move(child).error());
}

auto result = co_await std::move(*child);   // expected<T, error_code>（外层）
```

| 操作 | 语义 |
| --- | --- |
| `spawn(task)` | 在当前运行时接纳任务，返回 move-only 的 `JoinHandle<T>` |
| `co_await handle` | 等待完成，消费 handle，返回 `expected<T, error_code>` |
| `handle.cancel()` | 请求协作式取消；不强制中断 |
| `handle.abort()` | 强制拆帧：不运行协作清理体，但仍执行帧析构；对需要有序清理的状态不安全 |
| `handle.done()` | 仅查询完成状态，不消费 |
| `detach(task)` | 放弃 join 所有权，任务继续运行；返回 `status<error_code>` |
| 丢弃 handle | 请求取消并孤儿化子任务；运行时仍跟踪到它真正退出 |

`spawn` / `detach` 在**没有活动运行时**时返回 `operation_not_permitted`；被拒绝的任务由 API 负责销毁。运行时的外部提交入口是 `RuntimeHandle`，见[运行时与调度器](/guide/runtime#关闭与外部提交)。

### 两层错误的实际形状

```cpp
muxio::task<muxio::expected<int, muxio::error_code>> child_task() {
    auto slept = co_await muxio::sleep_for(5ms);
    if (!slept) co_return muxio::fail(std::move(slept).error());
    co_return 7;
}

auto child = muxio::spawn(child_task());
auto result = co_await std::move(*child);
// result 的类型是 expected<expected<int, error_code>, error_code>
if (!result) { /* 运行时/取消层失败 */ }
if (!*result) { /* 业务层失败 */ }
```

内层 `expected` 是任务值本身，外层是 `JoinHandle` 的运行时结果。`co_await` 一个 `expected` 类型的任务不会自动展平，必须显式检查两次。

## 组合子

| 助手 | 结果 | 行为 |
| --- | --- | --- |
| `when_all(tasks...)` | `task<expected<tuple<Ts...>, error_code>>` | 全部运行，按参数顺序返回 |
| `try_join(tasks...)` | `task<expected<tuple<Ts...>, E>>` | 首个失败取消所有兄弟，等完整屏障后返回该错误 |
| `when_any(tasks...)` | `task<expected<variant<Ts...>, error_code>>` | 第一个完成者胜出，其余取消并 join |
| `select(factories...)` | `task<expected<variant<...>, error_code>>` | 同上，但分支在各自帧内就地构造 |
| `JoinSet<T>` | 动态集合 | `spawn` / `join_next` / `cancel_all` / `shutdown` |

`void` 分支用 `std::monostate` 表示；`status<E>`（即 `expected<void, E>`）在 `try_join` 中同样映射为 `monostate`。

```cpp
auto all = co_await muxio::when_all(work("first", 1, 30ms),
                                    work("second", 2, 10ms));
if (!all) co_return muxio::fail(all.error());
std::printf("%d, %d\n", std::get<0>(*all), std::get<1>(*all));
```

### try_join 的要求

- 每个任务必须是 `task<expected<Ti, E>>`，且 `E` 相同。
- `E` 必须能由 `muxio::error_code` 构造，这样父任务取消和准入失败可以复用同一错误层。
- 失败按**完成顺序**决定：第一个失败者触发兄弟取消，但必须等所有分支退出后才返回。

### select 与不可移动的 awaiter

`select` 接收的是**延迟表达式**，每个工厂在独立分支帧里调用，因此 timer、channel、I/O 这类不可移动的 awaiter 可以就地构造，不经过拷贝或移动：

```cpp
auto raced = co_await muxio::select(
    [&] { return socket.read(buffer); },
    [&] { return muxio::sleep_for(1s); });

if (!raced) co_return muxio::fail(std::move(raced).error());
if (raced->index() == 1) {
    // 超时分支
}
```

工厂表达式和被引用的局部变量必须活过整个 `co_await`；直接 `co_await muxio::select(...)` 天然满足。工厂返回 `task<T>` 时会被直接 spawn，不再多包一层帧。

### JoinSet

```cpp
muxio::JoinSet<int> set;
for (int i = 0; i < 3; ++i) {
    auto added = set.spawn(work(i));
    if (!added) co_return muxio::fail(added.error());
}

for (;;) {
    auto next = co_await set.join_next();
    if (!next) break;                       // state_not_recoverable：没有未 join 的子任务
    if (next->has_value()) {
        std::printf("value: %d\n", **next);
    }
}
```

`join_next()` 返回 `expected<expected<T, error_code>, error_code>`：

- 内层错误是子任务的运行结果。
- 外层 `state_not_recoverable` 表示集合里没有剩余子任务。
- 外层 `operation_canceled` 表示**等待者**被取消。

`cancel_all()` 请求取消但保持集合打开；`shutdown()` 关闭集合、取消所有剩余子任务，并等待它们真正退出。

::: warning JoinSet 的析构不会同步等待
单线程调度器上，析构函数阻塞等待可能死锁。因此析构只会取消子任务、摘掉完成回调，让每个子任务退出后自行回收帧。需要取消屏障时，显式 `co_await set.shutdown()`。
:::

`JoinSet` 只允许一个消费者，且必须活过所有未完成的 `join_next()` 和 `shutdown()` 调用。

## 每个组合子都是取消屏障

`when_all`、`try_join`、`when_any`、`select`、`JoinSet::shutdown` 以及 `timeout` 都不会在分支“被请求取消”时立刻返回，而是等分支真正退出。这样可以保证：

- 分支帧和它引用的栈上状态不会在组合子返回后被访问。
- 取消是协作式的：如果分支从不检查取消，屏障会无限期等待。

这条规则同样适用于 `JoinHandle`：取消父任务会请求子任务取消，并等待子任务实际退出后才恢复父任务。

## 实践建议

- **叶子任务返回 `task<T>`，可失败任务返回 `task<expected<T, E>>`**，不要用 `void` + 全局错误。
- 一次性线性流程用 `flow`；有扇出、循环或多次 join 时用协程体 + 显式检查（见[错误处理](/guide/errors)）。
- 长生命周期后台任务用 `detach`，但要保证它不引用已经离开作用域的状态。
- 需要“父退出则全部退出”时用 `JoinSet`，并在父作用域结束前 `co_await shutdown()`。
