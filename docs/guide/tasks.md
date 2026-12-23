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
muxio::task<muxio::expected<int, muxio::error_code>> child_task() {
    auto slept = co_await muxio::sleep_for(5ms);
    if (!slept) co_return muxio::fail(std::move(slept).error());
    co_return 7;
}

auto submitted = muxio::spawn(child_task()); // expected<JoinHandle<...>, error_code>
if (!submitted) co_return muxio::fail(submitted.error());
auto child = std::move(*submitted);
auto result = co_await std::move(child);     // expected<int, error_code>
if (!result) { /* 业务失败 */ }
```

| 操作 | 语义 |
| --- | --- |
| `spawn(task)` | 在当前运行时尝试接纳任务，返回 `expected<JoinHandle<T>, error_code>` |
| `co_await handle` | 等待完成，消费 handle，返回子任务的实际值 `T` |
| `handle.cancel()` | 请求协作式取消；不强制中断 |
| `handle.done()` | 仅查询完成状态，不消费 |
| `detach(task)` | 尝试接纳并放弃 join 所有权；返回 `status<error_code>` |
| 丢弃 handle | 请求取消并孤儿化子任务；运行时仍跟踪到它真正退出 |

`spawn` / `detach` 在没有活动运行时或准入被拒绝时返回错误，拒绝的任务由 API 销毁。跨线程提交使用 `RuntimeHandle`，见[运行时与调度器](/guide/runtime#关闭与外部提交)。扇出中途提交失败时，必须先取消并 join 已接纳的子任务，再离开它们借用局部状态的作用域；丢弃 handle 只请求取消，不是等待屏障。

### await 透明，执行入口扁平化

任务值如果本身是 `expected<T, E>`，join 后仍然是同一个 `expected<T, E>`；如果任务值是 `int`，join 后就是 `int`。取消是请求：子任务可以清理后返回成功，join 保留这个实际结果。

`block_on` 与 await 不同：普通 `T` 变成 `expected<T, error_code>`，`void` 变成 `status<error_code>`，已有 `expected<V, E>` 不嵌套，但要求 `E` 能由 `error_code` 构造。业务专用错误可在执行入口显式映射，见[错误处理](/guide/errors)。无效或已消费的 join handle 仍是诊断后终止的契约错误。

## 组合子

| 助手 | 结果 | 行为 |
| --- | --- | --- |
| `when_all(tasks...)` | `task<tuple<Ts...>>` | 全部运行，按参数顺序返回原始值 |
| `try_join(tasks...)` | `task<expected<tuple<Ts...>, E>>` | 首个失败取消所有兄弟，等完整屏障后返回该错误 |
| `when_any(tasks...)` | `task<variant<Ts...>>` | 第一个完成者胜出，其余取消并 join |
| `select(factories...)` | `task<variant<...>>` | 同上，但分支在各自帧内就地构造 |
| `JoinSet<T>` | 动态集合 | `spawn` / `join_next` / `cancel_all` / `shutdown` |

`void` 分支用 `std::monostate` 表示；`status<E>`（即 `expected<void, E>`）在 `try_join` 中同样映射为 `monostate`。

```cpp
auto all = co_await muxio::when_all(work("first", 1, 30ms),
                                    work("second", 2, 10ms));
std::printf("%d, %d\n", std::get<0>(all), std::get<1>(all));
```

### try_join 的要求

- 每个任务必须是 `task<expected<Ti, E>>`，且 `E` 相同。
- 父任务取消只请求兄弟取消，不会擅自把运行时错误塞进 `E` 的域。
- 失败按**完成顺序**决定：第一个失败者触发兄弟取消，但必须等所有分支退出后才返回。

### select 与不可移动的 awaiter

`select` 接收的是**延迟表达式**，每个工厂在独立分支帧里调用，因此 timer、channel、I/O 这类不可移动的 awaiter 可以就地构造，不经过拷贝或移动：

```cpp
auto raced = co_await muxio::select(
    [&] { return socket.read(buffer); },
    [&] { return muxio::sleep_for(1s); });

if (raced.index() == 1) {
    // 超时分支
}
```

工厂及其引用的对象必须活过整个 `co_await`。协程 lambda（函数体中含 `co_await` 的 lambda）返回的 task 只保存闭包指针，不会复制捕获值；将它直接作为工厂传给 `select` 时，分支帧会保活闭包，但引用捕获的外部对象仍须活到等待结束。不要先调用协程 lambda 生成 task，再让 task 超过闭包寿命；存储或传给 `when_all` 时，优先用按值接收状态的具名协程函数。

### JoinSet

```cpp
muxio::JoinSet<int> set;
for (int i = 0; i < 3; ++i) {
    auto added = set.spawn(work(i));
    if (!added) co_return muxio::fail(added.error());
}

for (;;) {
    auto next = co_await set.join_next();
    if (!next) {
        // 子任务失败或等待者被取消
        break;
    }
    if (!next->has_value()) break;          // 没有未 join 的子任务
    std::printf("value: %d\n", **next);
}
```

`join_next()` 对普通值返回 `expected<optional<T>, error_code>`；子任务自身已经是
`expected<U, E>` 时返回 `expected<optional<U>, E>`：

- `nullopt` 表示集合里没有剩余子任务。
- 错误表示子任务失败，或**等待者**被取消。
- 值表示一个成功结果。

`cancel_all()` 请求取消但保持集合打开；`shutdown()` 关闭集合、取消所有剩余子任务，等待它们真正退出，并返回 `task<void>`。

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
