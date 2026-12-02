# 编码规范

这份规范来自 `AGENTS.md`，是代码评审的硬性依据。目标不是风格洁癖，而是保证库的可预测性：**没有异常、没有隐藏分配、没有隐式线程**。

## 语言与构建

- 标准固定为 **C++23**，不降级。
- 全库 `-fno-exceptions`；**禁止** `try` / `catch` / `throw`。
- header-only；头文件放在 `include/muxio/`，使用 `#pragma once`，以 `<muxio/...>` 形式包含。
- 新增文件必须同步更新 `xmake.lua`。
- 头文件内定义使用 `inline`；单一定义变量用 `inline` / `inline thread_local`。

## 错误处理

### 系统边界

- 使用 `std::error_code`（别名 `muxio::error_code`）。
- 有值失败：`std::expected<T, error_code>`（别名 `muxio::expected`）。
- 无值成功：`muxio::status<error_code>`。
- 失败：`muxio::fail(ec)` 或 `muxio::fail(std::errc::...)`。

```cpp
muxio::task<muxio::status<muxio::error_code>> flush() {
    auto written = co_await file.write(buffer);
    if (!written) {
        co_return muxio::fail(std::move(written).error());
    }
    co_return {};
}
```

### 协程体

循环、分支、多次 join、清理逻辑：使用显式检查。没有传播宏，`task<T>` 上也没有链式成员。

```cpp
for (;;) {
    auto item = co_await queue.recv();
    if (!item) {
        if (item.error() == muxio::channel_errc::closed) break;
        co_return muxio::fail(std::move(item).error());
    }
    // ...
}
```

### 线性流水线

一次性线性流程用 `flow(...).and_then(...).run()`：

- `and_then` 要求相同的 `E`。
- `map_error` / `recover` 是仅有的错误域切换点。
- 扇出/join 形状留在协程体里。

### 返回值形状

| 场景 | 签名 |
| --- | --- |
| 不可能失败 | `task<T>` |
| 可失败 | `task<expected<T, E>>` |
| 无值成功 | `task<status<E>>` |
| `void` 成功 | `co_return {};` |

**永远不要 `co_return;`**：promise 不能同时声明 `return_void` 和 `return_value`。

## 模板与 concepts

每个模板边界都必须有 concept 约束，禁止裸 `typename` 泛型：

```cpp
// 不好
template <typename T>
auto wait(T& primitive);

// 好
template <typename T>
    requires Awaitable<typename T::Awaiter>
auto wait(T& primitive);
```

- concept 放在 `core/concepts.hpp`。
- 使用 `requires` 子句，禁止 `enable_if` / SFINAE。
- 现有概念优先：`Awaiter`、`Awaitable`、`PromiseWithWaker`、`Scheduler`、`Codec`、`SelectBranch` 等。

## 性能红线

热路径（poll、wake、schedule、timer 回调）禁止：

- `malloc` / `new`（包括隐式分配：`std::function`、`std::string` 增长、`shared_ptr` 构造）。
- 全局锁。
- 非必要系统调用。

具体要求：

| 约束 | 原因 |
| --- | --- |
| 调度节点必须是侵入式的，复用 `Runnable` | 入队不能额外分配 |
| `Waker` 保持 16 字节 POD | 复制无开销，驱动可缓存 |
| 定时器取消 O(log n)，维护 `TimerEntry::index` | 取消是常见路径 |
| 协程帧与 `TaskControl` 一次池化分配 | 避免 spawn 抖动 |
| `TaskControl` 可平凡析构 | 与帧同块回收 |
| 帧对齐到 `__STDCPP_DEFAULT_NEW_ALIGNMENT__` | MSVC 的 `max_align_t` 只有 8，但会发 16 字节访问 |
| 快路径消耗 `poll_budget_consume()` | 防止总是就绪的 `co_await` 饿死同伴 |
| `RuntimeMetrics` 每 worker 独立 cache line、单写者 | 避免全局计数争用 |
| 运行时诊断编译期开关 | 普通构建不带注册表锁 |
| 定时器读运行时时钟 | 虚拟时间才能正确推进 |

## 协程约定

- `task<T>` 惰性：`initial_suspend` 返回 `suspend_always`。
- `final_suspend` 使用对称转移，**不得**改成 `suspend_never`。
- detached 任务在完成路径上自行回收帧；**不要**在 `final_suspend` 里手动 `destroy()`。
- 根任务的 `final_suspend` 只标记完成并返回 `noop_coroutine`，由 worker 在 `resume()` 返回后做终止处理。
- `co_await task<T>` 直接得到 `T`；错误必须显式存在于值类型。
- flow 的公开成员必须是非协程转发器：成员协程会捕获 `this`，而临时 flow 对象可能先销毁。

## 阻塞工作

可能阻塞的同步调用——文件 I/O、`getaddrinfo`、压缩、CPU 内核——必须走 `spawn_blocking`，绝不能占用调度器 worker。

- `BlockingPool` 在第一次提交前配置。
- 取消只放弃等待，函数继续运行，结果由 worker 销毁。
- Runtime 销毁会排空队列并等待所有 worker；避免无界阻塞体。

## 命名与风格

| 类别 | 规则 | 示例 |
| --- | --- | --- |
| 类型 | PascalCase | `TcpStream`、`JoinSet` |
| 函数/变量 | snake_case | `block_on`、`worker_threads` |
| 成员 | 尾下划线 | `worker_count_` |
| 命名空间 | `muxio`；实现细节在 `muxio::detail` | — |

- 头文件内联实现加 `inline`。
- 不引入 `.cpp` 文件。
- 注释解释**为什么**，不重复代码在做什么。

## 变更纪律

```text
新功能 → 测试 + 示例（可选）+ 文档
修 bug → 复现测试 + 修复
性能  → 基准前后对比 + 不回归
平台  → PAL 隔离 + 后端契约测试
```

- 不破坏公开签名；需要变化时先讨论迁移路径。
- 不把 Linux 专属实现泄漏进上层 socket 类型。
- 不在普通构建中引入诊断/注册表开销。

## 反例速查

| 反例 | 正确写法 |
| --- | --- |
| `throw std::runtime_error(...)` | `co_return muxio::fail(...)` |
| `co_return;` | `co_return {};` |
| `template <typename T> void f(T)` | 加 concept 约束 |
| `std::function<void()>` 热路径回调 | 模板参数或函数指针 + `void*` |
| 定时器取消 O(n) 扫描 | 使用 `TimerEntry::index` |
| 在 worker 上 `read()` 普通文件 | `muxio::fs` 或 `spawn_blocking` |
| `std::this_thread::sleep_for` | `muxio::sleep_for` |
| 共享全局计数器放在热路径 | 每 worker 单写者 slot |
