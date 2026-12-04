# 阻塞池

文件 I/O、`getaddrinfo`、压缩、CPU 内核、只提供同步接口的第三方库——这些调用不能直接在调度器 worker 上执行。`spawn_blocking` 把它们交给 Runtime 拥有的 `BlockingPool`。

```cpp
auto work = muxio::spawn_blocking([] {
    return compute_checksum();          // 普通同步代码
});

auto checksum = co_await std::move(work);   // expected<R, error_code>
if (!checksum) co_return muxio::fail(checksum.error());
```

- 工厂直接返回 `BlockingJoinHandle<R>`。
- `co_await` 句柄得到一层结果：普通值 → `expected<R, error_code>`。
- 可调用对象返回 `expected<U, E>` 时保留该错误域，且 `E` 必须能由 `error_code` 构造；返回 `void` 时结果是 `status<error_code>`。
- 提交失败（包括没有活动运行时、原生池线程启动失败）存入 handle，在 await 时通过同一层结果报告，不会因提交失败而终止。

## 配置

在第一次提交前配置尺寸；之后修改不会影响已经创建的 worker：

```cpp
runtime.blocking_pool().configure(
    {.max_threads = 64, .min_threads = 1,
     .keep_alive = std::chrono::seconds{30}});
```

| 字段 | 默认 | 含义 |
| --- | --- | --- |
| `max_threads` | 256 | 按需创建的上限；0 会被规整为 1 |
| `min_threads` | 0 | 常驻空闲线程数 |
| `keep_alive` | 30s | 超过常驻数后，空闲 worker 的退休时间 |

线程按需创建，空闲时按 `keep_alive` 退休；任务不会占用调度器 worker。

## 在池线程上不能做什么

阻塞函数运行在池线程上，**没有运行时上下文**：

- 不能调用 `spawn`、`detach`、`spawn_blocking`。
- 不能 `co_await`，也不能使用定时器、通道、socket 等运行时服务。
- 只是一个普通同步函数：可以加锁、可以调用系统 API、可以计算。

需要回到异步世界时，让函数返回结果，由等待它的协程继续。

## 取消的真实语义

取消等待者（或直接丢弃句柄）**只放弃等待**：

- 同步函数继续在 worker 上运行到结束。
- 结果由 worker 侧销毁，不会泄漏。
- 同步函数不会因为等待者离开而被中断。

::: danger 捕获必须按值
因为函数在等待者取消后仍会继续，任何按引用捕获的栈变量都可能已经销毁。`spawn_blocking` 的 lambda 应捕获值、`shared_ptr` 或其他生命周期明确的对象。

```cpp
// 错误：buffer 可能先于任务销毁
auto bad = muxio::spawn_blocking([&] { return compress(buffer); });

// 正确：捕获所有权
auto good = muxio::spawn_blocking([data = std::move(buffer)] {
    return compress(data);
});
```
:::

## 关闭

Runtime 销毁时：

1. 停止新提交。
2. 排空已经入队的任务。
3. 等待所有 worker 退出。

因此一个永不返回的阻塞函数会拖住 Runtime 的销毁。长生命周期程序里避免无界的阻塞体，必要时在函数内部实现超时或取消检查。

## 什么时候用

| 场景 | 建议 |
| --- | --- |
| 调用同步文件 API、目录遍历 | `spawn_blocking`；Linux io_uring / Windows IOCP 下 `muxio::fs` 已走原生完成路径 |
| DNS、`getaddrinfo` | 已由 `net::connect` / `resolve` 内部处理 |
| 压缩、哈希、图像处理 | `spawn_blocking` |
| 短暂纯 CPU 计算 | 可以 `yield_now()` 让出，但长计算应进池 |
| 需要超时的阻塞调用 | 等待者用 `timeout` 包裹；注意函数本身仍在运行 |

## 观察与排错

- 池的线程数不计入调度器 worker 数；两者独立配置。
- 如果程序在关闭时卡住，先检查是否有阻塞函数永不返回。
- 阻塞池不做工作窃取；它的目标是隔离，而不是吞吐最大化。CPU 密集型负载应控制 `max_threads`，避免与调度器线程争抢核心。
