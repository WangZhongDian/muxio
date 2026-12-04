# 运行时与调度器

`Runtime<Scheduler>` 拥有任务生命周期和事件服务；调度策略只负责队列、线程与工作分配。协程类型不感知具体策略。

```text
task<T> / Waker
       │
RuntimeContext                 稳定的、类型擦除的任务边界
       │
Runtime<Scheduler>             生命周期、配置、事件服务
       │
       ├── LocalScheduler       调用线程 FIFO + 内联 reactor
       ├── WorkStealingScheduler 每 worker 有界 deque + 无锁注入队列
       └── 自定义 Scheduler       自己的队列与执行策略
```

## 两种内置运行时

```cpp
muxio::DefaultRuntime runtime;   // Runtime<WorkStealingScheduler>
muxio::LocalRuntime local;       // Runtime<LocalScheduler>
```

| | `DefaultRuntime` | `LocalRuntime` |
| --- | --- | --- |
| 线程 | M:N 工作窃取，独立 reactor 线程 | 只有调用 `block_on` 的线程 |
| 适用 | 多核网络服务、CPU 与 I/O 混合 | 单线程事件循环、可预测的调试、嵌入 |
| 跨线程唤醒 | 原生支持 | 通过外部 MPSC/eventfd lane 支持 |

### 工作窃取

```cpp
muxio::DefaultRuntime runtime{
    muxio::WorkStealingOptions{
        .worker_threads = 4,
        .local_queue_capacity = 256,
    }
};
```

- `worker_threads = 0`（默认）取 `std::thread::hardware_concurrency()`，无法检测时回退到 1。
- **这个数量包含调用者**：调用 `block_on` 的线程是 worker 0，其余 `n - 1` 个线程由 `start()` 或首次 `block_on` 以可失败的原生线程接口创建。
- 线程在多次 `block_on` 之间保持 parked 并复用，销毁 Runtime 时才 join。
- Owner 通常按 LIFO 弹出本地任务以保持局部性；另有单个 LIFO 槽加速请求/响应式往返。
- 每 16 次调度会额外处理注入队列和最老的本地任务，避免繁忙生产者或反复 yield 的任务饿死同伴。
- 窃取按 FIFO 进行；唤醒已发布任务时只通知一个空闲 worker，而不是广播。

C++ 协程是协作式的：一个从不到达挂起点的 CPU 循环不会被抢占。需要让出时使用 `yield_now()`：

```cpp
auto yielded = co_await muxio::yield_now();
if (!yielded) co_return muxio::fail(std::move(yielded).error());
```

### 单线程

`LocalRuntime` 在调用线程上运行任务、定时器和 I/O，ready 队列是 FIFO，不创建 worker 或 reactor 线程。外部线程的唤醒与提交会走单独的 MPSC 提交/唤醒 lane，并通过运行时通知机制唤醒（POSIX 上为 eventfd），不会触碰仅 owner 可用的本地队列。

## block_on

```cpp
auto result = runtime.block_on(work()); // 单层 expected/status
```

- 根任务无效、并发调用、原生线程创建或后端启动失败均通过结果报告。
- 正常调用在**静默（quiescence）**时返回：所有被接纳的任务——包括 detached 工作——以及它们调度的清理都已完成。
- `task<int>` 得到 `expected<int, error_code>`；`task<void>` 得到 `status<error_code>`；`task<expected<T, E>>` 保留同一类型，但要求 `E` 能由 `error_code` 构造。
- 首次 `block_on` 会自动启动；`runtime.start()` 是可选的提前检查入口，返回 `status<error_code>`，失败无需依赖异常。
- Runtime 可被多次 `block_on` 复用，但**不能并发调用**，也不能在 `block_on` 活动期间销毁。
- 根任务完成不会自动取消子任务；detached 子任务不得引用已经销毁的根作用域状态。

```cpp
if (auto started = runtime.start(); !started) {
    // 可选：在创建/提交根任务前处理启动失败
    return 1;
}
auto result = runtime.block_on(work()); // 仍须检查运行期间的失败
```

首次后端故障是粘性的：Runtime 被毒化直到销毁，关闭准入，并通过正常 poll/wake 路径请求所有已注册根任务取消，包括正在等待 Event/通道的任务。定时器等待报告故障；由故障打断的 timeout 不是普通到期。就绪后端排空时仍服务描述符移除命令。达到静默后，即使根任务成功，`block_on` 也返回该故障；之后的 `start()` / `block_on` 同样报告粘性故障。

排空仍是协作式的，绝不强制销毁帧。不合作 CPU 任务、外部 awaiter 或屏蔽取消的等待可能阻止排空；完成型 I/O 的请求和缓冲区必须保留到安全退休。真实完成队列传输故障若使在途内核请求无法安全退休，仍会诊断后终止，不能把取消提交成功或关闭驱动当作已完成。OOM、内部不变量和无效/已消费的 join handle 同样保留终止策略。

::: warning 这不是通用结构化并发作用域
Muxio 的 `block_on` 会等待所有已接纳工作结束，但不会在根任务结束时撤销兄弟任务。需要“父退出即取消全部子任务”的语义时，使用 `JoinSet` 或显式取消源，见[任务与结构化并发](/guide/tasks)。
:::

## 关闭与外部提交

`Runtime::shutdown()` 停止新的外部准入，但让已接纳的工作完成，包括运行中任务在 draining 期间提交的嵌套与 detached 清理。普通 shutdown 后下一次 `block_on` 会重新打开 Runtime；粘性后端故障则必须销毁 Runtime，不会重开。

跨线程提交使用 `RuntimeHandle`：

```cpp
auto handle = runtime.handle();          // copyable, type-erased

// 在另一个线程中：
auto child = handle.spawn(work());       // expected<JoinHandle<T>, error_code>
if (!child) { /* operation_not_permitted / operation_canceled */ }

auto detached = handle.spawn_detached(background_job());   // status<error_code>
```

| 情况 | 结果 |
| --- | --- |
| 空 handle / Runtime 未激活 / 已停止 | `operation_not_permitted` |
| shutdown/draining 期间的外部提交 | `operation_canceled` |
| 正常接纳 | `JoinHandle<T>` 或 `status<error_code>{}` |

Handle 只保留共享的准入控制器，不持有调度器或事件服务，因此解引用 handle 不会延长 Runtime 的生命周期；Runtime 销毁后的调用会直接失败，不会访问已释放对象。

## 自定义调度策略

策略需要满足 `Scheduler` concept：提供 `schedule(Runnable*)`、`run(RuntimeContext&)` 和 `background_events` 布尔值。选择发生在 Runtime 创建时，运行期间不能更换。

```cpp
struct MyScheduler : muxio::LocalScheduler {
    // 覆盖 schedule / run 以获得自己的队列策略
};

muxio::Runtime<MyScheduler> runtime;
auto result = runtime.block_on(fetch());
```

如果策略提供 `wake()`，Runtime 会用它作为跨线程唤醒路径；否则回退到 reactor 的通知 lane。

## 阻塞池

`Runtime` 同时拥有 `BlockingPool`，在第一次提交前配置：

```cpp
runtime.blocking_pool().configure(
    {.max_threads = 64, .min_threads = 1, .keep_alive = std::chrono::seconds{30}});
```

阻塞函数运行在没有运行时上下文的池线程上，不能调用 `spawn`、`co_await` 或运行时服务。细节见[阻塞池](/guide/blocking)。

## 虚拟时间与可观测性

### 确定性时钟

`Runtime::set_clock` 必须在第一次 `block_on` 之前调用。`ManualClock` 让超时、重试和租约在微秒级真实时间内以固定顺序解析：

```cpp
muxio::task<muxio::status<muxio::error_code>> nap() {
    auto slept = co_await muxio::sleep_for(std::chrono::seconds{30});
    if (!slept) co_return muxio::fail(std::move(slept).error());
    co_return {};
}

muxio::ManualClock clock;
muxio::LocalRuntime runtime;
runtime.set_clock(clock);

auto result = runtime.block_on(nap());
// 立即完成：执行器在没有可运行工作时把时间推进到下一个 deadline
```

只有执行器既没有可运行任务、也没有在途 poll 时，虚拟时间才会前进。注意 `muxio::Clock::now()` 始终是真实墙钟，供基准测试和延迟测量使用；定时器与 sleep 读取的是 Runtime 安装的时钟。

### 指标

```cpp
auto metrics = runtime.metrics();   // 可在 block_on 之后、之间，甚至任务运行时调用
std::printf("tasks: %llu completed, %zu active\n",
            static_cast<unsigned long long>(metrics.tasks_completed),
            metrics.active_tasks);
```

`RuntimeMetrics` 提供聚合值与每 worker 明细（poll 次数/耗时、窃取次数、预算让出、队列深度等）。每个 worker 的计数器独占一个 cache line、单写者，热路径无争用。

慢 poll 检测：

```cpp
runtime.set_slow_poll_hook(std::chrono::milliseconds{5},
                           [](void*, const muxio::SlowPollInfo& info) noexcept {
                               // 在 worker 线程上执行，必须短小且不能阻塞
                           });
```

任务级诊断（创建位置等）需要编译期开启 `MUXIO_DIAGNOSTICS`，普通构建不会付出这部分开销。

## 线程规则速查

1. 一个 Runtime 同时只能有一次 `block_on`。
2. 不要从任务外部直接 `co_await`；外部入口是 `block_on` 或 `RuntimeHandle`。
3. 阻塞调用走 `spawn_blocking`，不要占用 worker。
4. 运行期间销毁 Runtime 是未定义行为；先让 `block_on` 返回。
5. 跨线程访问同步原语和通道是安全的；它们内部已同步。
