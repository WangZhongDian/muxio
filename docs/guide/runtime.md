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
- 每个 16 次选择周期分别为外部队列、注入队列和最老的本地任务保留优先服务机会。外部事件和本地任务同时繁忙时，预算让出任务也不会一直排在它们之后；这不是墙钟延迟保证，生产者未完成链接仍可能使一次探测落空。
- 窃取按 FIFO 进行；共享任务发布只通知一个 worker，而不是广播。已运行 owner 的私有 LIFO 槽不唤醒无法消费它的同伴。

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

只有执行器既没有可运行任务、也没有在途 poll 时，虚拟时间才会前进。自定义 `ClockSource` 安装后必须保持 `virtual_time()` 模式稳定；真实时间 session 不更新只用于虚拟时间推进的在途 poll 计数。注意 `muxio::Clock::now()` 始终是真实墙钟，供基准测试和延迟测量使用；定时器与 sleep 读取的是 Runtime 安装的时钟。

### 指标

```cpp
auto metrics = runtime.metrics();   // 可在 block_on 之后、之间，甚至任务运行时调用
std::printf("tasks: %llu completed, %zu active\n",
            static_cast<unsigned long long>(metrics.tasks_completed),
            metrics.active_tasks);
```

默认 `MUXIO_DIAGNOSTICS=0`。只有显式设为 `1` 才编译任务注册表、poll 计时、
slow-poll 回调和每 worker 诊断计数；关闭时不存在诊断锁、诊断计数槽、读钟或
运行时开关检查。`metrics().diagnostics_enabled` 用来区分“未采集”和真实零值。
关闭后诊断字段为零、workers 为空；active_tasks / ready_runnables 是执行器正确性
所必需的已有计数，队列深度只在调用 metrics() 时读取，不受此开关影响。

开启：`xmake f --diagnostics=y`，或给**所有包含 Muxio 的编译单元**一致定义
`-DMUXIO_DIAGNOSTICS=1`（含使用 Muxio 的静态库）。此宏改变类型布局，不能混用。
生产构建用 `xmake f --diagnostics=n`。诊断构建会改变时序，不用于性能验收。

开启后 `RuntimeMetrics` 提供聚合值与每 worker 明细（poll 次数/耗时、窃取次数、
预算让出、队列深度等）；计数槽仍为每 worker 单写者，不增加共享热计数器。

慢 poll 检测：

```cpp
runtime.set_slow_poll_hook(std::chrono::milliseconds{5},
                           [](void*, const muxio::SlowPollInfo& info) noexcept {
                               // 在 worker 线程上执行，必须短小且不能阻塞
                           });
```

慢 poll 的 `info.task` 是 **poll 入口时复制**的任务身份、标签和上次 await 位置；
不是栈回溯，也不保证指向本次慢操作。任务可能在本次 poll 中自销毁，回调不访问
已销毁的 frame。回调里不要同步日志；需要输出时交给消费端的非阻塞队列。

### 消费端按需查询

```cpp
auto child = muxio::spawn(muxio::diagnostics::annotate(work(), "http.connection", 42));
// 检查 child 的准入结果；标签不会创建 wrapper coroutine 或额外挂起。
auto tasks = runtime.diagnostic_tasks();       // 只含该 runtime 的独立调度根任务
auto count = runtime.diagnostic_task_count();  // 不构造 vector
// muxio::diagnostics::live_tasks() / live_task_count() 仍提供进程全局视图
```

快照拥有标签副本（最多 47 字节，截断后 NUL 结尾）和 correlation_id，可安全在
任务退出后格式化/导出。快照包含创建位置、当前嵌套 await 位置、last_worker、
polls、polling 和 runtime_id；不是每个嵌套协程一个独立任务。
可从外部线程按需拉取，不需要插入检查点、启动采样线程或增加生产轮询。
Runtime 必须活到查询完成。各次指标/任务快照不是跨组件原子事务。

`wait_kind_name()` 返回稳定文本；`resource` 的含义取决于 wait_kind：

| wait_kind | resource |
| --- | --- |
| read/write/accept/connect/readiness | native socket/descriptor，覆盖 readiness 和完成式后端 |
| timer | runtime 时钟域中的绝对 deadline（ns） |
| join | 被等待的根任务 ID |
| blocking | blocking job 状态的 opaque identity |
| synchronization / channel | 同步原语 / channel 状态的 opaque identity |
| file_open/read/write/sync | native file handle（open 时可能是平台 sentinel） |

这些身份不能解引用；fd 可以复用，必须同时关联任务 ID。`none` 不代表任务就绪，
只表示自定义或未标注 await，查看 awaited；`polling` 也不是精确的 runnable 状态。
IOCP/io_uring 标注完成请求等待，但 `pending_readiness_io` 仍**只统计 epoll/kqueue**，
不能用它当作跨后端 pending-I/O 总量。blocking fallback 的文件/DNS 等待显示 blocking。

## 线程规则速查

1. 一个 Runtime 同时只能有一次 `block_on`。
2. 不要从任务外部直接 `co_await`；外部入口是 `block_on` 或 `RuntimeHandle`。
3. 阻塞调用走 `spawn_blocking`，不要占用 worker。
4. 运行期间销毁 Runtime 是未定义行为；先让 `block_on` 返回。
5. 跨线程访问同步原语和通道是安全的；它们内部已同步。
