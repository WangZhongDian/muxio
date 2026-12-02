# 架构总览

Muxio 的核心取舍是：**把“任务的生命周期”与“任务怎么被调度”分开**。协程类型只认识一个类型擦除的运行时边界；调度策略、I/O 后端和平台差异都在边界之下。

## 分层

```text
┌────────────────────────────────────────────────────────────┐
│ 协程类型        task<T> · flow · when_all/select · JoinSet  │
├────────────────────────────────────────────────────────────┤
│ 运行时边界      RuntimeContext（TLS）· RuntimeHandle         │
├────────────────────────────────────────────────────────────┤
│ 运行时          Runtime<Scheduler> · EventLoop · BlockingPool │
├────────────────────────────────────────────────────────────┤
│ 调度策略        LocalScheduler · WorkStealingScheduler       │
├────────────────────────────────────────────────────────────┤
│ 服务            sync · channel · fs · signal · process       │
├────────────────────────────────────────────────────────────┤
│ I/O 驱动        epoll · io_uring · kqueue · IOCP             │
├────────────────────────────────────────────────────────────┤
│ 平台抽象        pal/posix · pal/win32                        │
└────────────────────────────────────────────────────────────┘
```

关键点：

- `task<T>` 的 promise 不出现 `Scheduler` 类型参数，也不认识 `TcpStream` 的后端类型。
- `RuntimeContext` 提供 `enqueue`、定时器、阻塞池、时钟和指标；它通过函数指针绑定具体策略。
- `Runtime<S>` 拥有调度器、事件循环、上下文和阻塞池，销毁顺序固定：先停阻塞池，再停事件循环，最后关闭上下文。

## 一次任务的生命周期

以 `spawn(child_task())` 为例：

1. **准入**：`spawn` 通过 TLS 找到活动 `RuntimeContext`，调用 `try_admit()`。被拒绝时任务由调用方销毁。
2. **绑定**：`task::release()` 取得帧；`promise.bind()` 在帧前部的池化块里构造 `TaskControl`，设置 runtime、root handle、跟踪标志和诊断信息。
3. **发布**：`schedule()` 设置 `scheduled_bit` 并把 `Runnable*`（即 `TaskControl`）交给调度器。节点本身就在控制块里，没有额外分配。
4. **执行**：worker 弹出节点，`TaskControl::execute()` 把 `scheduled_bit` 转成 `running_bit`，重置协作预算，建立 `PollBudgetScope`，然后 `resume()` 根协程。
5. **挂起**：等待点从 promise 取 `Waker`（`{ctx, fn}` 两个指针），注册到定时器、I/O 或通道等待队列，然后返回 `true` 挂起。
6. **唤醒**：驱动调用 `waker.wake()`，最终进入 `TaskControl::schedule()`。若任务已在运行，只记录一次“后续 poll”请求；否则入队。
7. **完成**：根协程 `final_suspend` 标记 `root_done` 并返回 `noop_coroutine`。worker 在 `resume()` 返回后执行 `finish_completed()`：通知完成回调、清除运行位、按需自行回收。
8. **回收**：拥有者（`JoinHandle` / `block_on`）通过 `release_owner()` 取得独占回收权，或孤儿化后由完成路径回收。

`JoinHandle` 的完成回调与取消回调都在 `TaskControl` 内注册，因此 await handle、取消、超时和 `JoinSet` 共享同一套顺序协议。

## 运行时边界

### 为什么需要 `RuntimeContext`

协程帧不能每次唤醒都去查“当前 Runtime 是哪个”。Muxio 用 thread-local 指针在 worker 上建立作用域，任务内部通过它获得：

- 调度入口 `enqueue`
- 定时器与 I/O 事件循环
- 阻塞池
- 时钟
- 指标与诊断

外部线程没有这个 TLS，因此只能通过 `RuntimeHandle` 提交。Handle 只持有共享的准入控制器，不持有调度器或事件循环，避免悬垂引用。

### 静默（quiescence）

`block_on` 在“没有活动任务、没有待执行 runnable”时返回。计数分两层：

- `active_tasks_`：已接纳、尚未完成的任务数（含 detached）。
- `pending_runnables_`：已入队、尚未执行完的节点数。

两者都归零才允许退出。这解释了为什么 `block_on` 会等待 detached 清理，也解释了为什么“根任务完成”不等于“运行时结束”。

## 调度策略

### LocalScheduler

- 单线程、FIFO owner 队列。
- `background_events = false`：事件循环由 `block_on` 线程内联驱动（`poll_inline` / `wait_inline`），没有 reactor 线程。
- 外部线程的节点进入 `RuntimeContext` 的 MPSC lane，通过 eventfd 唤醒。
- 适合调试、嵌入和确定性测试。

### WorkStealingScheduler

- 每 worker 一个固定容量 Chase-Lev deque。
- 一个无锁全局注入队列。
- Owner 通常 LIFO，保持缓存局部性；单个 LIFO 槽加速 ping-pong。
- 每 16 次调度服务注入队列和最老本地任务，保证公平。
- 窃取 FIFO；唤醒只通知一个空闲 worker。
- `background_events = true`：独立 reactor 线程处理定时器与 I/O。

调度器只暴露 `schedule(Runnable*)`、`run(RuntimeContext&)`、`background_events`，可选 `wake()`、`worker_count()`、`queue_depths()`、`prepare_schedule()`。这是 `Scheduler` concept 的全部契约。

## 事件循环与定时器

`EventLoop` 是定时器和 I/O 驱动的唯一所有者：

- 定时器是分片的索引二叉堆；`TimerEntry` 内嵌在等待者的协程帧里，`index` 让删除保持 O(log n)。
- 定时器读取 Runtime 安装的 `ClockSource`，因此 `ManualClock` 可以驱动虚拟时间。
- 命令提交通过无锁、无分配的 MPSC 节点完成；节点嵌入在 I/O 注册对象里，reactor 不会引用临时对象。
- epoll/kqueue 的描述符注册是持久的；io_uring/IOCP 每个操作一个请求。

Local 模式下，reactor 的职责被拆成 `poll_inline` 与 `wait_inline`，由调度循环直接调用；后台模式下则是独立线程。

## I/O 子系统

```text
TcpStream / UdpSocket / UnixStream
        │  统一签名，不出现驱动类型
   io::detail 提交层
        │
 epoll | io_uring | kqueue | IOCP
        │
      pal/posix | pal/win32
```

- 就绪后端：一次注册，读写兴趣常驻；操作前先试非阻塞 syscall，`EAGAIN` 才挂起。
- 完成后端：每个操作提交 SQE/overlapped，等待 CQE/完成端口事件。
- 取消必须等内核完成或安全摘除请求后，才允许帧回收。
- `BufReader` / `Framed` 是装饰器，不改变 stream 的所有权模型。

## 服务层

- `sync`：等待队列 + 取消节点；fast path 消耗协作预算。
- `channel`：有界/无界/广播/观察者，全部取消感知。
- `BlockingPool`：独立线程池，与调度器隔离；取消只放弃等待。
- `fs` / `signal` / `process`：平台原语在 `pal/`，上层只选择完成路径或阻塞回退。

## 取消架构

取消状态属于 `TaskControl`（`CancellationState`）：

- `terminal` 是粘性请求。
- `mask_depth` 支持 `cancellation_shield`。
- 等待点通过 `CancellationNode` 注册回调；取消时回调回滚操作并唤醒。
- join / timeout / select 都是“请求取消 + 等待实际退出”的屏障。

这保证了帧回收与取消回调之间的顺序：控制块在帧析构后才释放，取消回调不会访问已销毁的 awaiter。

## 可观测性与虚拟时间

- `RuntimeMetrics` 每 worker 一个 cache line，单写者；聚合在读取时完成。
- 慢 poll 钩子在 worker 上执行，必须短小。
- `MUXIO_DIAGNOSTICS` 在编译期嵌入任务创建/等待位置，普通构建没有注册表锁。
- 虚拟时间只在“无 runnable、无在途 poll”时推进，保证模拟顺序确定。

## 关键不变量

| 不变量 | 保护对象 |
| --- | --- |
| 同一任务不会同时有两个 queue 节点 | `TaskControl` 状态位 |
| 完成通知在 worker 最后一次访问控制块之前发布 | `finish_completed` 的解锁顺序 |
| 取消回调不会在帧回收后运行 | `reclaim_root` 等待同步 fence |
| `Waker` 可重复调用且幂等 | 调度器每次 poll 重新检查状态 |
| 定时器删除 O(log n) | `TimerEntry::index` |
| detached 任务自行回收 | 完成路径的 orphan/detached 分支 |
| 外部线程只走 MPSC lane | Local 队列 owner-only |
| 虚拟时间只在空闲时前进 | `wait_inline` 的门控 |

这些不变量比具体数据结构更重要：修改实现时先确认它们仍然成立。
