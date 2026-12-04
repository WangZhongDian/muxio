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

1. **准入**：`spawn` 通过 TLS 找到活动 `RuntimeContext`，调用 `try_admit()`。拒绝时返回 `expected` 错误，API 销毁仍持有的任务；成功才交出 `JoinHandle`。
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

两者都归零才允许退出。这解释了为什么 `block_on` 会等待 detached 清理，也解释了为什么“根任务完成”不等于“运行时结束”。首次后端故障粘性毒化 Runtime，并从侵入式生命周期链表请求全部根任务取消；仍须等待静默，之后故障覆盖根任务成功。不会强制销毁不合作任务或仍被内核引用的帧。

执行入口与 await 不同：`block_on` 用 `ResultTraits<T>::result_type` 扁平化普通值/void/已有 expected，要求已有 `E` 可由 `error_code` 构造；`task` 和 `JoinHandle` 的 await 保持 `T`。`detach` 的准入结果是 `status<error_code>`。线程启动使用可失败的原生线程接口，不通过 `std::thread` 构造抛出异常。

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

调度器只暴露 `schedule(Runnable*)`、`run(RuntimeContext&)`、`background_events`，可选 `start() -> status<error_code>`、`wake()`、`worker_count()`、`queue_depths()`、`prepare_schedule()`。含线程的调度器应通过 `start()` 报告启动失败，不在构造函数中创建 OS 线程。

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
| 虚拟时间只在空闲时前进 | `advance_virtual_time` 的 idle 谓词 + 定时器回调互斥 |

这些不变量比具体数据结构更重要：修改实现时先确认它们仍然成立。

## 内存不足（OOM）策略

Muxio 的公开失败通道是 `expected`/`status`，但**内存不足不是可恢复错误**：

- 构建固定为 `-fno-exceptions`，`new`/`std::vector::push_back`/`std::make_shared` 失败会直接终止进程。
- 协程帧与 `TaskControl` 经 `FramePool` 分配；池化块耗尽后回退到 `operator new`，失败同样终止。
- 若干边界（channel factory、`CancellationSource::child()`、`SignalHub` 首次创建、Unix 地址字符串）声明为 `noexcept`，这是有意的进程级 OOM 策略，不是“所有失败都走 `expected`”的承诺。
- `fail(E)` / `fail_as<E>()` 也声明为 `noexcept`；自定义错误类型必须保证 `E(error_code)`/移动构造不抛异常，否则同样终止。

需要在 OOM 下优雅降级的宿主应在外层预留内存或使用自定义分配器；库内不提供 `bad_alloc` 返回值。

## 性能边界的已知限制

- `FramePool` 每线程每个 size class 最多缓存 128 块，并且总缓存上限为 8 MiB；超过上限的块立即归还系统分配器。高 worker 数时每线程仍保有独立缓存，总驻留内存随 worker 数线性增长。
- `FramePool` 只保证默认 new 对齐（`__STDCPP_DEFAULT_NEW_ALIGNMENT__`）。超过该对齐的协程帧需要 aligned-new/delete 支持；当前版本不池化这类帧，用户代码应避免在协程帧中放 over-aligned 局部对象。
- `TimerQueue::push()` 的 `noexcept` 只描述“不抛异常”：堆 vector 扩容失败仍会按 OOM 策略终止。稳态容量足够时插入/删除才是无分配的。
- `MpscQueue::pop()` 在多消费者下使用自旋；`completion` 的 `await_resume()` 用 `this_thread::yield()` 等待外部完成源。两者都假设生产者在有限时间内推进，不应把外部完成源永远挂起。
- `BlockingPool` 的 worker 是 detach 线程，生命周期由 `live_` 计数和 `shutdown()` 的等待保证：`shutdown()` 在 `live_ == 0` 前不会返回，因此池对象不会先于 worker 消失。自定义分配器或长生命周期宿主应显式调用 `Runtime::blocking_pool().shutdown()`（Runtime 析构也会做）。
