# 任务生命周期与热路径

这一页面向修改协程、调度器或取消逻辑的贡献者。它描述的是**当前实现的契约**，不是抽象概念；改动前请确认这些顺序仍然成立。

## 帧布局：一次池化分配

根任务的协程帧和控制块在同一个池化块里：

```text
┌──────────────────────────────┬─────────────────────────────┐
│ TaskControl（对齐后的前缀）   │ coroutine frame             │
└──────────────────────────────┴─────────────────────────────┘
^ FramePool::allocate(control_prefix + frame_size)
                               ^ operator new 返回给编译器的地址
```

```cpp
static constexpr std::size_t frame_alignment =
#if defined(__STDCPP_DEFAULT_NEW_ALIGNMENT__)
    __STDCPP_DEFAULT_NEW_ALIGNMENT__;
#else
    alignof(std::max_align_t);
#endif

static constexpr std::size_t control_prefix =
    (sizeof(TaskControl) + frame_alignment - 1) & ~(frame_alignment - 1);
```

- 必须对齐到 `__STDCPP_DEFAULT_NEW_ALIGNMENT__`（MSVC/GCC 上是 16），**不能**只用 `alignof(std::max_align_t)`：MSVC 把它定义为 8，但会生成 16 字节对齐的帧访问。
- `operator new` 把控制块放在帧前；`operator delete` 用同一个 `frame_size` 反推块起点。
- 只有根任务在 `bind()` 时 placement-new `TaskControl`。嵌套任务帧保留同样的前缀空间，但复用父任务的控制块（`control_ = &parent.promise().control()`）。
- `TaskControl` 必须保持**可平凡析构**：它与帧同块释放，不能拥有需要析构的成员。

## FramePool

`detail::FramePool` 是线程本地的尺寸类缓存：

| 参数 | 值 |
| --- | --- |
| 最小类 | 128 B |
| 最大类 | 8192 B |
| 步长 | 128 B |
| 类数量 | 64 |
| 每类缓存上限 | 1024 块 |

- 超过 8192 B 直接走 `::operator new(size, std::nothrow)`。
- 稳态 spawn/finish 不触碰系统分配器；缓存满时归还堆。
- `release_thread_cache()` 用于堆快照对比，把当前线程缓存还给分配器。
- 分配失败走带诊断的致命 OOM 策略；库不使用异常。

## TaskControl 状态机

`TaskControl` 继承 `Runnable` 和 `CancellationState`，用 7 个状态位协调调度、取消和回收：

每个独立调度的根任务还内嵌一个 Runtime 故障取消节点：首次发布时挂入侵入式列表，完成前移除。
列表仅在根任务发布/完成和首次后端故障广播时取得生命周期锁；普通 poll、wake 和嵌套协程转移不查询列表。
故障遍历只发布取消调度，不在持锁期间执行取消回调或用户代码。诊断注册表仍仅在 `MUXIO_DIAGNOSTICS` 构建中启用。

| 位 | 含义 |
| --- | --- |
| `scheduled_bit` | 已发布到队列，或正在队列中 |
| `running_bit` | 正在某个 worker 上执行 |
| `cancelling_bit` | 取消投递进行中 |
| `orphaned_bit` | 拥有者已放弃，完成时自行回收 |
| `reclaiming_bit` | 拥有者取得独占回收权 |
| `completed_bit` | 结果已发布 |
| `resume_bit` | 执行期间收到“再 poll 一次”的请求 |

关键转移：

```text
schedule()   : 0 -> scheduled（winning publish）
execute()    : scheduled|running -> running -> 0
wake 运行中  : 置 resume_bit，不入队；execute 结束时再调度
finish       : 置 completed，清 running/scheduled，通知完成回调
release_owner: completed -> reclaiming（自己回收）
             : 否则 -> orphaned + cancel（worker 完成后回收）
```

`execute()` 在 `resume()` 返回后由 worker 处理 `resume_bit`：如果协程仍可运行，重新入队；否则检查 `root_done` 并进入完成路径。

## 取消节点

`CancellationState` 是控制块内的任务局部状态：

- `terminal`：粘性取消请求。
- `mask_depth`：`cancellation_shield` 的嵌套深度。
- `head`：侵入式 `CancellationNode` 链表。
- `lock_`：`atomic_flag` 自旋锁，只在注册/取消/完成时竞争，wake/poll 不碰。

`CancellationNode` 内嵌在等待者的 awaiter 里：

```cpp
struct CancellationNode {
    CancellationNode* next;
    void (*fn)(CancellationNode*) noexcept;
    void* ctx;
    CancellationState* owner;
    bool active;
    std::atomic<bool> in_callback;
};
```

`arm()` 在持有锁时把节点挂到根取消状态；`disarm()` 返回 false 表示取消已经摘走节点，**不能再访问 awaiter**。这条规则是帧回收安全的核心。

## 协作预算

一个任务的某次 poll 最多执行 128 个“立即就绪”的 `co_await`（`cooperative_poll_budget`）：

```cpp
if (!detail::poll_budget_consume()) {
    // 保留已经拿到的资源，设置 fair_，唤醒自己并挂起
}
```

为什么需要它：无竞争 mutex、队列里已有消息的 channel、已取消的令牌都会同步完成。如果任务在循环里不断命中这些快路径，它可以永远不回到调度器，饿死同 worker 的其它任务。

预算耗尽时：

1. 等待者**保留**已经获取的锁/许可/消息。
2. 设置 `Runnable::fair_`。
3. 唤醒任务并挂起。
4. 下一次调度走注入队列，而不是 worker 的 LIFO 槽，让更老的任务先跑。

新增快路径 awaitable 时必须调用 `poll_budget_consume()`，否则会把一个理论上的公平性缺陷带进新 API。

## Waker

```cpp
struct Waker {
    void* ctx_;
    void (*wake_fn_)(void*) noexcept;
};
static_assert(sizeof(Waker) == 2 * sizeof(void*));
```

- 16 字节、trivially copyable、无分配。
- `wake()` 可以重复调用；调度器每次 poll 重新检查状态，因此不需要“一次性”保证。
- 定时器、I/O 注册和通道等待队列都直接存 `Waker`，不存 `std::function`。
- 增加字段会破坏驱动与等待队列的内存布局，属于禁止改动。

## 定时器

`TimerEntry` 内嵌在等待者的帧里：

```cpp
struct TimerEntry {
    std::uint64_t deadline_ns;
    std::size_t index;   // 在堆中的位置，npos 表示未入堆
    Waker waker;
};
```

`TimerQueue` 是索引二叉最小堆：

- `push` 在尾部上浮。
- `remove` 用尾部元素填补并双向调整，O(log n)。
- `pop_expired(now)` 弹出所有到期项。
- 时间比较使用 Runtime 安装的时钟，不是静态 `Clock`。

取消定时器必须走 `remove`，不能把节点留在堆里等它自然到期；否则帧可能在到期前被回收。

## 事件循环与命令提交

`EventLoop` 的约束：

- 是定时器堆和 I/O 驱动的**唯一所有者**。
- 命令节点嵌入在 `IoRegistration` 等对象中，提交不分配。
- epoll 的就绪注册在整个描述符生命周期内有效；删除是唯一会等待命令确认的操作。
- `ReactorScope` 标记当前线程是否就是 reactor：reactor 内直接调用驱动；外部线程走命令队列 + eventfd。
- Local 没有 reactor 线程，`poll_inline` / `wait_inline` 由调度循环调用；取消发生时可以直接驱动完成。

`process_commands()` 在每次 poll 前后各执行一次，保证“提交后立刻 poll”也能看到命令。

## 完成与静默

`finish_completed()` 的顺序是安全性的核心：

1. 取锁，执行 `finish_task()`（登记完成、清理等待者）。
2. 置 `completed_bit`。
3. 调用完成回调（会唤醒 join 的父任务）。
4. 计算是否需要自行回收（detached 或 orphaned）。
5. 清 `running_bit` / `scheduled_bit`。
6. **解锁之后**才回收帧。

因此父任务被唤醒后即使立刻 `reclaim_root()`，也必须等 worker 释放锁；worker 在解锁后不再访问控制块或帧。

静默由两个计数共同决定：

- `active_tasks_`：根任务的生命周期。
- `pending_runnables_`：已发布但尚未执行完的节点。

`finish_admission()` 会在准入完成后主动唤醒一次，避免 worker 在“任务已计数但尚未入队”的窗口里观察到错误的静默。

## JoinHandle 的所有权协议

```cpp
bool release_owner() noexcept {
    lock();
    if (completed()) {
        state |= reclaiming_bit;
        unlock();
        return true;          // 调用者可以 destroy()
    }
    state |= orphaned_bit;
    cancel();                 // 在锁内发布取消
    unlock();
    return false;             // 完成路径负责回收
}
```

- 返回 `true`：调用者独占，直接 `root.destroy()`。
- 返回 `false`：控制权交给 worker；调用者**立即**放弃所有访问。
- `cancel()` 只是置位并通过取消节点回调唤醒等待点，不会强制恢复任意代码。
- 不存在强制拆帧路径；取消必须协作完成，join 只等待实际退出并返回任务值。

## Detached 任务

`detach()` 设置 `detached = true`，并放弃 handle。任务完成后 `finish_completed()` 在 `detached || orphaned` 时自行 `reclaim_root()`。因此：

- 不要手动 `destroy()` detached 帧。
- detached 任务不得引用已经离开作用域的根作用域状态；运行时只保证它被执行完，不保证它需要的对象还活着。

## Flow 的融合

flow 的 stage 是类型化的值，追加 stage 不创建协程帧；`run()` 只创建一个执行器帧。异步回调在被调用时才创建自己的任务帧。

这也是为什么 flow 适合“一次性线性管道”，而不适合每包一次的热路径：每节点有类型擦除/转发开销，`muxio_bench_chain` 会给出当前数字。

## 修改前检查

- 新等待点是否注册了取消节点，并在析构时 `disarm()`？
- 快路径是否消耗预算，并在耗尽时保留资源、设置 `fair_`、唤醒后挂起？
- 新字段是否破坏了 `Waker` 的 16 字节或 `TaskControl` 的平凡析构？
- 新状态位是否与完成/回收路径的锁顺序一致？
- 在 Local 的 inline reactor 与后台 reactor 两种模式下都验证过吗？
- ASan/UBSan 与 `xmake test -g sanitize` 是否通过？
