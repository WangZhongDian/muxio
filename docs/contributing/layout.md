# 代码结构与模块职责

## 目录

```text
include/muxio/
  core/       error, clock, waker, Runnable, concepts, budget, config
  detail/     thread-local coroutine frame / TaskControl pool
  runtime/    RuntimeContext, execution context, EventLoop, BlockingPool,
              metrics, diagnostics
  sched/      LocalScheduler, WorkStealingScheduler, queues, timers
  coro/       task, flow, combinators, JoinSet
  api/        Runtime, block_on, spawn, spawn_blocking, timers, timeout, Interval
  channel/    oneshot, bounded/unbounded mpsc, watch, broadcast
  io/         TCP/UDP/Unix, iovec, codecs, buffered streams, fd,
              epoll/uring/kqueue/IOCP backends
  fs.hpp      async file I/O
  signal.hpp  signal streams
  process.hpp pidfd process management (Linux)
  pal/        POSIX / Win32 socket and file ownership
test/         scheduler, coroutines, combinator, channels, sync, blocking,
              networking, DNS, codecs, fs, signal, process, io_uring,
              kqueue harness, lifecycle, TCP, budget, metrics, virtual time
bench/        poll, chain, memory, scheduler, timer, sync, channel, I/O, TCP
examples/     one feature per runnable program
docs/         this VitePress site
```

## 模块职责

| 模块 | 职责 | 不应该知道 |
| --- | --- | --- |
| `core` | 值类型与契约：`Waker`、`Runnable`、错误、时钟、concepts、预算 | 调度器实现、I/O |
| `detail` | 帧池与尺寸类分配 | 业务语义 |
| `runtime` | 运行时上下文、事件循环、阻塞池、指标 | 具体 socket 类型 |
| `sched` | 队列、窃取、定时器堆 | 协程 promise 类型 |
| `coro` | `task`、flow、组合子、`JoinSet` | 平台与后端 |
| `api` | 面向用户的入口与便利类型 | 后端细节 |
| `channel` | 值传递与背压 | 调度策略 |
| `io/net` | 地址、socket、DNS、编解码 | 具体驱动类型 |
| `io/backend` | 就绪/完成模型、请求生命周期 | 上层业务 |
| `pal` | 描述符所有权、平台调用、选项翻译 | 异步语义 |
| 顶层 `fs/signal/process` | 组合平台原语与运行时服务 | 线程调度细节 |

## 依赖方向

```text
core ──► sched ──► runtime ──► coro ──► api
  │         │          │          │
  └─────────┴──────────┴──────────┴──► channel / sync / io / fs / signal / process
```

规则：

- `coro/task.hpp` 不包含任何 `io/` 或具体调度器头文件。
- `io/net/*.hpp` 只包含 `io/backend/driver.hpp`（选择器），不直接命名 `EpollDriver` 等类型。
- `pal/` 之上不出现 `#ifdef _WIN32` 的平台细节；平台差异止于 `pal/` 与后端。
- 服务层（channel/sync）可以依赖 `runtime/context.hpp`，但不依赖具体调度器。

## 新增东西放哪里

| 你想加 | 位置 | 同时需要 |
| --- | --- | --- |
| 新的 awaitable | `coro/` 或对应服务头 | concept 约束 + 取消注册 + 测试 |
| 组合子 | `coro/combinator.hpp` | `test/combinators.cpp` |
| 通道类型 | `channel/` + `channel/error.hpp` | `test/channel_matrix.cpp` 与工厂声明 |
| 同步原语 | `sync/` | `test/sync_concurrency.cpp` 的 case 表 |
| socket 选项 | `io/net/socket_options.hpp` + `pal/` | 跨平台测试 |
| I/O 后端 | `io/backend/<name>/` | 选择器、`pal` 接口、契约测试 |
| 平台移植 | `pal/<platform>/` | `driver.hpp` 选择、远程构建 |
| 文件操作 | `fs.hpp` + `pal/*/fs.hpp` | native 与 fallback 两条路径 |
| 示例 | `examples/` | `examples/xmake.lua` 与 README 索引 |
| 文档 | `docs/guide` 或 `docs/contributing` | `.vitepress/config.mts` 侧边栏 |

## 头文件包含约定

- 公开 API 统一由 `<muxio/muxio.hpp>` 聚合；平台相关部分在聚合头里用平台宏保护。
- 内部头文件只包含自己直接使用的内容，不依赖聚合头的传递包含。
- 新平台宏放在 `io/backend/driver.hpp` 的选择链里，不要在业务头里散落判断。
- 需要诊断时使用 `MUXIO_DIAGNOSTICS` 编译期开关，不要引入运行时全局注册表。

## 测试地图

| 测试文件 | 覆盖 |
| --- | --- |
| `scheduler.cpp` / `coro_runtime.cpp` | 调度、挂起/恢复、根任务生命周期 |
| `task_chain.cpp` / `flow_fusion.cpp` | 错误链、flow 节点融合 |
| `combinators.cpp` / `join_set.cpp` | `when_all`/`try_join`/`when_any`/`select`/`JoinSet` |
| `cancellation_token.cpp` | 令牌层级与唤醒 |
| `sync_concurrency.cpp` | 同步原语 × Local/1/4 worker，含取消竞态 |
| `channel*.cpp` | 五类通道的关闭、背压、取消、跨线程 |
| `blocking_pool.cpp` | 并行度、keep-alive、被放弃的等待 |
| `net_stack.cpp` / `async_dns.cpp` / `codecs.cpp` | 多族网络、解析、帧 |
| `tcp_io.cpp` | TCP 生命周期与数据路径 |
| `io_uring.cpp` | 批处理、link timeout、异步取消、完成顺序 |
| `fs.cpp` / `signal.cpp` / `process.cpp` | 系统服务 |
| `event_lifecycle.cpp` / `runtime_handle.cpp` | 关闭、外部提交、句柄失效 |
| `budget.cpp` / `metrics.cpp` / `virtual_time.cpp` / `diagnostics.cpp` | 预算、指标、虚拟时间、诊断 |

新增行为的测试应放进对应文件；跨调度器行为（Local/1/4 worker）优先复用 `sync_concurrency.cpp` 与 `channel*.cpp` 的参数化 case 表。

## 示例地图

| 示例 | 主题 |
| --- | --- |
| `example_task_basics` | `block_on`、`expected`、错误传播 |
| `example_runtime_and_scheduler` | Local/WorkStealing、运行时复用 |
| `example_timers_and_yield` | sleep、yield |
| `example_spawn_join_detach` | 任务所有权 |
| `example_cancellation_and_timeout` | 取消、shield、timeout |
| `example_runtime_handle` | 外部线程提交 |
| `example_sync_primitives` | Mutex/Semaphore/RwLock/Event |
| `example_once_and_lazy` | OnceFlag/Lazy |
| `example_*_channel` | oneshot/mpsc |
| `example_async_chain` | flow |
| `example_structured_concurrency` | 组合子、JoinSet、令牌 |
| `example_network_stack` | 阻塞池、UDP、Unix、DNS、编解码 |
| `example_tcp_echo` / `example_echo_chain` / `example_udp_echo` | 可移植网络服务 |
| `example_async_fs` | 并发文件 I/O + 心跳 |
| `example_custom_awaitable` | 自定义 awaiter |
| `example_custom_scheduler` | 自定义策略 |

示例回答“怎么用”，测试回答“是否仍然正确”。两者的职责不要混。
