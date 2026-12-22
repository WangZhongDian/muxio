# I/O 后端与平台移植

Muxio 的 socket 上层签名不出现任何后端类型。选择发生在编译期，由 `io/backend/driver.hpp` 完成。

## 选择链

```cpp
#if defined(MUXIO_IO_BACKEND_KQUEUE)
#  define MUXIO_IO_REGISTRATIONS 1
#  include <muxio/io/backend/kqueue/driver.hpp>
#elif defined(__linux__)
#  if defined(MUXIO_IO_BACKEND_URING)
#    define MUXIO_IO_URING 1
#    include <muxio/io/backend/uring/driver.hpp>
#  else
#    define MUXIO_IO_REGISTRATIONS 1
#    include <muxio/io/backend/epoll/driver.hpp>
#  endif
#elif defined(__APPLE__) || ... 
#  define MUXIO_IO_REGISTRATIONS 1
#  include <muxio/io/backend/kqueue/driver.hpp>
#elif defined(_WIN32)
#  include <muxio/io/backend/iocp/driver.hpp>
#else
#  error "Muxio has no I/O driver for this platform"
#endif
```

相关宏：

| 宏 | 含义 |
| --- | --- |
| `MUXIO_HAS_IO_DRIVER` | 该平台有驱动 |
| `MUXIO_IO_REGISTRATIONS` | 使用持久注册（epoll/kqueue） |
| `MUXIO_IO_COMMANDS` | 注册变更需要命令队列 + 确认 |
| `MUXIO_IO_EPOLL` / `MUXIO_IO_KQUEUE` / `MUXIO_IO_URING` / `MUXIO_IO_IOCP` | 具体后端 |

`MUXIO_IO_BACKEND_URING` 由用户显式定义（xmake 的 `--io_driver=uring` 自动加）。不要在业务头里判断后端；只允许 `driver.hpp` 与 `pal/` 知道。

## 两种完成模型

### 就绪（epoll / kqueue）

```text
描述符生命周期开始
  └─ add(registration, fd)      // 一次，读写兴趣常驻
       ├─ read 等待: 先非阻塞 read()
       │    ├─ 成功 -> 立即返回
       │    └─ EAGAIN -> 存 read_waker，arm
       └─ write 等待: 同理
就绪事件 -> 唤醒对应方向的 waker -> 协程重试 syscall
   └─ 再次 EAGAIN -> 重新 arm 并挂起，不能把 would-block 作为操作结果返回
描述符关闭 -> remove(registration)
```

`IoRegistration` 内嵌在 socket 的共享状态里，不在每个操作的协程帧里：

- `read_waker` / `write_waker` 两个槽，读写独立，支持全双工。
- `arm()` 返回 `IoArm`：
  - `suspended`：已挂起，等待就绪。
  - `retry`：就绪已锁存，调用者应直接重试 syscall，不要挂起。
  - `busy`：同一方向已有在途操作 → 上层返回 `operation_in_progress`。
  - `closed`：描述符已关闭。
- 稳态读写**不产生** `epoll_ctl`。取消时回滚 arm 并唤醒，不留下第二个等待者。

epoll/kqueue 共用 `backend/readiness_socket.hpp`。`SocketAwaitable` 在 syscall
之前独占对应方向，避免第二个操作抢走数据、覆盖 waker 或在析构时 disarm
第一个操作。就绪不代表 syscall 一定成功：worker 先调用 `TaskControl` 的
内部 resume-poll 钩子，只有获得终态结果才恢复协程；EAGAIN 重新等待，连续
锁存事件按 cooperative budget 让出。没有逐 I/O 分配，也不在 reactor 执行
用户 syscall。完成后取消不能抹掉已经消费的字节或已接收 fd。

`RuntimeMetrics::pending_readiness_io` 是跨 worker 的有符号余额之和，统计
已挂起但尚未完成的就绪操作；取消、关闭、错误与成功都必须清零。诊断构建
同时记录 `TaskSnapshot::wait_kind` 和 descriptor，普通构建不启用诊断锁。

epoll 与 kqueue 的注册变更均通过 `MUXIO_IO_COMMANDS` 在 reactor 上串行处理。
即使平台允许跨线程修改过滤器，关闭也必须等待已取出的事件批次退役，才能释放 `udata` 指向的注册对象。
注册仍覆盖整个描述符生命周期，不增加逐次读写的注册系统调用。

### 完成（io_uring / IOCP）

```text
每个操作:
  submit(request, prep_sqe) 或 ReadFile/WriteFile(overlapped)
       ├─ 发布 waker 到 request
       └─ 标记 in-flight
完成事件:
  CQE / GetQueuedCompletionStatus
       └─ 写入结果 → 发布唤醒 → 最后以 release 标记 done
取消:
  提交 ASYNC_CANCEL / CancelIoEx
       └─ 不额外唤醒；由目标完成事件提供唯一 readiness
          等内核完成与唤醒均退役（done）后，帧才允许回收
```

- 一个操作一个请求，可以同时在途多个。
- 请求对象必须活到内核完成；取消时不能提前释放缓冲区。
- 消费者 acquire 读取 `done` 后才能回收请求；复制 `Waker` 不会延长 `TaskControl` 的生命周期，因此不能先标记 done 再访问 waker。
- 取消的等待是**真正的内核完成**，不是“请求已提交”。

## 外部描述符就绪等待

`io::FdWatch` 是非拥有型注册边界，供项目外的驱动适配层使用。公共接口通过 `pal::NativeHandle`（POSIX `int` / Windows `HANDLE`）与小型 `HandleKind` 标签区分原生资源和 socket；具体系统调用和转换只在 PAL/后端。它不复用拥有型 `SocketState` 的关闭语义：共享状态只保活注册/请求，不保活外部句柄。调用者必须先 `reset()` 或销毁 Watch，等退役完成后才能关闭或替换句柄。

与普通网络操作不同，外部驱动的 syscall 不经过 Muxio，因此不能靠内部读写的 `EAGAIN` 来维护缓存就绪位：

- epoll/kqueue 使用固定允许方向的持久注册。每次等待检查当前就绪，结合原子挂起及通知处理检查/挂起竞态；不能把旧的锁存边沿直接当成当前就绪。必要的零超时探测只属于外部等待路径，不增加普通 TCP 读写的探测系统调用。
- 读写组合等待只有一个逻辑完成，不向两个方向分别安装独立任务唤醒。事件到达、任务取消及注销必须串行确定终态，避免迟到的第二次唤醒进入后续无关 await。
- io_uring 使用单次 `POLL_ADD` 请求及组合方向掩码。取消仍只请求内核取消，由目标 CQE 提供唤醒；`Request::done` 是最后的请求/唤醒退役屏障。
- Windows socket 使用 Runtime 所有、惰性启动的集中 `WSAPoll` 等待线程与控制 socket；不将外部资源关联到框架的 IOCP，不修改模式或网络事件订阅。请求与通知退役后才能释放借用或复用句柄；正常等待不逐操作分配。原生非 socket HANDLE 没有通用读写就绪契约，直接报告不支持。
- 注销必须覆盖已排队注册、已取出的事件批次、在途探测/提交以及尚未退役的完成请求。Local inline reactor 也必须与外部线程的注销串行，不能仅凭“没有后台线程”就释放注册节点。
- Runtime 生命周期和注册绑定必须分离。空闲 Watch 可以晚于 Runtime 析构，但不能用悬空的事件循环指针进行清理，也不能因内存地址复用而绑定另一个 Runtime。

测试必须同时覆盖“数据只消费一部分后再等待”与“消费到 would-block 后再等待”，以及持续可写、单向管道、组合事件、取消后复用、外部线程注销和注销后 fd 数字复用。纯就绪提示不读取数据，不消费 socket 错误，也不更改原生阻塞模式。

`io::Fd` 则是拥有型边界。POSIX 复用现有描述符操作；Windows socket 通过 Winsock overlapped 操作，原生命名管道通过零偏移 `ReadFile` / `WriteFile`，完成均走 IOCP。接管 Windows 异步句柄要求调用者正确配置 overlapped 与完成通知，不能冒用其他完成端口。关闭必须停止准入、取消并排空在途操作，再按资源类别调用原生关闭函数；不能只保活共享状态就提前关闭正在被内核使用的句柄。

## 事件循环的职责

`EventLoop` 是驱动和定时器的唯一所有者：

- `open()` 在第一次 `start()` 时调用（Local 模式下也在首次 poll 前）。启动由 `status<error_code>` 报告，自动启动的失败也必须到达 `block_on` 的单层结果。
- 首个后端故障粘性毒化 Runtime 直到销毁；关闭准入，经正常 poll/wake 路径取消侵入式生命周期链表中的所有根任务，包括 Event/通道等待。就绪驱动 poison/fail_all 后仍需服务 removal 命令。
- 定时器通过 `TimerEntry.error` 报告故障，屏蔽取消的 sleep 也会被错误唤醒；timeout 的故障回调请求取消，不能把它当普通到期。
- `block_on` 在静默后以故障覆盖根任务成功。排空不能强制销毁帧；完成型请求的内存必须保留到安全退休，不能伪造完成来释放仍被内核引用的帧。内核无法退休请求或不合作任务不在可保证恢复的范围内。
- `add` / `remove` / `wait` / `notify` / `detach_all` 构成驱动契约。
- `ReactorScope` 标记当前线程是否就是 reactor。
- 外部线程不能直接操作驱动；通过 MPSC 命令节点 + eventfd 唤醒。
- `stop()` 与借用注册的 setup/reset 串行，先请求停止并唤醒、join reactor，再 detach 注册并使借用的事件循环关联失效。

删除注册是唯一可能阻塞的注册操作：必须等 reactor 处理完 add，避免描述符释放后驱动仍引用节点。

## PAL 边界

`pal/` 负责：

- socket/handle 的创建、关闭、所有权。
- 地址转换（`sockaddr` ↔ `Endpoint`）。
- socket 选项（`SO_*`、`IPV6_V6ONLY`、`TCP_*`、`SO_REUSEPORT`）。
- 文件打开/native 完成路径。
- 平台错误码到 `std::error_code` 的映射。

上层 `io/net/*.hpp` 只调用 `pal::`，不出现 `#ifdef _WIN32`。新增平台时优先补 `pal/<platform>/`，而不是在业务代码里加分支。

## 平台映射

| 平台 | 网络 | 文件 |
| --- | --- | --- |
| Linux epoll | 持久就绪注册 | `spawn_blocking` 回退 |
| Linux io_uring | 每操作 SQE/CQE | 原生 `OPENAT/READ/WRITE/FSYNC` |
| macOS / BSD | kqueue 持久过滤器 | `spawn_blocking` 回退 |
| Windows | IOCP + Winsock2 | overlapped `ReadFile` / `WriteFile` |

Unix 域套接字仅 POSIX；`process` 仅 Linux（pidfd）。

## 新增一个后端

按这个顺序做，可以减少返工：

1. **确定模型**：就绪还是完成？决定 `MUXIO_IO_REGISTRATIONS` / `MUXIO_IO_COMMANDS`。
2. **实现驱动契约**：`open`、`add`、`remove`、`wait`、`notify`、`detach_all`，以及关闭时的排空。
3. **定义 socket 状态**：每个描述符的注册/请求对象必须活到描述符关闭或内核完成。
4. **接入选择链**：在 `driver.hpp` 加宏分支，保证上层签名不变。
5. **补 PAL**：地址、选项、句柄转换、错误映射。
6. **契约测试**：
   - 连接/接受/读写/关闭。
   - 同一方向并发操作。
   - 取消与关闭竞态。
   - 部分读写与 `EAGAIN`/`WSAEWOULDBLOCK`。
   - 描述符在操作中途关闭。
7. **跨后端跑同一套测试**：`tcp_io`、`net_stack`、`async_dns`、`codecs`。
8. **更新文档**：本页、[网络编程](/guide/networking) 与构建矩阵。

## 常见错误

| 错误 | 后果 |
| --- | --- |
| 每次读写都 `epoll_ctl` | 稳态多一次系统调用，违反性能红线 |
| 同一方向注册两个 waker | 丢失唤醒或双重唤醒 |
| 取消时提前释放请求/缓冲区 | 内核写已释放内存（UAF） |
| 完成事件后忘记清除 in-flight | 下一个请求被误判为 `busy` |
| 在 `wait()` 里调用用户回调 | 阻塞 reactor，定时器与 I/O 全部停摆 |
| 关闭描述符后仍保留注册 | 驱动引用悬垂节点 |
| 假设 `read` 一次读满 | 短读导致协议错位 |
| 在 Local 上使用后台 reactor 的等待假设 | 死锁；Local 是 inline poll |

## 验证矩阵

| 后端 | 本地 | CI / 远程 |
| --- | --- | --- |
| epoll | `xmake f --io_driver=epoll && xmake test -j1` | Linux 默认 |
| io_uring | `xmake f --io_driver=uring && xmake test -j1` | Linux，含 `io_uring_test` |
| kqueue | `xmake run kqueue_driver_test`（libkqueue provider） | macOS/BSD runner |
| IOCP | `xmake service --connect --host=windows` + `xmake test -j1` | Windows 远程构建 |

后端相关的改动至少要在**两个模型**上验证：一个就绪后端、一个完成后端。只在 epoll 上通过的取消逻辑，很可能在 io_uring 上泄漏请求。
