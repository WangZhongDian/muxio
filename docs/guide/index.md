# 使用者指南

这一部分面向**在应用中调用 Muxio 的人**：你只需要知道公开 API 的行为、错误语义和取消规则，不需要了解调度器内部。

## 阅读路径

如果你第一次接触这个库，建议按顺序：

1. [安装与第一个程序](/guide/getting-started) —— 把工具链、编译选项和一个可运行的协程程序跑通。
2. [运行时与调度器](/guide/runtime) —— 理解 `Runtime` 的生命周期、`block_on` 和线程模型。
3. [任务与结构化并发](/guide/tasks) —— `spawn` / `JoinHandle` / `when_all` / `JoinSet`。
4. [错误处理与 flow](/guide/errors) —— `expected`、`status` 与线性流水线。
5. [取消、超时与定时器](/guide/cancellation) —— 协作式取消的实际写法。

之后按需阅读同步原语、通道、阻塞池、网络和系统服务。

## 你想要什么

| 目标 | 从这里开始 |
| --- | --- |
| 写一个 TCP/UDP 服务 | [网络编程](/guide/networking) |
| 并发跑一批任务并收集结果 | [任务与结构化并发](/guide/tasks) |
| 给操作加超时、支持 Ctrl-C 退出 | [取消、超时与定时器](/guide/cancellation)、[常见模式](/guide/cookbook) |
| 在线程之间传递数据 | [通道](/guide/channels) |
| 调用阻塞的第三方库 | [阻塞池](/guide/blocking) |
| 读写文件、处理信号、启动子进程 | [文件、信号与进程](/guide/system) |
| 实现自定义协议 | [网络编程 · Framed 与编解码器](/guide/networking#framed-与编解码器) |

## 一个统一的心智模型

Muxio 的所有异步操作都遵循同一套形状：

```cpp
auto result = co_await some_operation();
if (!result) {
    co_return muxio::fail(std::move(result).error());   // 运行时层失败
}
// 这里使用 *result
```

- 系统 API 返回 `task<expected<T, error_code>>` 或 `task<status<error_code>>`。
- `co_await task<T>` / `JoinHandle<T>` 直接得到 `T`；`block_on` 对普通值返回 `expected<T, error_code>`，已有 expected 保留一层但要求错误域可由 `error_code` 构造。
- `spawn` / `detach` 的准入失败显式返回；先检查提交，再消费真正的 handle。
- 失败用 `muxio::fail(...)` 返回，绝无异常。
- 取消不是特殊返回值，而是等待点返回 `std::errc::operation_canceled`。

## 示例即文档

仓库的 `examples/` 是一组可独立编译运行的最小程序，覆盖了本文档的大部分主题：

```sh
xmake build example_task_basics
xmake run example_task_basics
```

完整索引见 [`examples/README.md`](https://gitea.youmetme.wang/youmetme/Muxio/src/branch/main/examples/README.md)。文档中的代码尽量与示例保持一致；两者冲突时，以头文件和测试为准。

## 版本与兼容性

- 需要 GCC 13+（Linux 主目标）、MSVC 2022（Windows）、或 Clang + libc++。
- Linux 默认 epoll；`xmake f --io_driver=uring` 切换到 io_uring 后端。
- 公开 API 以 `include/muxio/` 下的头文件为准；`detail/`、`pal/` 和 `io/backend/` 不是稳定接口。
