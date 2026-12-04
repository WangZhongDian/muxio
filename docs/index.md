---
layout: home

hero:
  name: Muxio
  text: C++23 异步运行时
  tagline: 无依赖、header-only，基于无栈协程。调度节点侵入式复用，稳定状态下不触碰系统分配器。
  image:
    src: /logo.svg
    alt: Muxio
  actions:
    - theme: brand
      text: 快速开始
      link: /guide/getting-started
    - theme: alt
      text: 贡献者指南
      link: /contributing/
    - theme: alt
      text: 浏览示例
      link: https://gitea.youmetme.wang/youmetme/Muxio/src/branch/main/examples

features:
  - icon: ⚡
    title: 唤醒不分配
    details: 调度节点复用 Runnable，协程帧与 TaskControl 由 FramePool 按线程和尺寸类复用。
  - icon: 🧵
    title: M:N 调度
    details: 默认工作窃取；线程池在多次 block_on 之间常驻复用，也可切换到单线程 LocalRuntime。
  - icon: 🧩
    title: 结构化并发
    details: spawn 与 JoinHandle、when_all、try_join、when_any、select、JoinSet，组合子同时是取消屏障。
  - icon: 🛑
    title: 取消是一等公民
    details: 协作式粘性取消覆盖所有内建等待点，timeout、join、shield 与取消令牌语义完整。
  - icon: 🌐
    title: 多后端 I/O
    details: 同一套 socket 签名运行在 epoll、io_uring、kqueue 与 IOCP 上，按平台或构建选项选择。
  - icon: 🧪
    title: 可验证
    details: 虚拟时钟、ASan/UBSan/TSan 变体、io_uring 专项用例与 Windows 远程构建。
---

## 为什么是 Muxio

Muxio 把异步运行时拆成三层：**协程类型**（`task` / 调度节点）、**运行时边界**（`RuntimeContext` / `Runtime<Scheduler>`）、**调度策略与事件服务**（队列、线程、定时器、I/O 驱动）。协程代码不依赖具体调度器，换策略不需要改业务。

它面向的是这样的场景：你希望写 `co_await` 风格的网络服务或系统工具，但不想引入 ASIO 量级的依赖，也不想为每次唤醒付出一次堆分配。

## 两个视角

<div class="path-grid">
  <a class="path-card" href="./guide/">
    <h3>我是使用者</h3>
    <p>从安装、第一个协程程序开始，逐步覆盖任务、错误处理、取消、通道、网络与系统服务。</p>
    <span class="path-arrow">进入使用者指南 →</span>
  </a>
  <a class="path-card" href="./contributing/">
    <h3>我是贡献者</h3>
    <p>理解调度器、事件循环、协程帧与 I/O 后端，按项目约束提交测试与实现。</p>
    <span class="path-arrow">进入贡献者指南 →</span>
  </a>
</div>

## 十行代码

```cpp
#include <muxio/muxio.hpp>

muxio::task<muxio::expected<int, muxio::error_code>> fetch() {
    auto slept = co_await muxio::sleep_for(std::chrono::milliseconds{10});
    if (!slept) co_return muxio::fail(std::move(slept).error());
    co_return 42;
}

int main() {
    auto result = muxio::block_on(fetch());   // expected<int, error_code>
    return result && *result == 42 ? 0 : 1;
}
```

错误只保留一层：`block_on(task<T>)` 为普通值增加系统错误通道，已有 `expected<T, E>` 则保持原类型；`co_await task<T>` 与 `co_await JoinHandle<T>` 始终直接返回任务值。提交失败和任务完成分开处理。详见[错误处理与 flow](/guide/errors)。

## 设计约束

| 维度 | 约定 |
| --- | --- |
| 标准 | C++23，不降级 |
| 异常 | 全库 `-fno-exceptions`，不使用 `try` / `catch` / `throw` |
| 分发 | header-only，`#include <muxio/muxio.hpp>` 即可 |
| 错误 | 系统边界统一 `std::error_code`，任务显式返回 `expected` / `status` |
| 平台 | Linux（epoll / io_uring）、macOS/BSD（kqueue）、Windows（IOCP + Winsock2） |

## 从这里继续

- 第一次接触：读[安装与第一个程序](/guide/getting-started)，再把 `examples/` 里对应的示例跑一遍。
- 写网络服务：直接从[网络编程](/guide/networking)的 echo 服务器开始。
- 想改实现：先读[架构总览](/contributing/architecture)和[编码规范](/contributing/style)。
