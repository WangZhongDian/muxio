# 贡献指南

Muxio 是一个刻意保持小依赖面的 C++23 异步运行时。贡献的第一原则是：**不引入新的运行时依赖，不引入异常，不在热路径上分配**。

## 先读这些

| 文档 | 为什么 |
| --- | --- |
| [架构总览](/contributing/architecture) | 知道代码为什么这样分层 |
| [编码规范](/contributing/style) | 避免在评审中被要求重写 |
| [构建、测试与基准](/contributing/build) | 能在本地复现 CI |
| [任务生命周期与热路径](/contributing/internals) | 改协程/调度前必读 |
| [I/O 后端与平台移植](/contributing/io-backends) | 新增平台或后端时必读 |

## 开发流程

1. 在 [GitHub Issues](https://github.com/WangZhongDian/muxio/issues) 开 issue，描述动机、行为变化和可复现步骤。安全问题请按 [SECURITY.md](https://github.com/WangZhongDian/muxio/blob/main/SECURITY.md) 私下报告。
2. 从 `main` 切分支；保持提交聚焦，一个提交解决一件事。
3. 本地跑通：

   ```sh
   xmake f -m release -y
   xmake build -v
   xmake test -j1
   ```

4. 涉及内存/生命周期时，再跑 sanitizer 组：

   ```sh
   xmake test -g sanitize -j1
   ```

5. 提交 PR，并在描述里写清楚：改了什么、为什么、如何验证、对性能的影响。

## 文档贡献

文档站点在 `docs/`，使用 VitePress。Node 由 mise 管理：

```sh
pnpm install
pnpm docs:dev        # http://localhost:5173
pnpm docs:build      # 产物在 docs/.vitepress/dist
pnpm docs:preview    # 预览构建产物
```

写作约定：

- 代码块必须是**可编译的**或明确标注为片段。
- API 名称、错误码、默认值以头文件为准；不要照抄过时的 README 段落。
- 新增页面后同时更新 `.vitepress/config.mts` 的侧边栏。
- 中文正文，技术名词保留英文（`task`、`Scheduler`、`expected`）。

## 代码贡献的硬性要求

- C++23，`-fno-exceptions`；不允许 `try` / `catch` / `throw`。
- header-only，`#pragma once`，使用 `<muxio/...>` 形式包含。
- 每个模板边界都有 concept 约束，禁止 `enable_if` / SFINAE。
- 新增文件必须同步更新 `xmake.lua`（库、测试或示例）。
- 新的公开行为必须有测试；内存/生命周期改动必须过 ASan/UBSan。
- 不回归基准：`muxio_bench`、`muxio_bench_io`、`muxio_bench_chain`。

## 评审检查表

提交前逐项确认：

- [ ] 环境、准入和启动失败返回 `expected` / `status`；OOM、内部不变量和无效 join 仍有明确的致命诊断。
- [ ] 热路径没有 `malloc` / `new` / 全局锁 / 多余系统调用。
- [ ] 新的调度节点复用 `Runnable`，没有额外分配。
- [ ] `Waker` 仍然是 16 字节。
- [ ] 定时器取消仍然 O(log n)（`TimerEntry::index` 被维护）。
- [ ] 协程 `final_suspend` 仍使用对称转移，没有改成 `suspend_never`。
- [ ] `task<void>` 使用 `co_return {};`，没有 `co_return;`。
- [ ] 可阻塞调用走 `spawn_blocking`。
- [ ] 新 API 有对应文档，或至少更新了示例。

## 适合第一次贡献的方向

| 方向 | 说明 |
| --- | --- |
| 文档与示例 | 修正过时描述，把示例补成可运行的最小复现 |
| 测试覆盖 | 取消竞态、关闭顺序、跨线程唤醒的边界用例 |
| 平台验证 | macOS/BSD 的 kqueue、Windows 的 IOCP 远程构建 |
| 诊断 | 慢 poll、队列深度、任务生命周期的可观测性 |
| 性能 | 用基准证明收益，并提供前后对比 |

## 行为准则

- 对事不对人；评审针对代码和约束，不针对作者。
- 性能主张必须带数据；正确性主张必须带测试。
- 不确定的语义先开 issue 讨论，不要在 PR 里顺带改公共契约。
