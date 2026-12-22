# 构建、测试与基准

## 工具链

| 组件 | 要求 |
| --- | --- |
| xmake | 用于库、测试、示例和基准 |
| GCC | 13+（Linux 主目标） |
| Clang | 需要 libc++（libstdc++ 缺 `std::expected`） |
| MSVC | 2022，`/EHs-c-`，Windows SDK |
| Node | 仅文档站需要（mise 管理） |

## 配置与构建

```sh
xmake f -m release -y
xmake build -v
```

调试构建：

```sh
xmake f -m debug -y
xmake build -v
```

Linux 上切换 I/O 后端：

```sh
xmake f -c -m release -y --io_driver=epoll
xmake f -c -m release -y --io_driver=uring
```

`--io_driver=uring` 会定义 `MUXIO_IO_BACKEND_URING=1` 并选择完成队列实现；其余平台自动选择 kqueue 或 IOCP。切换后端后必须 `-c` 重新配置，避免旧对象文件混用。

## 测试

```sh
xmake test -j1
```

测试按分组组织，可以在本地只跑相关子集：

| 分组 | 内容 |
| --- | --- |
| `unit` | 调度器、协程运行时、自定义错误、错误链、flow 融合 |
| `sanitize` | 上述测试的 ASan/UBSan 变体 |
| `integration` | TCP I/O |
| `lifecycle` | Runtime 句柄、事件生命周期 |
| `sync` | Mutex/Semaphore/RwLock/Event/Once/Lazy × Local/1/4 worker |
| `channel` | oneshot、bounded/unbounded mpsc、watch、broadcast 矩阵 |
| `concurrency` | 组合子、JoinSet、取消令牌、通道矩阵 |
| `io` | 阻塞池、多族网络、异步 DNS、编解码器 |
| `system` | io_uring、文件系统、信号、进程 |
| `observability` | 预算、指标、诊断、虚拟时间 |

```sh
xmake test -g unit -j1
xmake test -g sync -j1
xmake test -g sanitize -j1
```

外部描述符等待的契约测试可单独运行：

```sh
xmake test 'fd_watch_*/*' -j1
```

这些目标覆盖普通、sanitizer、诊断构建，使用 Local 和 1/4 worker 验证非拥有语义、重复就绪、取消、注销及句柄复用。Windows 运行真实 socket 等待测试，而非整文件跳过；POSIX 专属操作采用对应能力测试或明确说明限制。Windows 当前 sanitizer 编译参数为空，不能把这些目标称为 Windows ASan/UBSan 证据。拥有型句柄的读写、取消与关闭另有 `fd_*` 目标。

### Sanitizer

sanitizer 测试是独立的 target，编译时带：

```text
-fsanitize=address,undefined -fno-sanitize-recover=all -fno-omit-frame-pointer
```

并设置 `ASAN_OPTIONS=halt_on_error=1:abort_on_error=1`、`UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1`，确保诊断直接失败而不是只打印。

内存/生命周期相关的改动，提交前至少跑一遍 `sanitize` 组。

### ThreadSanitizer（可选）

TSan 默认关闭，避免不支持的运行时影响普通测试：

```sh
xmake f -m release -y --sync_tsan=y
xmake build -v
xmake test -v
```

::: warning TSan 启动失败不算通过
如果运行时或环境不支持 TSan，进程会在启动阶段报错。这**不是**测试通过；换用受支持的 TSan 工具链，或保持 `sync_tsan` 关闭。
:::

## 基准

```sh
xmake run muxio_bench          # 调度/poll 基础吞吐
xmake run muxio_bench_io       # I/O 路径（Linux）
xmake run muxio_bench_chain    # 每个错误链节点的开销
```

其他目标：

| 目标 | 关注点 |
| --- | --- |
| `muxio_bench_sched` | 调度器扩展性 |
| `muxio_bench_timer` | 定时器 arm/cancel/fire |
| `muxio_bench_sync` | 同步原语 |
| `muxio_bench_channel` | 通道吞吐 |
| `muxio_bench_memory` | 分配行为 |
| `muxio_bench_tcp_stress` | TCP 压力（Linux） |

基准使用有界负载，结果受机器影响。评审中的性能主张应附上**同一台机器**的前后对比，而不是绝对值。

[mj / wrk 调度排查记录](./scheduler-wrk) 区分了客户端瓶颈、确定性公平性回归和生产二进制的交错 A/B 结果。

## 示例

```sh
xmake build example_task_basics
xmake run example_task_basics

xmake build example_*          # 全部示例
```

`example_tcp_echo`、`example_echo_chain`、`example_udp_echo` 只使用可移植公开 API；`example_network_stack` 使用 Unix 域套接字，仅 POSIX。跨平台的 `example_fd_watch` 展示外部非阻塞状态机保留原生 socket 控制权，只借用就绪等待，不依赖数据库驱动。

## 文档站

```sh
pnpm install
pnpm docs:dev
pnpm docs:build
```

仓库的 `pnpm-workspace.yaml` 已允许 `esbuild` 的安装脚本。如果使用较新的 pnpm 仍然提示 `ERR_PNPM_IGNORED_BUILDS`，执行一次 `pnpm approve-builds` 并勾选 `esbuild`。

`pnpm docs:build` 的产物在 `docs/.vitepress/dist`，可以直接静态托管。部署到子路径时修改 `docs/.vitepress/config.mts` 里的 `base`。

站点默认开启 `cleanUrls`（生成 `foo.html`，链接为 `/foo`）。如果静态服务器不支持无扩展名 URL，要么把它改为 `false`，要么给 nginx 加：

```nginx
location / {
    try_files $uri $uri.html $uri/ =404;
}
```

## Windows 远程构建

没有本地 Windows 工具链时，使用远程构建服务：

```sh
xmake service --connect --host=windows
xmake f -c -m release -y
xmake test -j1
xmake service --disconnect
```

Windows 测试集不包含 Linux 专属的信号、进程和 io_uring 用例。

## kqueue 验证

kqueue 驱动有一个独立 harness，可配合 libkqueue 之类的 provider 使用：

```sh
xmake build kqueue_driver_test
xmake run kqueue_driver_test
```

## 排错

| 现象 | 处理 |
| --- | --- |
| 切换 `--io_driver` 后行为异常 | `xmake f -c` 重新配置并全量构建 |
| ASan 报告 FramePool 缓存 | 线程退出会释放缓存；需要快照对比时调用 `detail::FramePool::release_thread_cache()` |
| TSan 启动即失败 | 检查运行时/内核支持，或关闭 `sync_tsan` |
| 测试挂起 | 检查是否有不合作的取消点、阻塞调用或永不返回的 `spawn_blocking` |
| 文档构建缺依赖 | 用 mise 的 Node，重新 `pnpm install` |
