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

### GitHub Pages 部署

线上文档部署在 <https://wangzhongdian.github.io/muxio/>，由 `.github/workflows/docs.yml` 自动构建并发布。该工作流在 PR 上只验证 `pnpm install --frozen-lockfile && pnpm docs:build`（根路径 `/`），合并到 `main` 后以 `MUXIO_DOCS_BASE=/muxio/` 构建并发布到 Pages。

首次使用前确认仓库 **Settings → Pages → Build and deployment → Source** 设为 **GitHub Actions**（若未开启，首次部署时手动选择一次即可）。

## GitHub Actions CI

`.github/workflows/ci.yml` 覆盖以下平台与工具链，PR 与 `main` 推送都会触发：

| 任务 | 运行环境 | 覆盖内容 |
| --- | --- | --- |
| `linux-gcc` | `ubuntu-24.04`，GCC 13 | `epoll` release、`epoll` debug + `diagnostics=y`、`uring` release；全量测试（含 ASan/UBSan）、强制 `io_uring` 不 SKIP、安装消费者验证、基准冒烟 |
| `linux-clang-libcxx` | `ubuntu-24.04`，Clang 18 + libc++ 18 | `epoll` 与 `uring` 全量构建与测试（含 ASan/UBSan） |
| `linux-latest-toolchain` | `ubuntu-latest` | 跟踪最新 Ubuntu 工具链的 `epoll` release 全量测试 |
| `linux-tsan` | `ubuntu-24.04` | `sync_concurrency_tsan_test`，`setarch -R` 关闭 ASLR 后运行 |
| `linux-kqueue-emulation` | `ubuntu-24.04` | `libkqueue` 下的 kqueue 驱动契约测试 |
| `macos-kqueue` | `macos-latest`（arm64）与 `macos-15-intel`（x86_64） | kqueue 全量测试（含原生 `kqueue_driver_test`、ASan/UBSan）与基准冒烟 |
| `windows-msvc` | `windows-2022`（MSVC 2022） | IOCP release 与 debug 全量测试与基准冒烟（不启用 ASan） |
| `freebsd-kqueue` | FreeBSD 15 x86_64 VM（`vmactions/freebsd-vm`） | 基础 Clang + libc++、官方脚本安装固定版本 xmake，全量测试（含 `kqueue_driver_test` 与 ASan/UBSan） |
| `ci-ok` | `ubuntu-24.04` | 聚合检查以上全部任务，适合设为分支保护的必需状态检查 |

分支保护建议：在 GitHub 仓库 **Settings → Rules → Rulesets** 中为 `main` 添加规则，开启 *Require a pull request before merging* 与 *Require status checks to pass*，状态检查填 `CI summary`（以及需要严格保护时的 `Docs / build`）。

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
| GCC 12/13 报 `build_special_member_call` ICE | `co_await` 内联物化含非平凡析构元素的 `initializer_list` 触发 GCC 前端缺陷；把实参先绑定到具名局部变量再 `co_await`（见下节） |
| 文档构建缺依赖 | 用 mise 的 Node，重新 `pnpm install` |

### GCC 12/13 协程前端规避说明（与 Muxio 运行时无关）

本节记录的是 **GCC 前端（编译期）已知缺陷的规避写法**，不是 Muxio 调度器、协程帧或 I/O 运行时的缺陷，运行时行为也不受其影响。

**触发条件（请勿泛化到所有 `initializer_list`）**

在 GCC 12 / GCC 13 下，于 `co_await` 表达式内部直接物化（materialize）`std::initializer_list<T>`（例如 `co_await f({x, y})` 或 `co_await f(std::initializer_list<T>{x, y})`），**且元素类型 `T` 具有非平凡析构函数**（如 `std::string`、`std::vector<int>`、含非平凡析构成员的结构体）时，编译器可能报内部错误（ICE）：

```text
internal compiler error: in build_special_member_call, ...
```

以下情况**不属于**这一特定触发器：

- 元素为可平凡析构类型（如 `int`、`bool`、指针、`std::string_view`）的 `initializer_list`。
- 在 `co_await` 之外独立构造的 `initializer_list`。
- 仅仅使用了花括号 `{}` 但目标并非 `initializer_list` 的列表初始化（如 `std::array` 或聚合类型参数）。
- 其他编译器或未包含该缺陷的 GCC 版本。

**推荐规避：hoist-before-await（先绑定具名局部变量，再 `co_await`）**

不要仅把 `std::string` 换成 `const char*` 来“绕过”析构函数（那会改变接口或引入借用生命周期风险），而是把复杂实参先绑定到协程体的具名局部变量，再传给 `co_await`：

```cpp
// 片段示意（非完整可编译文件）：consume 接受 std::initializer_list<std::string>
// 不推荐（GCC 12/13 下可能触发 ICE）：
// auto r1 = co_await consume(std::initializer_list<std::string>{"alpha", "beta"});

// 推荐：具名局部变量的生命周期存放在协程帧中，覆盖整个挂起与恢复过程
const std::initializer_list<std::string> args = {"alpha", "beta"};
auto r2 = co_await consume(args);
```

如果接口同时接受容器或 span，也可以用 `const std::vector<std::string> args{...};`（或 `std::array`）作具名局部变量再 `co_await consume(args)`。这样既不改变被调用方接口，也能让实参及其底层存储在 `co_await` 挂起期间稳定存活，避免在 `co_await` 全表达式（full-expression）内为临时 `initializer_list` 生成跨挂起点的析构清理。

### GCC 15 协程内结构化绑定的泄漏（已知编译器缺陷）

在 **GCC 15（如 Ubuntu 26.04 默认 GCC 15.2）`-O3` 优化**下，于协程函数体内使用结构化绑定（`auto [a, b] = ...`，包括绑定 `co_await` 结果的解引用）初始化持有 `std::shared_ptr` 等 RAII 对象的复合值时，GCC 15 可能**不会析构隐藏的结构化绑定变量**，导致引用计数残留、LeakSanitizer 报 direct leak。

Muxio 已在 Ubuntu 26.04 Docker 容器中用 GCC 15.2 + `-O3` + ASan/LSan 稳定复现（典型表现为协程内嵌套协程返回的 `std::pair` 中每个 `shared_ptr` 都没释放）：去掉结构化绑定、改为普通具名局部变量后，ASan/UBSan 连续 50 次零泄漏通过。

**推荐规避（协程体内不使用结构化绑定）：**

```cpp
// 不推荐（GCC 15 -O3 下可能泄漏隐藏变量的 shared_ptr）：
// auto [client, server] = std::move(*co_await tcp_pair());

// 推荐：先绑定具名 pair，再用普通局部变量分别移动取出
auto pair = co_await tcp_pair();
if (!pair) co_return muxio::fail(pair.error());
auto client = std::move(pair->first);
auto server = std::move(pair->second);
```

**协程中的测试断言宏（补充说明）**

- **GTest 的 `ASSERT_*`（及任何展开为裸 `return;` 的 fatal 宏）不适用于协程体**：协程不允许裸 `return;`（即使是 `task<void>` 也只能 `co_return {};`），这是普通的 C++ 协程语法/语义限制，会导致常规编译报错，与上述 ICE 无关。Muxio 自带测试因此使用自定义 `CHECK` 宏，在失败时执行 `co_return false;` 或累加失败计数，而不是裸 `return`。
- **`ADD_FAILURE()` / `ADD_FAILURE_AT(...)` / `EXPECT_*` 不执行 `return`，语法上可放在协程体中，但它们本身既不是上述 `build_special_member_call` ICE 的触发器，也不能规避该 ICE。** 若这些宏的参数表达式本身包含 `co_await` 与含非平凡析构元素的 `initializer_list`，仍应按上面的 hoist-before-await 规则先绑定到具名局部变量；同时注意非致命断言失败后协程仍会继续运行，必要时自行 `co_return` 退出。
