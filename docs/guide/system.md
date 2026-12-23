# 文件、信号与进程

这一页覆盖 `muxio::fs`、`muxio::signal` 与 `muxio::process`。三者都不使用异常，失败统一通过 `expected` / `status` 返回。

## 文件系统

`muxio::fs` 提供异步常规文件与目录操作。`OpenOptions` 与 `Metadata` 是平台无关的别名：

```cpp
struct OpenOptions {          // fs::OpenOptions
    bool read = true;
    bool write = false;
    bool create = false;
    bool truncate = false;
    bool append = false;
    bool create_new = false;
};

struct Metadata {             // fs::Metadata
    std::uint64_t size = 0;
    bool is_file = false;
    bool is_directory = false;
    bool is_symlink = false;
};
```

### 一次性读写

```cpp
auto written = co_await muxio::fs::write(
    "config.txt", std::string_view{"port=8080\n"});
if (!written) co_return muxio::fail(written.error());

auto contents = co_await muxio::fs::read("config.txt");
if (!contents) co_return muxio::fail(contents.error());
std::printf("%s", contents->c_str());
```

`write` 默认 `create = true` 且 `truncate = true`；`append` 不会截断。也有接受 `std::span<const std::byte>` 的重载。

### 打开文件

```cpp
auto file = co_await muxio::fs::open(
    "data.bin", muxio::fs::OpenOptions{.read = true});
if (!file) co_return muxio::fail(file.error());

std::array<std::byte, 4096> buffer{};
auto n = co_await file->read(buffer);
if (!n) co_return muxio::fail(n.error());
// *n == 0 表示 EOF
```

| `File` 接口 | 说明 |
| --- | --- |
| `read(span<byte>)` | 顺序读，返回本次字节数，0 为 EOF |
| `write(span<const byte>)` | 顺序写，返回本次字节数 |
| `read_at(span, offset)` / `write_at(span, offset)` | 显式偏移，不改变顺序位置（`append` 打开时写入始终追加到文件末尾） |
| `sync()` | fsync / FlushFileBuffers |
| `metadata()` | 查询大小与类型 |
| `close()` | 提前释放句柄 |
| `valid()` / `native_handle()` | 状态查询与平台句柄 |

### 目录与文件操作

```cpp
co_await muxio::fs::create_dir("out");
co_await muxio::fs::create_dir_all("out/nested");
co_await muxio::fs::rename_file("out/a.tmp", "out/a.bin");
co_await muxio::fs::copy_file("out/a.bin", "out/b.bin");
co_await muxio::fs::remove_file("out/b.bin");
co_await muxio::fs::remove_dir_all("out");
```

这些函数返回 `task<status<error_code>>`；`metadata(path)` 返回 `task<expected<Metadata, error_code>>`。

### 平台行为

| 平台 / 后端 | 文件完成路径 |
| --- | --- |
| Linux + io_uring | 原生 `IORING_OP_OPENAT` / `READ` / `WRITE` / `FSYNC` |
| Windows（IOCP） | overlapped `ReadFile` / `WriteFile` |
| epoll / kqueue 等其余后端 | `spawn_blocking` 回退 |

回退路径会把调用方缓冲区复制到共享存储，因此等待者被取消也不会让 worker 访问已经销毁的栈内存。平台原语在 `pal/posix/fs.hpp` 与 `pal/win32/fs.hpp`。

完整并发示例见 `examples/example_async_fs.cpp`：四个文件并发写入、再并发校验，同时有心跳任务持续 tick。

## 信号

`SignalStream` 把 POSIX 信号暴露为可等待的流：

```cpp
auto stream = muxio::signal::SignalStream::subscribe(SIGUSR1);
if (!stream) co_return muxio::fail(stream.error());

auto signum = co_await stream->next();      // 可取消
if (signum) std::printf("signal %d\n", *signum);
```

等待 Ctrl-C：

```cpp
auto interrupted = co_await muxio::signal::ctrl_c();   // status<error_code>
```

- 每个 `SignalStream` 拥有自己的待处理槽：一次 `raise` 会向该信号的所有订阅各投递一次，某个流未消费的事件不会被另一个流取走。
- 同一流同时只允许一个未完成的 `next()`；第二个并发 `next()` 返回 `operation_in_progress`，不会偷走第一个等待者的信号。
- 每个流内部的多次信号会合并（符合信号语义）。
- `next()` 是取消感知的。
- POSIX 上用 self-pipe 从 `sigaction` 处理器写出（async-signal-safe），因此不需要在创建线程前屏蔽信号。
- Windows 使用 `SetConsoleCtrlHandler`，`ctrl_c()` 对应 `CTRL_C_EVENT`。

::: tip 不要在处理函数里做重活
信号处理器只做最小工作并把事件交给异步世界；阻塞、加锁或分配都不属于信号安全操作。
:::

## 子进程（Linux）

`muxio::process` 基于 `posix_spawn` + `pidfd` 就绪通知；只有 pidfd 不可用时才回退到阻塞 `waitpid`。

### 收集输出

```cpp
auto output = co_await muxio::process::output(
    muxio::process::Command{"/bin/sh"}
        .args({"-c", "printf out; printf err >&2; exit 7"}));

if (output) {
    // output->status == 7
    // output->out == "out"
    // output->err == "err"
}
```

`output()` 会并发读取 stdout 与 stderr，避免任一管道写满导致子进程阻塞。

### 启动并管理

```cpp
auto child = muxio::process::Command{"/bin/sleep"}.arg("5").spawn();
if (!child) co_return muxio::fail(child.error());

(void)child->kill(SIGTERM);
auto status = co_await child->wait();     // 128 + SIGTERM
```

`Command` 支持：

| 方法 | 说明 |
| --- | --- |
| `arg` / `args` | 追加参数（不经过 shell） |
| `env(key, value)` | 覆盖环境变量；未覆盖的继承父进程 |
| `current_dir(path)` | 工作目录 |
| `stdin` / `stdout` / `stderr` | `Stdio::{inherit, piped, null}` |

`Child` 提供 `stdin_pipe` / `stdout_pipe` / `stderr_pipe`（`io::Fd*`）、`wait()`、`try_wait()`、`kill(signum)`、`close_std*()` 与 `id()`。

::: warning 记得 wait
不 `wait()` 的子进程会留下 zombie。析构函数只做 `WNOHANG` 的机会性回收；仍在运行的子进程被有意留给父进程处理。
:::

`muxio::process::status(command)` 是只取退出码的便捷版本（stdio 全部丢弃）。

### io::Fd

`io::Fd` 是通用的异步描述符，pipe 与 pidfd 都用它：

```cpp
muxio::io::Fd fd{native_fd};
auto n = co_await fd.read(buffer, size);
auto w = co_await fd.write_all(data, size);
auto ready = co_await fd.readable();   // pidfd：只等可读，不消费数据
```

在 POSIX 上它也可以包装其他可 poll 的描述符；在 Windows 上仅用于 socket 与管道类句柄。

## 组合示例：带超时的子进程

```cpp
auto output = co_await muxio::timeout(
    std::chrono::seconds{10},
    muxio::process::output(muxio::process::Command{"/usr/bin/slow-tool"}));

if (!output) {
    // 超时、取消，或进程启动/读取失败
} else {
    std::printf("exit=%d\n", output->status);
}
```

`process::output` 本身已经返回 `expected<Output, error_code>`，`timeout` 在这个域上直接返回同一类型，不再嵌套一层；超时和进程失败共用一个错误出口。
