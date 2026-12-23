# 网络编程

`muxio::io::net` 提供非阻塞 TCP、UDP 与 Unix 域套接字。上层签名与后端无关：同一份代码可以运行在 epoll、io_uring、kqueue 和 IOCP 上。

```cpp
namespace net = muxio::io::net;
```

## 地址

| 类型 | 说明 |
| --- | --- |
| `Ipv4Endpoint` | 无分配的数值 IPv4 地址 + 端口，可在 `constexpr` 中使用 |
| `Ipv6Endpoint` | RFC 4291 字面量（`::` 压缩、内嵌 IPv4、`%scope`），带 `scope_id()` |
| `UnixEndpoint` | 文件系统路径，或写成 `@name` 的 Linux 抽象命名空间 |
| `Endpoint` | 上述三者的 sum type，socket API 统一接受它 |

```cpp
auto v4 = net::Ipv4Endpoint::parse("127.0.0.1:8080");
auto v6 = net::Ipv6Endpoint::parse("[::1]:8080");
auto ep = net::Endpoint::parse("[::]:9000");
auto unix = net::UnixEndpoint::parse("/tmp/app.sock");

net::Endpoint a = net::Endpoint::loopback(8080);
net::Endpoint b = net::Endpoint::any(8080);       // 0.0.0.0
net::Endpoint c = net::Ipv6Endpoint::any(8080);
```

`Endpoint::parse` 只接受数值地址或 Unix 路径；主机名走 `connect(host, port)`。

## TCP 服务端

```cpp
muxio::task<muxio::status<muxio::error_code>> serve(net::Endpoint endpoint) {
    auto bound = net::TcpListener::bind(
        endpoint, net::TcpListenerOptions{.backlog = 1024, .dual_stack = false});
    if (!bound) co_return muxio::fail(bound.error());

    auto listener = std::move(*bound);
    std::printf("listening on %s\n", listener.local_endpoint().to_string().c_str());

    for (;;) {
        auto accepted = co_await listener.accept();
        if (!accepted) co_return muxio::fail(accepted.error());

        // 每个连接独立所有一个 stream；detach 后由它自己回收
        auto detached = muxio::detach(handle_connection(std::move(*accepted)));
        if (!detached) co_return muxio::fail(detached.error());
    }
}
```

```cpp
muxio::task<muxio::status<muxio::error_code>> handle_connection(net::TcpStream stream) {
    std::array<char, 4096> buffer{};
    for (;;) {
        auto received = co_await stream.read(buffer.data(), buffer.size());
        if (!received) co_return muxio::fail(received.error());
        if (*received == 0) co_return {};            // 对端关闭

        auto written = co_await stream.write_all(buffer.data(), *received);
        if (!written) co_return muxio::fail(written.error());
    }
}
```

`TcpListener::bind` 是同步的，返回 `expected<TcpListener, error_code>`；`accept()` 返回 `task<expected<TcpStream, error_code>>`。

| 选项 | 默认 | 说明 |
| --- | --- | --- |
| `backlog` | 1024 | listen 队列长度 |
| `dual_stack` | false | 仅 IPv6：同时接受 IPv4-mapped 连接 |
| `reuse_port` | false | 设置 `SO_REUSEPORT` |

IPv6 双栈要显式开启：

```cpp
auto listener = net::TcpListener::bind(
    net::Ipv6Endpoint::any(8080), {.backlog = 1024, .dual_stack = true});
```

## TCP 客户端

```cpp
// 数值地址：直接连接
auto parsed = net::Endpoint::parse("127.0.0.1:8080");
if (!parsed) co_return muxio::fail(parsed.error());
auto stream = co_await net::connect(*parsed);

// 主机名：在阻塞池解析，所有地址并发竞速，第一个成功者胜出
auto stream2 = co_await net::connect("example.com", 80);
auto stream3 = co_await net::connect("localhost:8080");
```

`connect` 的失败可能来自解析（`resolve_errc`）或套接字（`std::errc`）。竞速中失败的连接会被取消并排空，不会泄漏。

### 读写

```cpp
std::array<char, 4096> buffer{};
auto n = co_await stream.read(buffer.data(), buffer.size());  // 可能短读
if (n && *n > 0) {
    auto written = co_await stream.write_all(buffer.data(), *n);
}
```

- `read` 返回本次读到的字节数，0 表示 EOF，可能少于请求长度。
- `write` 同样可能短写；通常用 `write_all`。
- `read_exactly(buffer, n)` 读满 n 字节，EOF 时返回 `no_message_available`。
- 所有异步 I/O 的 buffer/slice 以及 `write(std::string_view)` 指向的内存必须在对应的 `co_await` 完成前保持有效。不要把临时字符串直接传给惰性协程（例如 `co_await stream.write_all(make_temp())`）；先保存为局部变量。`Framed::send` 与 `connect` 已改为按值持有参数，但底层的字节缓冲区仍然遵循借用约定。
- socket 写入走 `MSG_NOSIGNAL`（有该标志的平台）或 `SO_NOSIGPIPE`，对端关闭时返回 `broken_pipe`，不会触发进程级 SIGPIPE；管道与普通 fd 不适用这一保证。
- `write_all` 拒绝 0 进展，返回 `broken_pipe` 而不是忙等。

外部非阻塞协议栈（例如 TLS）可以等待 `TcpStream::readable()`，然后由协议栈通过 `native_handle()` 自己读取密文：

```cpp
auto ready = co_await stream.readable();
if (!ready) co_return muxio::fail(ready.error());
// ready 的值为 0；现在推进外部协议栈，再由它执行非阻塞 recv。
```

`readable()` 返回 `task<expected<size_t, error_code>>`，只给出就绪提示，不读取数据、不消费 `SO_ERROR`，成功值始终为 `0`。数据可读、EOF、挂断或 socket 错误都会唤醒等待；后续非阻塞 `recv` 负责判断有数据、返回 0、再次遇到 would-block 或报告具体 socket 错误。部分读取后若还有数据，再次等待也会检查当前就绪状态，不依赖新的边沿。

同一连接只能有一个读侧协议所有者。不要让 Muxio 的 `read*()` 与外部 `recv` 并发，也不要在一个读操作挂起时从另一处消费该 socket；io_uring 和 IOCP 允许一些后端层面的并发组合，无法替外部协议栈阻止数据竞争。需要外部协议栈读写时，使用 `readable()` + 该协议栈自己的非阻塞读循环，不要再为 `stream.native_handle()` 创建 `FdWatch`。它复用流的 socket 状态；epoll/kqueue 不会为同一 fd 再创建第二个持久注册，Windows 走 Runtime 集中的 `WSAPoll` helper。

### 全双工与 split

读写等待者相互独立，同一个 stream 可以并发全双工。需要把两半交给不同任务时：

```cpp
auto [reader, writer] = std::move(stream).split();

auto reader_task = muxio::spawn(consume(std::move(reader)));
if (!reader_task) co_return muxio::fail(reader_task.error());
auto writer_task = muxio::spawn(produce(std::move(writer)));
if (!writer_task) {
    reader_task->cancel();
    (void)co_await std::move(*reader_task);
    co_return muxio::fail(writer_task.error());
}
// std::move(*reader_task) / std::move(*writer_task) 才是真正的 JoinHandle
```

两半共享底层 socket 状态；仍然是**一个协程拥有一半**，不要在同一半上并发发起同方向操作（见后端差异）。

### 分散/聚集 I/O

```cpp
std::string_view header = "HTTP/1.1 200 OK\r\n\r\n";
std::string_view body = payload;

std::array<net::IoSlice, 2> parts{{
    {header.data(), header.size()},
    {body.data(), body.size()},
}};
auto sent = co_await stream.writev(parts);
```

单次最多 `max_iovecs`（64）个缓冲区；超过会返回 `invalid_argument`，库不会为系统调用临时分配数组。`readv` 使用 `IoSliceMut`。

### 套接字选项

```cpp
stream.set_nodelay(true);
stream.set_keepalive(true);                       // 或 KeepAliveOptions{...}
stream.set_linger(true, 5);
stream.set_recv_buffer_size(1 << 20);
stream.set_send_buffer_size(1 << 20);
stream.shutdown(net::ShutdownMode::write);
auto peer = stream.peer_endpoint();
```

`TcpStream`、`UdpSocket`、`UnixStream` 都提供缓冲区大小设置；上述其余选项是 TCP 专属。

## UDP

```cpp
auto server = net::UdpSocket::bind(net::Ipv4Endpoint::loopback(0));
auto client = net::UdpSocket::bind(net::Ipv4Endpoint::loopback(0));
if (!server || !client) co_return muxio::fail(std::errc::address_not_available);

auto sent = co_await client->send_to("ping", server->local_endpoint());
if (!sent) co_return muxio::fail(sent.error());

std::array<char, 64> datagram{};
auto received = co_await server->recv_from(datagram.data(), datagram.size());
// received->first = 字节数, received->second = 对端 Endpoint

auto replied = co_await server->send_to("pong", received->second);
```

连接式 UDP 先 `connect(endpoint)`，之后用 `send` / `recv`。`set_broadcast(true)` 打开广播。每个数据报都携带对端地址，`recv_from` 返回 `pair<size_t, Endpoint>`。

## Unix 域套接字（POSIX）

```cpp
auto listener = net::UnixListener::bind(*net::UnixEndpoint::parse("/tmp/app.sock"));
auto client = co_await net::connect(*net::UnixEndpoint::parse("/tmp/app.sock"));
```

`UnixStream`、`UnixListener`、`UnixDatagram` 与 IP 版本一一对应，读写、`split`、vectored I/O 的行为相同。抽象命名空间写成 `@name`。

## 名称解析

```cpp
auto resolved = co_await net::resolve("localhost", 80);
// expected<vector<Endpoint>, error_code>
```

- 解析在阻塞池上执行，不占用调度器 worker。
- `connect(host, port)` 会对所有返回地址并发竞速。
- 解析错误使用独立分类：`host_not_found`、`temporary_failure`、`service_not_found`。

## 缓冲与帧

### BufReader / BufWriter

流本身不隐藏缓冲；缓冲是显式装饰器：

```cpp
muxio::io::BufReader<net::TcpStream> reader{std::move(stream)};
auto line = co_await reader.read_line();      // 含 '\n'
auto exact = co_await reader.read_exactly(buffer.data(), 4);
```

```cpp
muxio::io::BufWriter<net::TcpStream> writer{std::move(stream)};
auto staged = co_await writer.write_all("small chunk");
auto flushed = co_await writer.flush();       // 必须显式 flush
```

`BufWriter` 的析构函数**不会** flush（析构里不能 `co_await`）。忘记 flush 会丢数据。

### Framed 与编解码器

```cpp
muxio::io::Framed<net::TcpStream, muxio::io::LinesCodec> framed{std::move(stream)};

auto line = co_await framed.next();           // expected<string, error_code>
if (line) {
    auto echoed = co_await framed.send(*line);
}
```

- `next()` 从内部缓冲解出完整帧；一次读取里的多帧不会产生额外系统调用。
- EOF 返回 `no_message_available`。
- `send()` 编码并写完整个帧，仅在底层可写时可用。
- `into_inner()` 取回流，但会丢弃编解码器缓冲中尚未消费的字节。

内置编解码器：

| 类型 | 格式 | 默认上限 |
| --- | --- | --- |
| `LinesCodec` | LF/CRLF 行，编码时写 LF | 64 KiB |
| `LengthDelimitedCodec` | 大端 32 位长度前缀 + payload | 8 MiB |

自定义协议只需满足 `Codec` concept：

```cpp
struct MyCodec {
    using value_type = MyFrame;

    std::expected<std::optional<MyFrame>, muxio::error_code>
    decode(std::string& buffer) const;

    muxio::status<muxio::error_code>
    encode(const MyFrame& frame, std::string& out) const;
};
```

`decode` 消费恰好一个完整帧，或返回 `std::nullopt` 表示需要更多字节；`encode` 向 `out` 追加一个线上帧。

## 原生句柄与外部驱动

`io::Fd` 与 `io::FdWatch` 共用一层原生句柄包装，不要求第三方驱动使用 Muxio 的网络流或协议层：

| 接口 | 作用 |
| --- | --- |
| `pal::NativeHandle` | POSIX 编译为 `int`，Windows 编译为 `HANDLE` |
| `pal::HandleKind::native` / `socket` | 指定原生资源的操作与关闭方式；默认 `native` |
| `pal::from_socket` / `to_socket` | 原生 socket 与统一句柄之间的无截断转换 |
| `io::Fd` | 接管句柄所有权，提供异步读写与关闭 |
| `io::FdWatch` | 借用句柄，只等待就绪，不接管资源 |

平台差异在 PAL 和 I/O 后端处理，调度器仍只处理 `Runnable` / `Waker`。统一表示不意味着任意资源都支持读写：不支持的资源与操作组合返回 `operation_not_supported`。

### 拥有型 Fd

```cpp
// native_handle 的所有权交给 Fd；析构或 reset() 负责关闭。
muxio::io::Fd fd{native_handle, muxio::pal::HandleKind::native};
auto n = co_await fd.read(buffer.data(), buffer.size());
```

POSIX 可以接管非阻塞管道、socket 等描述符。Windows 的 `native` 读写初期支持**以 `FILE_FLAG_OVERLAPPED` 创建/打开的字节模式命名管道**，`socket` 支持重叠 socket I/O；文件的偏移读写继续使用 `muxio::fs`。事件等非字节流句柄可由 Fd 持有并关闭，但不能进行读写。

接管异步可用句柄是调用者的前置条件：POSIX 读写必须非阻塞；Windows 管道和 socket 必须支持 overlapped，不能已关联其他 IOCP，也不能启用会抑制所需完成包的通知设置。框架不替外部驱动修改这些设置，不承诺检测所有前置条件误用。Windows 管道操作不使用普通文件偏移。

`close()` / `reset()` 先停止提交，再取消并退役待决操作，最后关闭资源；完成后才可安全复用原生句柄。io_uring 和 IOCP 必须等到真实完成及其最终唤醒退役，不把发出取消请求当成取消完成。与取消竞态的成功读写仍返回已完成的字节数。对象访问需外部同步，但已经取得的单次读写 awaiter 可以与其他线程的关闭并发；缓冲区必须保留至等待完成。

### 借用型 FdWatch

`muxio::io::FdWatch` 用于将外部非阻塞驱动接入 Runtime：驱动负责协议和原生读写，Muxio 只等待就绪。它不包含数据库或 TLS 适配，也不接管描述符所有权。

socket 已由 `TcpStream` 持有时，外部协议栈应使用 `TcpStream::readable()`；不要在同一个 fd 上再创建 `FdWatch`。独立拥有的原生 socket 才使用这里的 `FdWatch`。

```cpp
#include <muxio/io/fd_watch.hpp>

namespace io = muxio::io;

// native_socket 仍由外部驱动拥有；创建时固定允许等待的方向。
io::FdWatch watch{muxio::pal::from_socket(native_socket),
    io::Interest::readable | io::Interest::writable,
    muxio::pal::HandleKind::socket};

auto ready = co_await watch.wait(io::Interest::readable);
if (!ready) co_return muxio::fail(ready.error());
// 再次推进驱动：就绪不保证操作成功，也不会替驱动消费数据。

watch.reset(); // 注销并等待事件退役，不关闭 native_socket
```

### 等待与结果

- `wait(Interest)` 产生 `expected<ReadyEvents, error_code>`。`readable | writable` 表示**任一**方向就绪，不是等待两个方向同时满足。
- `ReadyEvents` 是位掩码，包含 `readable`、`writable`、`error`、`hangup`。错误和挂断是供驱动处理的提示；挂断时仍可能有未读取的数据。
- 同一个 Watch 最多一个逻辑等待，第二个并发等待返回 `operation_in_progress`。它不是 stream 的 `split()`，不提供两个独立等待槽。
- 空掩码、未知位以及超出创建时允许方向的请求返回 `invalid_argument`；空对象或 moved-from 对象返回 `bad_file_descriptor`。在 `reset()` 前取得、之后才执行的等待返回 `operation_canceled`；在 `reset()` 后新建的等待返回 `bad_file_descriptor`。
- 首次等待绑定 Runtime，不允许换到另一个 Runtime。绑定不因一次 `block_on` 结束而解除。
- 重复等待会重新检查就绪；部分读取后仍有数据，或 socket 持续可写时，不要求驱动等待一个新的边沿。
- 超时复用 `muxio::timeout`：先用普通 `task<expected<ReadyEvents, error_code>>` 包装一次等待，再组合。超时或任务取消只取消等待，不会关闭 fd 或停止外部协议操作。

### 生命周期

`FdWatch` 可移动、不可复制。它拥有注册资源，**不关闭、复制 fd，也不改变阻塞模式等属性**；原生非阻塞操作及其错误解释由外部驱动负责。

调用者必须按这个顺序清理：

1. 调用 `reset()` 或销毁 Watch，等待注册/内核请求退役；挂起等待得到取消结果。
2. 确保使用外部驱动的任务不再访问其状态。
3. 关闭、替换 fd 或销毁外部驱动。

不要先关闭 fd 再注销：fd 数字可能立即复用，框架无法从数字判断它是否还是原来的对象。也不要为同一个 Runtime 中的同一 fd 创建竞争性的注册，或同时交给拥有型 `io::Fd` / 网络流操作。

已经获得的等待操作可以与其他线程的 `reset()` 并发；创建等待、移动及析构 Watch 对象本身仍需调用者同步。任务取消后可以在同一 Runtime 中重新等待尚未 reset 的 Watch。空闲 Watch 可以比 Runtime 活得更久，其后续析构不会访问已销毁的事件循环；这不允许在任务仍执行时并发销毁 Runtime。

此能力支持 Linux epoll / io_uring、macOS/BSD kqueue 与 Windows socket。POSIX 可等待后端支持的管道等原生描述符；Windows 只有 `HandleKind::socket` 提供可读/可写等待，普通 `HANDLE` 的这类等待返回 `operation_not_supported`，不把对象的 signaled 状态冒充可读写。完整的跨平台、无第三方依赖示例：`examples/example_fd_watch.cpp`（`xmake run example_fd_watch`）。

Windows 后端在首次需要挂起时惰性启动一个 Runtime 所有的 `WSAPoll` 等待线程，集中等待多个 socket，不为每个连接创建线程，也不阻塞调度 worker。等待有线性扫描成本，挂起提交和取消会获取该 Runtime 的等待器锁；立即就绪的探测不走这条路径。通知、取消和注销通过控制 socket 唤醒并完成退役；控制通知丢失时由 100 ms 的轮询超时兜底，因此存在周期性唤醒和额外退役延迟。它不调用 `WSAEventSelect`，不改变阻塞模式、原有网络事件订阅或第三方 IOCP 关联，也不读取数据或消费 `SO_ERROR`。当前系统的就绪结果只是重试提示，连接成功与失败仍由第三方驱动判断。

epoll/kqueue 会拒绝与现有拥有型句柄竞争同一 fd 的注册；完成后端只检查多个 Watch 之间的重复借用，不检测与普通网络完成请求的混用。无论后端如何，适配层都应保证同一连接只有一个协议状态机负责推进。

## I/O 后端

| 平台 | 后端 | 选择方式 |
| --- | --- | --- |
| Linux 默认 | epoll 持久就绪 | 自动 |
| Linux 可选 | io_uring 完成队列 | `xmake f --io_driver=uring` |
| macOS / BSD | kqueue 持久过滤器 | 自动 |
| Windows | IOCP + Winsock2 | 自动 |

行为差异：

- **epoll / kqueue**：描述符在整个生命周期内只注册一次，读写兴趣都常驻，稳态操作不产生注册系统调用。同一方向上的第二个并发操作返回 `operation_in_progress`。
- **io_uring / IOCP**：每个操作提交一个完成请求，可以同时有多个在途请求；但一个 stream 仍应只由一个协程（或 `split()` 后的两半）拥有。

## 容易踩的坑

1. **忘记 `write_all`**：`write` 可能只写一部分。
2. **在 `read` 返回 0 时继续循环**：那是 EOF，应退出。
3. **同一方向并发操作**：epoll/kqueue 下会得到 `operation_in_progress`。
4. **混用原始读和 `BufReader`**：缓冲装饰器拥有自己的字节，混用会丢数据。
5. **忘记 flush BufWriter**。
6. **忽略 SIGPIPE**：向已关闭的对端写入时，POSIX 默认可能终止进程；示例服务器会 `signal(SIGPIPE, SIG_IGN)`，让错误以 `EPIPE` 返回。
