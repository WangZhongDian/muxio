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
