# Muxio

A dependency-free, header-only C++23 async runtime. Stackless coroutines,
completion-oriented I/O, and a design that keeps the hot path free of
allocations, locks and unnecessary syscalls.

## Status

**M2 complete** — coroutine core + single-threaded executor + timers + epoll TCP.

| Deliverable | State |
| --- | --- |
| `task<T>` (lazy, symmetric transfer) | done |
| `Waker` (16-byte POD) | done |
| Single-thread executor + intrusive run queue | done |
| Timer queue (indexed min-heap, O(log n) cancel) | done |
| `block_on` / `spawn` / `detach` | done |
| `sleep_for` / `sleep_until` / `timeout` | done |
| Linux epoll driver integrated with the idle executor | done |
| Nonblocking TCP bind / accept / connect | done |
| `read` / `read_exactly` / `write_all` / `read_until` | done |
| `std::expected`-based error handling, no exceptions | done |
| Concepts for every template boundary | done |

Not yet implemented: multi-core work stealing, io_uring, arena
frame allocation, structured concurrency, channels, mutexes, cancellation
tokens, Windows.

## Design decisions

* **C++23, no exceptions.** Every fallible operation returns
  `std::expected<T, std::error_code>`. The library is built with
  `-fno-exceptions`; `MUXIO_CO_TRY` short-circuits error propagation.
* **`std::expected` / `std::optional` / `std::error_code`** instead of custom
  result types. `task<T>`'s result is `std::expected<T, error_code>`.
* **Concepts everywhere.** `Awaiter`, `Awaitable`, `PromiseWithWaker`,
  `PromiseWithExecutor`, `Scheduler` constrain every template boundary, so
  misuse produces a readable constraint failure instead of a template avalanche.
* **Lazy tasks.** `initial_suspend` is `suspend_always`; nothing runs until the
  task is awaited or spawned.
* **Symmetric transfer.** `final_suspend` tail-resumes the continuation, so the
  "child finished → parent continues" path never touches the scheduler.
* **Intrusive scheduling.** The promise *is* a `Runnable`; waking a task is a
  pointer push onto the run queue. No allocation, no virtual dispatch.
* **Detached tasks** enqueue a `Reaper` (also embedded in the frame) instead of
  destroying themselves from inside `final_suspend`.

## Layout

```
include/muxio/
  core/   config.hpp error.hpp waker.hpp clock.hpp runnable.hpp concepts.hpp
  sched/  timer.hpp executor.hpp
  io/     backend.hpp net/{endpoint,socket,tcp}.hpp
          backend/epoll/{driver,socket}.hpp backend/posix_socket.hpp
  pal/    socket.hpp posix/socket.hpp
  coro/   task.hpp
  api/    runtime.hpp
  muxio.hpp
test/     xmake.lua coro_runtime.cpp tcp_io.cpp
bench/    bench_poll.cpp bench_io.cpp
```

## Usage

```cpp
#include <muxio/muxio.hpp>

muxio::task<int> fetch() {
    co_await muxio::sleep_for(std::chrono::milliseconds{10});
    co_return 42;
}

int main() {
    auto r = muxio::block_on(fetch());   // std::expected<int, std::error_code>
    if (!r) return 1;
    return *r == 42 ? 0 : 1;
}
```

Error propagation:

```cpp
muxio::task<int> pipeline() {
    auto a = co_await step_one();
    MUXIO_CO_TRY(a);          // co_return muxio::fail(a.error()) on failure
    co_return *a + 1;
}
```

`task<void>` reports success with `co_return {};` and failure with
`co_return muxio::fail(ec);`.

## TCP networking

```cpp
muxio::task<void> client() {
    auto connected = co_await muxio::io::net::connect("127.0.0.1:8080");
    MUXIO_CO_TRY(connected);
    auto sent = co_await connected->write_all("hello\n");
    MUXIO_CO_TRY(sent);
    auto reply = co_await connected->read_until('\n');
    MUXIO_CO_TRY(reply);
    co_return {};
}
```

Networking lives in `muxio::io::net`: `TcpStream`, `TcpListener`, `Endpoint`,
`Socket`, and `connect`. Public TCP code includes no operating-system socket
headers. `io/backend.hpp` selects the completion backend; `pal/socket.hpp`
selects native socket creation, ownership, addressing and error conversion.
A new IOCP backend supplies the same `submit_read/write/accept/connect`
operations and driver interface without changing network call sites.

`TcpListener::bind(0)` binds an ephemeral loopback port; `local_port()` returns
the selected port. `accept()` produces a move-only `TcpStream`. `read()` returns
zero for EOF; `read_exactly()` and `read_until()` report an error on premature
EOF. `write_all()` retries short writes until the entire buffer is sent.

The current backend is Linux-only and uses numeric IPv4 `host:port` endpoints. DNS resolution,
IPv6, multi-core I/O and io_uring are later milestones. The executor is
single-threaded; TCP objects and their awaitables must not be used concurrently
from multiple threads.

## Build

Requires GCC 13+ (or clang with libc++). clang + libstdc++ cannot provide
`std::expected` because libstdc++ gates it on `__cpp_concepts >= 202002L`.

```sh
xmake test -v
xmake run muxio_bench
xmake run muxio_bench_io
```

Or directly:

```sh
g++ -std=c++23 -Iinclude -fno-exceptions -O2 test/coro_runtime.cpp -o test_m1 && ./test_m1
g++ -std=c++23 -Iinclude -fno-exceptions -O2 bench/bench_poll.cpp -o bench_poll && ./bench_poll
```

## Benchmarks (GCC 13, -O2, x86_64)

| Path | Cost |
| --- | --- |
| baseline indirect call | ~0.7 ns |
| resume + suspend | ~1.4 ns |
| wake + schedule + resume | ~3.5 ns |
| frame create + destroy (malloc) | ~7.8 ns |

Frame allocation is the obvious next target: the M4 arena replaces the
`operator new` path to push this under 20 ns.

## Known limitations

* Single-threaded executor only; no work stealing yet.
* Linux epoll only; io_uring and other platform drivers land in later milestones.
* `timeout` cancels via frame destruction; a general cancellation token is M5.
* Coroutine frame allocation still goes through the global allocator.
