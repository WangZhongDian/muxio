# Muxio examples

These programs are small, readable demonstrations of the public Muxio API.
Read them in any order, or start with `example_task_basics.cpp`.

## Build and run

Examples are opt-in targets so normal builds remain focused on the library and
tests:

```sh
xmake build example_task_basics
xmake run example_task_basics
```

Build all examples with:

```sh
xmake build example_*
```

`example_async_fs.cpp` writes four files concurrently, verifies them with a
second concurrent read phase, and runs a heartbeat timer that keeps ticking
while the I/O is in flight. The same program uses native `io_uring` file
completions on Linux, IOCP on Windows, and `spawn_blocking` on the remaining
backends:

```sh
xmake run example_async_fs
```

`example_observability.cpp` installs a `ManualClock` to run leases, retries and
timeouts in virtual time, then prints `RuntimeMetrics` and slow-poll counters:

```sh
xmake run example_observability
```

`example_tcp_echo`, `example_echo_chain` and `example_udp_echo` use only the
portable public network API and build on Linux, macOS and Windows.
`example_network_stack` uses Unix-domain sockets and is POSIX-only. The TCP
example is a long-running echo server on the selected I/O backend. It keeps
accepting connections until interrupted:

```sh
xmake run example_tcp_echo                 # listens on 127.0.0.1:8080
xmake run example_tcp_echo 127.0.0.1:9000  # or an explicit host:port
```

From another terminal, connect to it; every byte is echoed back:

```sh
nc 127.0.0.1 8080
```

Press Ctrl-C in the server terminal to stop it.

`example_udp_echo.cpp` demonstrates connectionless datagrams without an
external peer: it binds an ephemeral loopback UDP socket, starts an in-process
echo loop, and exchanges three datagrams. The optional argument selects the
server bind endpoint (default: an ephemeral loopback port):

```sh
xmake run example_udp_echo
xmake run example_udp_echo 127.0.0.1:9000
```

`example_echo_chain.cpp` is the same echo protocol written with `flow`-based
error-handling pipelines instead of propagation macros. It starts its own client in the same
runtime, so it prints a trace and exits on its own:

```sh
xmake run example_echo_chain                 # ephemeral loopback port
xmake run example_echo_chain 127.0.0.1:9000  # or an explicit host:port
```

Each client session is one linear chain (`connect` → send → read → verify), and
the server handler runs one chain per echo round inside its framing loop.

## Index

| Example | Shows |
| --- | --- |
| `example_task_basics.cpp` | Tasks, `block_on`, `expected`, and error propagation |
| `example_runtime_and_scheduler.cpp` | `LocalRuntime`, worker options, and runtime reuse |
| `example_timers_and_yield.cpp` | Timers and cooperative yielding |
| `example_spawn_join_detach.cpp` | Spawn, join handles, and detached work |
| `example_cancellation_and_timeout.cpp` | Cooperative cancellation, timeout, and shielding |
| `example_runtime_handle.cpp` | Foreign-thread task submission with `RuntimeHandle` |
| `example_sync_primitives.cpp` | Mutex, semaphore, rw-lock, and event |
| `example_once_and_lazy.cpp` | One-time initialization and lazy caching |
| `example_oneshot_channel.cpp` | A single-value channel |
| `example_mpsc_channel.cpp` | Bounded multi-producer channel and backpressure |
| `example_async_chain.cpp` | `flow` pipelines: `and_then`, `map_error`, `recover`, and `tap_error` |
| `example_tcp_echo.cpp` | A long-running TCP echo server: bind, accept loop, and detached per-connection echo |
| `example_echo_chain.cpp` | An echo server and client whose per-connection work uses flows, including `recover` |
| `example_custom_awaitable.cpp` | A public-API awaiter awakened by another thread |
| `example_custom_scheduler.cpp` | Supplying a scheduler policy to `Runtime` |
| `example_structured_concurrency.cpp` | `when_all`, `try_join`, `select`, `JoinSet`, and cancellation tokens |
| `example_channels.cpp` | Unbounded mpsc, watch, and broadcast channels |
| `example_network_stack.cpp` | Blocking offload, UDP, Unix sockets, DNS, and `Framed` codecs |
| `example_udp_echo.cpp` | A self-contained UDP client/server exchange with peer addresses |
| `example_async_fs.cpp` | Concurrent async file writes/reads with a heartbeat task showing the reactor stays responsive |
| `example_observability.cpp` | Virtual-time simulation with `RuntimeMetrics`, slow-poll detection and a cooperative budget |

## Examples versus tests

Examples answer “how do I use this feature?” with a short happy-path program.
Tests answer “does this remain correct?” with boundary cases, cancellation
races, close semantics, scheduler variants, and sanitizer coverage. The
examples deliberately do not duplicate that test machinery.
