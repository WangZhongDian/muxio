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

The TCP example is a long-running echo server on the numeric IPv4/epoll backend
(Linux only). It keeps accepting connections until interrupted:

```sh
xmake run example_tcp_echo                 # listens on 127.0.0.1:8080
xmake run example_tcp_echo 127.0.0.1:9000  # or an explicit host:port
```

From another terminal, connect to it; every byte is echoed back:

```sh
nc 127.0.0.1 8080
```

Press Ctrl-C in the server terminal to stop it.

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
| `example_tcp_echo.cpp` | A long-running TCP echo server: bind, accept loop, and detached per-connection echo |
| `example_custom_awaitable.cpp` | A public-API awaiter awakened by another thread |
| `example_custom_scheduler.cpp` | Supplying a scheduler policy to `Runtime` |

## Examples versus tests

Examples answer “how do I use this feature?” with a short happy-path program.
Tests answer “does this remain correct?” with boundary cases, cancellation
races, close semantics, scheduler variants, and sanitizer coverage. The
examples deliberately do not duplicate that test machinery.
