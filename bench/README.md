# Muxio Benchmarks & Stress Tests

This directory contains micro-benchmarks, memory footprint profilers, and high-concurrency stress tests for Muxio. Its build configuration lives in [`bench/xmake.lua`](xmake.lua) and is included by the root [`xmake.lua`](../xmake.lua).

## Build and run

Configure in `release` mode and build all benchmark targets:

```sh
xmake f -m release -y
xmake build muxio_bench*
```

Run individual benchmark or stress suites:

```sh
xmake run muxio_bench_memory      # 10,000 / 100,000 coroutine memory footprint & scaling
xmake run muxio_bench_sched       # 10k spawn/join, 50k detached, 10k x 100 yield storm, foreign injection
xmake run muxio_bench_timer       # 10k concurrent timers, staggered min-heap & O(log n) cancellation storm
xmake run muxio_bench_sync        # Mutex, Semaphore, RwLock, Event (10k broadcast), Lazy (10k single-flight)
xmake run muxio_bench_channel     # Oneshot (10k pairs) & bounded MPSC (SPSC + 1k/10k-producer fan-in)
xmake run muxio_bench_tcp_stress  # Concurrent TCP echo (64 conns), bulk streaming (GB/s) & connection churn
xmake run muxio_bench             # Raw poll/suspend, single-task yield loop & frame create/destroy
xmake run muxio_bench_chain       # Per-node flow pipeline overhead vs hand-written coroutine
xmake run muxio_bench_io          # Single-connection 1-byte TCP loopback round-trip latency
```

## Target index

| Target | Source | Focus |
| --- | --- | --- |
| `muxio_bench_memory` | `bench_memory.cpp` | Exact byte-level heap accounting (`operator new`/`delete` + `malloc_usable_size` + `/proc/self/status` `VmRSS`/`VmHWM`) for 10,000 and 100,000 coroutines: unspawned frames, active spawned tasks, detached tasks, armed timers, mutex waiters, pooled frame allocation, and zero-allocation wakeup verification |
| `muxio_bench_sched` | `bench_sched.cpp` | 10,000-coroutine `spawn` + `JoinHandle` wave, 10,000 / 50,000 `detach` storm, 10,000 concurrent coroutines x 100 yields (1,000,000 switches), 10,000-deep symmetric transfer call chain, and multi-thread `RuntimeHandle` external injection across `LocalRuntime` and `WorkStealingScheduler` |
| `muxio_bench_timer` | `bench_timer.cpp` | 10,000 simultaneous timers (same-deadline and scrambled deadlines), 10,000-timer O(log n) indexed min-heap cancellation storm, and `timeout()` fast-path arm/disarm vs expiration storm |
| `muxio_bench_sync` | `bench_sync.cpp` | `sync::Mutex` uncontended & 10,000-waiter contention, `sync::Semaphore` 10,000-task concurrency limiter, `sync::RwLock` 95/5 read-heavy & 50/50 write-heavy contention, `sync::Event` 10,000-waiter thundering-herd broadcast, and `sync::Lazy<T>` 10,000-caller single-flight initialization |
| `muxio_bench_channel` | `bench_channel.cpp` | 10,000 `channel::oneshot` pairs, `channel::mpsc` bounded SPSC streaming across capacities (1, 64, 1024), and 1,000 / 10,000 concurrent producer fan-in under backpressure |
| `muxio_bench_tcp_stress` | `bench_tcp_stress.cpp` | Multi-connection concurrent TCP echo stress (64 connections x 128 rounds), 64 MB loopback bulk streaming bandwidth, and 256 short-lived connection churn cycles (Linux epoll or io_uring) |
| `muxio_bench` | `bench_poll.cpp` | Baseline indirect call, raw coroutine `resume` + `suspend`, single-coroutine `yield_now` loop, and empty frame create/destroy latency |
| `muxio_bench_chain` | `bench_chain.cpp` | Three-stage `flow(...)` pipeline overhead compared against an equivalent hand-written coroutine body |
| `muxio_bench_io` | `bench_io.cpp` | 1-byte TCP ping-pong round-trip latency on loopback |
