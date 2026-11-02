# Muxio

Dependency-free, header-only C++23 asynchronous runtime built on stackless
coroutines. Intrusive scheduling keeps task wakeups allocation-free.

## Scheduler architecture

`Runtime<Scheduler>` owns task lifetime and event services. The scheduler policy
owns queues, worker threads, work distribution and idle wakeups. Coroutine types
are independent of the selected policy.

```text
task<T> / Waker
       |
RuntimeContext                 stable, type-erased task boundary
       |
Runtime<Scheduler>             lifetime, configuration, event services
       |
       +-- LocalScheduler      calling-thread FIFO and inline reactor
       |
       +-- WorkStealingScheduler
       |      per-worker bounded Chase-Lev deques
       |      lock-free global injection queue
       |      local LIFO with fairness slots, remote FIFO stealing
       |
       +-- user Scheduler      custom queues and execution policy

EventLoop                      sole owner of timers and the I/O driver
                               lock-free, allocation-free command submission
```

`LocalScheduler` runs tasks, timers and I/O on the thread calling `block_on`;
its ready queue is FIFO and it creates no worker or reactor thread. Foreign
threads use a separate MPSC submission/wake lane and eventfd notification, never
the owner-only local queue, so cross-thread wakes and external submissions are
supported while the runtime is active.

The default is cooperative M:N work stealing. `worker_threads = 0` selects
`std::thread::hardware_concurrency()`, falling back to one worker when the value
cannot be detected. This count includes the caller as worker zero; other workers
are spawned for the duration of `run`, and a separate reactor thread handles
timers and I/O. Owners normally pop local work LIFO for locality, but every 16
turns include separate injection-queue and oldest-local-work slots so busy
producers or repeatedly yielding tasks cannot starve peers. Thieves steal FIFO.

C++ stackless coroutines suspend cooperatively. The runtime does not preempt a
CPU loop that never reaches a suspension point. Use a checked yield to cooperate:

```cpp
MUXIO_CO_TRY(co_await muxio::yield_now());
```

## Usage

Default multi-core runtime:

```cpp
#include <muxio/muxio.hpp>

muxio::task<muxio::expected<int, muxio::error_code>> fetch() {
    MUXIO_CO_TRY(co_await muxio::sleep_for(std::chrono::milliseconds{10}));
    co_return 42;
}

int main() {
    auto result = muxio::block_on(fetch());
    if (!result || !*result) return 1;
    return **result == 42 ? 0 : 1;
}
```

Configured worker count:

```cpp
muxio::DefaultRuntime runtime{
    muxio::WorkStealingOptions{
        .worker_threads = 4,
        .local_queue_capacity = 256,
    }
};
auto result = runtime.block_on(fetch());
```

Explicit single-thread execution:

```cpp
muxio::LocalRuntime runtime;
auto result = runtime.block_on(fetch()); // no worker or reactor thread
```

A custom policy satisfies `Scheduler` by providing `schedule(Runnable*)`,
`run(RuntimeContext&)`, and a `background_events` boolean. It is selected when
the Runtime is created, not changed while tasks are running:

```cpp
struct MyScheduler : muxio::LocalScheduler {};
muxio::Runtime<MyScheduler> runtime;
auto result = runtime.block_on(fetch());
```

## Examples

The `examples/` directory contains short, standalone demonstrations of the
public API. Each file focuses on one feature and prints the important steps;
they intentionally avoid the stress loops, race orchestration, and exhaustive
assertions used by `test/`.

Build one example by target name, for example:

```sh
xmake build example_task_basics
xmake run example_task_basics
```

See [`examples/README.md`](examples/README.md) for the complete index.

A Runtime is reusable for sequential `block_on` calls, but is not concurrently
callable: do not run concurrent `block_on` calls or destroy a Runtime while
`block_on` is active. `block_on` finishes at per-call quiescence, after all
accepted tasks—including detached work—and their scheduled cleanup have drained.
It leaves no persistent workers. This is not a general structured-concurrency
scope: root completion does not automatically cancel children, and detached
children must not retain references to root-scope state that has already been
destroyed.

## Tasks, joining, and runtime boundaries

- `task<T>` is lazy and move-only; `co_await task<T>` produces `T` directly.
  Errors are explicit in the task value, for example
  `task<std::expected<T, E>>`; system APIs spell their standard error result as
  `task<muxio::expected<T, muxio::error_code>>`, while user APIs may choose any
  error type `E`.
- `spawn(task)` returns a move-only `JoinHandle<T>`; `detach(task)` relinquishes
  join ownership without cancelling the task.
- Both `co_await handle` and `co_await std::move(handle)` consume the handle.
  Awaiting an already completed handle still returns its stored result or error;
  `done()` is only a completion query, and `cancel()` after completion is a no-op.
- Dropping a `JoinHandle` or its awaiter requests cooperative cancellation and
  orphans the child. Runtime tracking continues until that child actually exits.
- `abort()` is the explicit abrupt alternative: it requests frame teardown
  without resuming the body for cooperative cleanup. Frame destructors still
  run, but this is unsafe for user state that requires orderly cleanup.

The free `spawn` and `detach` functions use the active runtime context and
report admission failures explicitly. Outside an active runtime, or when
admission is rejected, they return `std::errc::operation_not_permitted` or the
underlying admission error; the rejected task is destroyed by the API.

`runtime.handle()` returns a copyable, type-erased `RuntimeHandle`. Its
`spawn(task)` and `spawn_detached(task)` are the fallible external admission
APIs, usable while an active `block_on` is running. A default/empty handle, an
inactive runtime between runs, or a stopped/destroyed runtime rejects submission
with `std::errc::operation_not_permitted`. Foreign submissions rejected during
shutdown/draining return `std::errc::operation_canceled`.

`Runtime::shutdown()` and `RuntimeHandle::shutdown()` stop new foreign admission
but let accepted work finish, including nested and detached cleanup submitted
by already-admitted runtime tasks during draining. The next `block_on` reopens
a reusable Runtime. Handles retain only a shared admission controller, not the
scheduler or event services; dereferencing a handle never keeps those services
alive, and calls after Runtime destruction fail without accessing them.

`task<void>` is the valueless success form and uses `co_return {};`. A task
that can fail must carry that error explicitly, for example
`task<muxio::expected<T, muxio::error_code>>` or
  `task<muxio::status<muxio::error_code>>`; system APIs use the explicit
  `muxio::error_code` error type, while user APIs may choose any `E`. Return
  failures with
`co_return muxio::fail(ec);`. `MUXIO_CO_TRY(expr)` is valid only when the
enclosing task returns an expected/status value, and propagates the error from
that enclosing task. It does not unwrap errors from plain `task<T>`.

## Cooperative cancellation and timeout

`JoinHandle::cancel()` publishes a sticky task-local request; it does not throw
or forcibly resume arbitrary code. Built-in timer, yield, synchronization, and
socket checkpoints roll back their pending operation, resume the coroutine, and
return `std::errc::operation_canceled`. The body then decides whether to handle
the error, perform cleanup, or propagate it. A handled cancellation does not
overwrite a child's eventual successful result.

`sleep_for`, `sleep_until`, `yield_now`, and `cancellation_point()` all await to
`muxio::status<muxio::error_code>`; check or propagate that result rather than
  discarding it. System APIs use this explicit error type; user APIs may choose
  any error type `E`.

`co_await cancellation_shield()` returns a move-only, task-local RAII mask. It
can remain alive across asynchronous cleanup, allowing built-in operations to
complete despite the sticky request. Dropping the last mask re-enables delivery;
it does not clear the request. Use an explicit checkpoint after cleanup when
cancellation should be observed:

```cpp
muxio::task<muxio::status<muxio::error_code>> cleanup() {
    {
        auto shield = co_await muxio::cancellation_shield();
        MUXIO_CO_TRY(co_await muxio::sleep_for(std::chrono::milliseconds{1}));
    }
    MUXIO_CO_TRY(co_await muxio::cancellation_point());
    co_return {};
}
```

Joining is also a cancellation barrier: cancelling a parent requests child
cancellation and waits for actual child exit before resuming the parent.
Likewise, `timeout(duration, inner)` cancels and joins `inner` on expiration, and
only then returns `std::errc::timed_out`. Parent cancellation waits for the same
cleanup and returns `operation_canceled`. A CPU loop, blocking call, or custom
awaiter that never observes cancellation is uncooperative: it can delay join,
timeout, and `block_on` indefinitely.

## Synchronization

`muxio::sync` provides:

- `Mutex`: fair FIFO, non-recursive asynchronous locking and `try_lock`, with
  move-only RAII `MutexGuard`.
- `Semaphore`: counting permits, asynchronous single-permit acquisition,
  `try_acquire`, and `release(count)`, with RAII `Permit`.
- `RwLock`: writer-preferring asynchronous read/write locking and nonblocking
  try-variants, with RAII `ReadGuard` and `WriteGuard`.
- `Event`: manual-reset `set`/`reset` and cancellable waits for current waiters.
- `OnceFlag`: one-shot initialization coordination through
  `claim`/`wait`/`complete`/`abort`; a successful claimant must finish or abort
  its attempt. Cancelling a waiter does not cancel the initializer.
- `Lazy<T>`: one asynchronous initializer at a time, permanent caching of
  success, and retry after failure or cancellation. `Lazy<void>` is forbidden.
  Its factory must return either `task<T>` for an infallible initializer or
  `task<muxio::expected<T, muxio::error_code>>` for an initializer with the
  runtime's `muxio::error_code` result. `Lazy` does not accept arbitrary error
  types or other awaitable/result shapes. Results are
  `std::reference_wrapper<T>`.

Primitive state, notification, and waiter cancellation are internally
synchronized for multi-worker use. Awaitable cancellation rolls back queued or
granted authorization and reports `operation_canceled`. On Local, foreign
notifications use the runtime's external MPSC/eventfd lane while it is active.

Primitives are non-copyable and non-movable and must outlive every awaiter,
guard, permit, and concurrent operation referring to them. Guards and permits
release on destruction. References returned by `Lazy` must not outlive the
`Lazy`; access to the referenced value does not synchronize subsequent mutation
of `T`.

## TCP networking

`muxio::io::net` provides nonblocking TCP bind/accept/connect and asynchronous
read/write helpers. Linux uses epoll. The EventLoop exclusively owns its driver
and timer heap; registration and cancellation travel through intrusive MPSC
commands. The scheduler hot path does not take an I/O mutex.

```cpp
muxio::task<muxio::status<muxio::error_code>> client() {
    auto connected = co_await muxio::io::net::connect("127.0.0.1:8080");
    MUXIO_CO_TRY(connected);
    auto sent = co_await connected->write_all("hello\n");
    MUXIO_CO_TRY(sent);
    co_return {};
}
```

The current networking backend supports numeric IPv4 `host:port` endpoints.
DNS, IPv6, io_uring and other platforms are separate milestones. The epoll
backend currently permits only one outstanding asynchronous operation per file
descriptor; concurrent operations on one stream or listener, including a read
and a write, are not supported.

## Layout

```text
include/muxio/
  core/     error, clock, waker, Runnable, concepts
  runtime/  RuntimeContext, execution context, EventLoop
  sched/    LocalScheduler, WorkStealingScheduler, queues, timers
  coro/     task and atomic task execution protocol
  api/      Runtime, block_on, spawn, timers, timeout
  io/       networking and platform I/O backends
  pal/      native socket ownership and system calls
  sync/     cancellation-aware synchronization primitives
test/       scheduler, coroutine, synchronization, lifecycle and TCP tests
bench/      bounded coroutine scheduling and I/O benchmarks
```

## Build and verification

C++23, GCC 13 or newer, and `-fno-exceptions` are required. Clang requires
libc++; clang with libstdc++ is not supported. Use xmake:

```sh
xmake f -m release -y
xmake build -v
xmake test -v
xmake run muxio_bench
xmake run muxio_bench_io
```

The test configuration includes scheduler, coroutine/cancellation/timeout,
synchronization (Local, one-worker, and four-worker), lifecycle, and TCP cases,
with ASan/UBSan variants. Optional ThreadSanitizer synchronization tests are
enabled at configure time:

```sh
xmake f -m release -y --sync_tsan=y
xmake build -v
xmake test -v
```

A TSan runtime or environment startup failure is not a passing test; use a
supported TSan toolchain/runtime or leave `sync_tsan` disabled. Benchmarks run
bounded workloads, and the TCP benchmark keeps its listener alive until the
server child has completed.
