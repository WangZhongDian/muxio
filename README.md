# Muxio

[![CI](https://github.com/WangZhongDian/muxio/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/WangZhongDian/muxio/actions/workflows/ci.yml)
[![Docs](https://github.com/WangZhongDian/muxio/actions/workflows/docs.yml/badge.svg?branch=main)](https://wangzhongdian.github.io/muxio/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Dependency-free, header-only C++23 asynchronous runtime built on stackless
coroutines. Intrusive scheduling keeps task wakeups allocation-free.

## Documentation

Online documentation: <https://wangzhongdian.github.io/muxio/>.

The documentation site lives in [`docs/`](docs/) and is built with VitePress:

```sh
pnpm install
pnpm docs:dev      # local preview
pnpm docs:build    # static output in docs/.vitepress/dist (base '/')
```

- [User guide](docs/guide/index.md) — installation, runtime model, tasks,
  error handling, cancellation, channels, networking and system services.
- [Contributor guide](docs/contributing/index.md) — architecture, build and
  test matrix, coding rules, task internals and I/O backend porting.

The guides are currently written in Chinese; the code, API names and build
commands are language-neutral.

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
cannot be detected. This count includes the caller as worker zero; peers are
started fallibly by `start()` or the first `block_on` and stay parked between
`block_on` sessions, so repeated runs do not recreate OS threads. A separate reactor thread handles
timers and I/O. Owners normally pop local LIFO for locality, keep a single LIFO
slot for ping-pong wakeups, and every 16 turns include separate injection-queue
and oldest-local-work slots so busy producers or repeatedly yielding tasks
cannot starve peers. Thieves steal FIFO. Waking a published task notifies one
idle worker instead of broadcasting.

C++ stackless coroutines suspend cooperatively. The runtime does not preempt a
CPU loop that never reaches a suspension point. Use a checked yield to cooperate:

```cpp
auto yielded = co_await muxio::yield_now();
if (!yielded) co_return muxio::fail(std::move(yielded).error());
```

## Usage

Default multi-core runtime:

```cpp
#include <muxio/muxio.hpp>

muxio::task<muxio::expected<int, muxio::error_code>> fetch() {
    auto slept = co_await muxio::sleep_for(std::chrono::milliseconds{10});
    if (!slept) co_return muxio::fail(std::move(slept).error());
    co_return 42;
}

int main() {
    auto result = muxio::block_on(fetch());
    if (!result) return 1;
    return *result == 42 ? 0 : 1;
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

## CMake integration

The root `CMakeLists.txt` exposes the header-only target `muxio::muxio` (CMake 3.20+).
It propagates C++23, include paths, platform system libraries and the selected
`MUXIO_IO_DRIVER` / `MUXIO_DIAGNOSTICS` macros; it does **not** force exception
flags on consumers, so set `-fno-exceptions` (MSVC: `/EHs-c-`) on your own target.

```cmake
include(FetchContent)
FetchContent_Declare(muxio
    GIT_REPOSITORY https://github.com/WangZhongDian/muxio.git
    GIT_TAG        v0.1.0
)
FetchContent_MakeAvailable(muxio)

add_executable(app main.cpp)
target_link_libraries(app PRIVATE muxio::muxio)
if(MSVC)
    target_compile_options(app PRIVATE /EHs-c-)
else()
    target_compile_options(app PRIVATE -fno-exceptions)
endif()
```

`cmake --install` (top-level builds) also installs a `find_package(muxio CONFIG)`
package. See [`docs/guide/getting-started.md`](docs/guide/getting-started.md).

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
Worker and reactor threads stay parked between runs and are reused by the next
call; they are joined when the Runtime is destroyed. This is not a general
structured-concurrency scope: root completion does not automatically cancel
children, and detached children must not retain references to root-scope state
that has already been destroyed.

## Tasks, joining, and runtime boundaries

- `task<T>` is lazy and move-only; `co_await task<T>` produces `T` directly.
  Errors are explicit in the task value, for example
  `task<std::expected<T, E>>`; system APIs spell their standard error result as
  `task<muxio::expected<T, muxio::error_code>>`, while user APIs may choose any
  error type `E`.
- `spawn(task<T>)` returns `expected<JoinHandle<T>, error_code>`; check
  admission before moving out the handle. `detach(task)` returns
  `status<error_code>` and relinquishes join ownership on success.
- Both `co_await handle` and `co_await std::move(handle)` consume the handle and
  yield the child's task value unchanged. `done()` is only a completion query,
  and `cancel()` after completion is a no-op.
- Dropping a `JoinHandle` or its awaiter requests cooperative cancellation and
  orphans the child. Runtime tracking continues until that child actually exits.
  On partial fan-out failure, cancel and join accepted children before destroying
  any local state they borrow.
- `block_on(task<T>)` is a fallible execution entry, not a transparent await:
  plain `T` becomes `expected<T, error_code>`, `void` becomes
  `status<error_code>`, and `expected<V, E>` stays `expected<V, E>`.
  For the last form, `E` must be constructible from `error_code`; no nested
  runtime `expected` is introduced.

```cpp
auto submitted = muxio::spawn(child_task());
if (!submitted) co_return muxio::fail(submitted.error());
auto child = std::move(*submitted);
auto value = co_await std::move(child); // the child's T, unchanged
```

Root tasks allocate one pooled block containing both the coroutine frame and
its `TaskControl`; nested frames reserve the same layout but reuse the parent's
control. `detail::FramePool` caches blocks per thread and size class, so a
steady spawn/finish rate does not call the system allocator.

The free `spawn` and `detach` functions use the active runtime context. Missing
runtime context or rejected admission returns an error and destroys the rejected
task. `block_on` also reports startup, invalid-root and concurrent-entry failures
in its single result. `runtime.start()` is optional: call it to observe native
worker/reactor thread or backend startup errors before submitting the root.

The first backend fault is sticky: it poisons the Runtime until destruction,
closes admission, and requests cancellation of every registered root task,
including tasks waiting on channels or events. Timer waits report the fault;
a timeout interrupted by that fault is not reported as an ordinary expiry.
Readiness backends keep servicing descriptor-removal commands while draining.
After quiescence, `block_on` returns the backend fault even if its root succeeded;
subsequent `start()` / `block_on` calls report the sticky fault.

Draining is cooperative, never forced frame destruction. Uncooperative CPU work,
foreign awaiters or shielded waits may prevent completion. Completion-backed I/O
must retain requests and buffers until safe retirement; there is no universal
recovery promise if the kernel cannot retire them. OOM, internal invariants, and
invalid/consumed join handles remain diagnosed fatal failures, not fabricated
task results.

A business-only error domain can stay inside ordinary tasks and joins; map it
explicitly at the execution entry:

```cpp
struct EntryError {
    std::variant<AppError, muxio::error_code> cause;
    explicit EntryError(AppError e) : cause(std::move(e)) {}
    explicit EntryError(muxio::error_code e) : cause(e) {}
};

auto result = runtime.block_on(
    muxio::flow(business_task()) // task<expected<Value, AppError>>
        .map_error([](AppError e) { return EntryError{std::move(e)}; })
        .run());                // expected<Value, EntryError>
// If AppError cannot be constructed from error_code, this is ill-formed:
// runtime.block_on(business_task());
```

`runtime.handle()` returns a copyable, type-erased `RuntimeHandle`. Its
`spawn(task)` and `spawn_detached(task)` are the explicitly fallible external
admission APIs, usable while an active `block_on` is running. A default/empty handle, an
inactive runtime between runs, or a stopped/destroyed runtime rejects submission
with `std::errc::operation_not_permitted`. Foreign submissions rejected during
shutdown/draining return `std::errc::operation_canceled`.

`Runtime::shutdown()` and `RuntimeHandle::shutdown()` stop new foreign admission
but let accepted work finish, including nested and detached cleanup submitted
by already-admitted runtime tasks during ordinary shutdown draining. The next
`block_on` reopens a reusable Runtime unless a sticky backend fault poisoned it. Handles retain only a shared admission controller, not the
scheduler or event services; dereferencing a handle never keeps those services
alive, and calls after Runtime destruction fail without accessing them.

`task<void>` is the valueless success form and uses `co_return {};`. A task
that can fail must carry that error explicitly, for example
`task<muxio::expected<T, muxio::error_code>>` or
  `task<muxio::status<muxio::error_code>>`; system APIs use the explicit
  `muxio::error_code` error type, while user APIs may choose any `E`. Return
  failures with `co_return muxio::fail(ec);`. In coroutine bodies, use explicit
  checks so loops, branches, joins and cleanup remain visible in the source.

### Structured concurrency

Fan-out helpers spawn each branch as an independent task, so every branch has
its own cancellation domain and each combinator is a cancellation barrier: it
does not return until every admitted branch has exited.

| Helper | Result |
| --- | --- |
| `when_all(tasks...)` | `task<tuple<Ts...>>` |
| `try_join(tasks...)` | `task<expected<tuple<Ts...>, E>>` |
| `when_any(tasks...)` | `task<variant<Ts...>>` |
| `select(factories...)` | `task<variant<...>>` |

- `when_all` runs every task and reports values in argument order. A `void`
  branch is represented by `std::monostate`, as in `when_any` and `select`;
  the same mapping applies to a `status` task value (`expected<void, E>`) in
  `try_join`.
- `try_join` requires every task to be `task<expected<Ti, E>>` with the same
  `E`. The first failure in completion order requests cooperative cancellation
  of every sibling, waits for the full barrier, and returns that error. It does
  not invent runtime errors in `E`'s domain.
- `when_any` and `select` return the winner as a `std::variant`; the
  alternative index identifies the branch. Every loser is cancelled and joined
  before the result is returned.
- `select` accepts deferred expressions. Each factory is invoked inside its own
  branch frame, so immovable awaiters (timer, channel, and I/O awaitables) are
  constructed in place and never copied or moved:

```cpp
auto raced = co_await muxio::select(
    [&] { return socket.read(buffer); },
    [&] { return muxio::sleep_for(std::chrono::seconds{1}); });
if (raced.index() == 1) { /* timeout branch */ }
```

The factory and anything it references must remain alive for the whole
`co_await`; a direct `co_await muxio::select(...)` keeps each factory in its
branch frame. A coroutine lambda is different from an ordinary factory: its
returned task stores a pointer to the lambda closure, not a copy of its
captures. Pass the live lambda directly to `select`, and do not let a task
created by a coroutine lambda outlive that closure. Prefer named coroutine
functions with state passed by value when the task is stored or passed to
`when_all`. A branch awaitable that never observes cancellation still delays the
barrier indefinitely, exactly like `JoinHandle` and `timeout`.

`muxio::JoinSet<T>` is the dynamic counterpart. `spawn(task<T>)` adds a child,
`join_next()` yields children in completion order, and `cancel_all()` requests
cancellation while keeping the set open. `join_next()` returns
`expected<optional<T>, error_code>` for a plain value; a child that already
carries `expected<U, E>` yields `expected<optional<U>, E>`. `nullopt` means no
child remains, and an error is a child failure or a cancelled wait.
`shutdown()` closes the set, cancels every remaining child, waits for all of
them to exit, and returns `task<void>`.

The set has a single consumer, and it must outlive every outstanding
`join_next()` awaiter and `shutdown()` call. A `JoinSet` cannot synchronously
wait in its destructor without risking a deadlock on a single-threaded
scheduler. Destruction therefore cancels every
child, detaches completion callbacks, and lets each child reclaim its own frame
after exit; call `shutdown()` when the awaited cancellation barrier is required.

### Error-handling flows

A task whose value is `std::expected<T, E>` (including `muxio::status<E>`)
can be lifted into a lazy `flow`. Every flow finishes as an ordinary
`task<...>`, so ordinary await and admission APIs apply; execution entries and
`timeout` require runtime-capable error domains. Flows are the preferred error-handling API;
coroutine bodies use explicit checks when loops or branching are needed.

| Method | Continuation | Result |
| --- | --- | --- |
| `and_then(f)` | `V -> task<expected<U, E>>` or `V -> expected<U, E>` | `task<expected<U, E>>` |
| `map(f)` | `V -> U` (synchronous, `U` may be `void`) | `task<expected<U, E>>` |
| `map_error(f)` | `E -> E2` (synchronous) | `task<expected<V, E2>>` |
| `recover(f)` | `E -> task<expected<V, E2>>` or `E -> expected<V, E2>` | `task<expected<V, E2>>` |
| `tap(f)` | `const V& -> ignorable` | `task<expected<V, E>>` |
| `tap_error(f)` | `const E& -> ignorable` | `task<expected<V, E>>` |

```cpp
struct AppError { int code; };

muxio::task<std::expected<Response, AppError>> request(Endpoint endpoint) {
    return muxio::flow(connect(endpoint))
        .map_error(to_app_error)                       // error_code -> AppError
        .and_then(send_request)                        // async fallible step
        .and_then(parse_response)                      // sync fallible step
        .map(normalize)                                // infallible value map
        .recover(cached_response)                      // async recovery
        .tap_error([](const AppError& error) { log(error); })
        .run();
}
```

Rules:

- The error domain is explicit: `and_then` requires the same `E` as the current
  result. Convert between domains only with `map_error` (keeps the value)
  or `recover` (recovery: keeps the value type, may change the error type).
- `V = void` (`muxio::status<E>`) uses nullary continuations, for example
  `ok_tick().and_then(step)` where `step()` returns `task<status<E>>`.
- Continuations are moved into the pipeline value. Stage appending is lazy and
  does not create coroutine frames; `run()` creates one executor frame. Async
  callbacks may create their own task frames when they are invoked.
- Use flows for one-shot linear pipelines. Loops and state machines remain
  ordinary coroutine bodies with explicit checks. A flow can start from either
  a task or an already-computed `expected`, so synchronous heads such as
  `TcpListener::bind` do not need a lifting coroutine.
- A chain node threads exactly one value, and the error stays single-layered.
  Fan-out/join shapes (`spawn` two tasks, join both) have no chain equivalent:
  keep the orchestration in a coroutine and chain the linear steps. Joining
  returns the child's own value, so a child `expected` needs no extra layer.
- `flow(...).run()` returns a normal lazy task. `xmake run muxio_bench_chain`
  reports the current per-step overhead; keep very hot per-packet paths inside
  one coroutine body when a hand-written loop is measurably faster.

Cancellation and timeout behave exactly as for a hand-written coroutine: flow
steps are ordinary lazy tasks, so `timeout(duration, flow(...).run())` and
`JoinHandle::cancel()` reach the step that is currently awaiting.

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
        auto slept = co_await muxio::sleep_for(std::chrono::milliseconds{1});
        if (!slept) co_return muxio::fail(std::move(slept).error());
    }
    auto cancellation = co_await muxio::cancellation_point();
    if (!cancellation) co_return muxio::fail(std::move(cancellation).error());
    co_return {};
}
```

Joining is also a cancellation barrier: cancelling a parent requests child
cancellation and waits for actual child exit before resuming the parent. The
join then returns the child's actual value; a handled cancellation can still
produce success. Likewise, `timeout(duration, inner)` cancels and joins `inner`
on expiration, and only then returns `std::errc::timed_out`. Parent cancellation
waits for the same cleanup and returns `operation_canceled`. A plain value
gains one `expected<T, error_code>` layer, `expected<T, E>` keeps its own
domain, and `void` becomes `status<error_code>`. A CPU loop, blocking call, or
custom awaiter that never observes cancellation is uncooperative: it can delay
join, timeout, and `block_on` indefinitely.

Timers live in sharded indexed heaps: arming and cancelling from any worker is
a direct O(log n) operation with no reactor round trip or spin wait. A periodic
`muxio::Interval` uses the same timer path and supports `burst`, `delay` and
`skip` missed-tick policies:

```cpp
muxio::Interval ticker{std::chrono::milliseconds{100}};
auto ticked = co_await ticker.tick();
if (!ticked) co_return muxio::fail(std::move(ticked).error());
```

### Cancellation tokens

`muxio::sync::CancellationSource` owns a shared cancellation flag;
`CancellationToken` is a copyable observation handle. Tokens form an explicit
parent/child hierarchy: cancelling a source cancels every descendant, while a
child can be cancelled without affecting its parent.

```cpp
muxio::sync::CancellationSource shutdown;
auto token = shutdown.token();
auto child = shutdown.child();       // cancelled when the parent is

muxio::task<muxio::status<muxio::error_code>> observe(
    muxio::sync::CancellationToken token) {
    auto waited = co_await token.cancelled();
    if (!waited) co_return muxio::fail(std::move(waited).error());
    co_return {};
}
```

`co_await token.cancelled()` completes successfully when the token is
cancelled. The wait registers on both the token and the awaiting coroutine's
`CancellationState`: task cancellation wakes it with
`operation_canceled`, while token cancellation wakes it successfully. This is
the bridge used by `select`, `when_any`, and `JoinSet` branches. An empty
(moved-from or default-constructed) token reports `operation_not_permitted`.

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
- `Lazy<T, E>`: one asynchronous initializer at a time, permanent caching of
  success, and retry after failure or cancellation. `Lazy<void>` is forbidden.
  Its factory returns either `task<T>` for an infallible initializer or
  `task<muxio::expected<T, E>>` for a fallible one. `E` defaults to
  `muxio::error_code`; a custom error type must be constructible from
  `muxio::error_code` so runtime cancellation and state failures use the same
  single error layer. Results are `std::reference_wrapper<T>` and report the
  same `E`.

Primitive state, notification, and waiter cancellation are internally
synchronized for multi-worker use. Awaitable cancellation rolls back queued or
granted authorization and reports `operation_canceled`. On Local, foreign
notifications use the runtime's external MPSC/eventfd lane while it is active.

Primitives are non-copyable and non-movable and must outlive every awaiter,
guard, permit, and concurrent operation referring to them. Guards and permits
release on destruction. References returned by `Lazy` must not outlive the
`Lazy`; access to the referenced value does not synchronize subsequent mutation
of `T`.

## Channels

`muxio::channel` provides:

- `oneshot`: one value, single producer and single consumer.
- `make_bounded<T>(capacity)` (`mpsc`): bounded FIFO with backpressure, one
  cloneable sender type, and graceful drain-then-close semantics.
- `make_unbounded<T>()` (`unbounded_mpsc`): FIFO backed by a linked list of
  fixed-size chunks. Chunks are allocated only when the tail fills and returned
  as soon as the consumer leaves them; a drained channel keeps at most one.
  Senders are cloneable and never block.
- `make_watch<T>(initial)` (`watch`): latest-value state for configuration
  reload and shutdown broadcasts. Every receiver tracks its own observed
  version; `changed()` waits for a later update, `borrow()` reads without
  marking it observed, and `borrow_and_update()` does both. `subscribe()` and
  `clone()` create independent observers. `send` fails once no receiver
  remains; dropping the last sender wakes waiters with `channel_errc::closed`.
- `make_broadcast<T>(capacity)` (`broadcast`): bounded multi-producer,
  multi-consumer ring. Each receiver keeps its own sequence position and copies
  its own value. A receiver that falls behind the retained window observes
  `channel_errc::lagged` once, then continues from the oldest retained message;
  senders never block. `subscribe()` starts at the current tail, while
  `clone()` continues from the source receiver's position.

Every channel wait is cancellation-aware. Cancellation before a grant removes
the waiter without touching queued messages or advancing a watch/broadcast
cursor; a value granted in the same instant is delivered (sticky grant), as with
the bounded mpsc. All channel values require `ChannelValue` semantics (nothrow
move construction and destruction); `watch` and `broadcast` additionally require
copy construction because each consumer receives an independent value.

## Blocking pool

`muxio::spawn_blocking(fn)` moves a synchronous callable to the active
Runtime's `BlockingPool` and returns `BlockingJoinHandle<R>` directly. Awaiting
the handle yields one result layer: a plain value becomes
`expected<R, error_code>`, a callable returning `expected<U, E>` keeps that
domain, and `void` becomes `status<error_code>`. `E` must be constructible from
`error_code`. Submission failures, including missing runtime context or native
worker startup failure, are stored in the handle and returned when awaited;
there is no fatal submission unwrap.

```cpp
auto work = muxio::spawn_blocking([] { return compute_checksum(); });
auto checksum = co_await std::move(work);
if (!checksum) co_return muxio::fail(checksum.error());
```

The pool creates workers on demand up to `max_threads`, keeps at least
`min_threads` resident, and retires extra idle workers after `keep_alive`.
Sizing is configured before the first job:

```cpp
runtime.blocking_pool().configure(
    {.max_threads = 64, .min_threads = 1, .keep_alive = std::chrono::seconds{30}});
```

Blocking functions run on pool threads without a runtime context; they must be
plain synchronous code and must not call `spawn`, `co_await`, or runtime-scoped
services. Cancelling a waiter abandons only the wait: the synchronous body keeps
running on its worker, and the unobserved result is destroyed when it finishes.
Dropping the handle has the same effect. Runtime destruction stops admission, drains
already queued jobs, and waits for every worker to exit, so a blocking function
that never returns also holds shutdown. Blocking jobs never occupy scheduler
workers.

## Networking

`muxio::io::net` provides nonblocking TCP, UDP and Unix-domain sockets over a
platform-selected I/O backend. With epoll/kqueue, a descriptor is registered
once for its whole lifetime with read and write interest, so steady-state reads
and writes issue no registration syscall; io_uring/IOCP submit one completion
request per operation. Read and write waiters are independent, so one stream
supports concurrent full-duplex operation, and `TcpStream::split()` produces
move-only read and write halves that share the same socket state. Unix-domain
sockets are available on POSIX only.

### Addresses and protocols

- `Ipv4Endpoint` — allocation-free numeric IPv4 address plus port.
- `Ipv6Endpoint` — RFC 4291 literal parsing/formatting (`::` compression,
  embedded IPv4, numeric `%scope`), plus `scope_id()`.
- `UnixEndpoint` — filesystem path or Linux abstract name written as `@name`.
- `Endpoint` — the sum type accepted by the socket APIs.

`TcpListener::bind` accepts both IP families. An IPv6 listener opts into
dual-stack operation explicitly:

```cpp
auto listener = muxio::io::net::TcpListener::bind(
    muxio::io::net::Ipv6Endpoint::any(8080),
    {.backlog = 1024, .dual_stack = true});
```

`UdpSocket` supports `bind`, `send_to`, `recv_from`, `connect`, `send` and
`recv`; `UnixStream`, `UnixListener` and `UnixDatagram` mirror their IP
counterparts for `AF_UNIX`. `TcpStream`, `UdpSocket` and `UnixStream` expose
`set_recv_buffer_size`, `set_send_buffer_size`; TCP additionally exposes
`set_nodelay`, `set_keepalive` (boolean or `KeepAliveOptions`), `set_linger`,
`local_endpoint`, `peer_endpoint` and `shutdown(ShutdownMode)`.

`TcpStream` and `UnixStream` support scatter/gather I/O through `readv` and
`writev` with `IoSlice`/`IoSliceMut`. One call accepts at most `max_iovecs`
(64) buffers and rejects larger spans with `invalid_argument` instead of
allocating a syscall buffer.

```cpp
std::array<muxio::io::net::IoSlice, 2> parts{{
    {header.data(), header.size()},
    {body.data(), body.size()},
}};
auto sent = co_await stream.writev(parts);
```

### Name resolution

`connect("host:port")` resolves the name on the blocking pool and races every
returned address; the first successful stream wins and the other attempts are
cancelled and drained. Numeric strings (`127.0.0.1:80`, `[::1]:80`) take the
same path, so dual-stack hosts need no family choice at the call site.

```cpp
auto connected = co_await muxio::io::net::connect("localhost:8080");
if (!connected) co_return muxio::fail(std::move(connected).error());
```

`resolve(host, port)` exposes the intermediate result as
`task<expected<std::vector<Endpoint>, error_code>>`. Name-resolution failures
use `muxio::io::net::resolve_errc` (`host_not_found`, `temporary_failure`,
`service_not_found`) instead of overloading generic POSIX errno values.

### Framing and codecs

Buffered framing is a decorator, not stream state: `io::BufReader<TcpStream>`
owns the read buffer and provides `read_until`, `read_line` and
`read_exactly`, while `io::BufWriter` batches small writes. Raw `TcpStream`
reads never share hidden buffered bytes. For message framing,
`io::Framed<Stream, Codec>` decodes complete frames from an internal buffer and
writes whole encoded frames:

```cpp
muxio::io::Framed<muxio::io::net::TcpStream, muxio::io::LinesCodec> framed{
    std::move(stream)};
auto line = co_await framed.next();
if (line) {
    auto echoed = co_await framed.send(*line);
}
```

`LinesCodec` accepts LF/CRLF lines with a maximum length;
`LengthDelimitedCodec` uses a big-endian 32-bit length prefix and a maximum
frame size. Custom codecs only need the `muxio::io::Codec` contract: `decode`
consumes exactly one complete frame or asks for more bytes, and `encode`
appends one wire frame.

### I/O backends

The socket API is backend-neutral and selected at build time:

| Platform | Backend | Selection |
| --- | --- | --- |
| Linux (default) | `epoll` persistent readiness | automatic |
| Linux (opt-in) | `io_uring` completion queue | `xmake f --io_driver=uring -y` |
| macOS / BSD | `kqueue` persistent filters | automatic |
| Windows | `IOCP` + Winsock2 | automatic |

The epoll and kqueue backends register read and write interest once per
descriptor and retry the nonblocking syscall after a readiness wake. The
`io_uring` and IOCP backends instead submit one completion request per
operation and wait for its CQE/overlapped completion. `TcpStream`,
`TcpListener`, `UdpSocket`, `UnixStream`, `UnixListener` and `UnixDatagram` keep
the same signatures on every backend. On epoll/kqueue a second concurrent
operation in the same direction reports `operation_in_progress`; completion
backends can keep independent requests in flight, but a stream is still owned by
one coroutine (or by the two halves returned by `split()`).

`test/io_uring.cpp` exercises SQE batching, `IORING_OP_LINK_TIMEOUT`,
`IORING_OP_ASYNC_CANCEL` and completion ordering. The complete suite can be run
against either Linux backend:

```sh
xmake f -m release -y --io_driver=epoll
xmake test -j1
xmake f -m release -y --io_driver=uring
xmake test -j1
```

Windows builds use MSVC `/EHs-c-` and link `ws2_32`/`mswsock` automatically.
The remote build service can be used without a local Windows toolchain:

```sh
xmake service --connect --host=windows
xmake f -c -m release -y
xmake test -j1
xmake service --disconnect
```

## Observability and deterministic time

With `MUXIO_DIAGNOSTICS=1`, runtimes record worker metrics using cache-line-padded counters, so the
poll path never contends on a shared metrics cache line. `Runtime::metrics()`
returns a point-in-time `RuntimeMetrics` snapshot with task counts, per-worker
queue depths, steal/external-injection counts, poll time totals and maximums,
cooperative-budget yields and slow polls:

Diagnostics default to **off**, including poll timing and metrics counters.
Use `xmake f --diagnostics=y` to opt in; `--diagnostics=n` for production.
All translation units, including consumer static libraries, must agree on this
layout-affecting macro. With it unset or `0`, no registry, diagnostic payload,
counter slots, clock reads or slow-poll branches remain on the poll path.
`metrics().diagnostics_enabled` distinguishes unavailable counters from zero.
Only correctness-critical active/queued task counts and on-demand queue depths
remain available. Diagnostic builds perturb timing; benchmark production builds.

`pending_readiness_io` counts outstanding epoll/kqueue socket waits (including
re-armed spurious readiness), not io_uring/IOCP completion requests. Its
per-worker signed balances allow a wait to finish on a different worker;
the aggregate is approximate while workers are running and zero after drain.

```cpp
muxio::LocalRuntime runtime;
auto result = runtime.block_on(work());
const auto metrics = runtime.metrics();
std::printf("tasks=%llu pops=%llu max poll=%llu ns\n",
            metrics.tasks_spawned, metrics.polls,
            metrics.poll_time_ns_max);
```

A slow-poll hook runs on the worker without allocating when a single poll
exceeds the threshold:

```cpp
runtime.set_slow_poll_hook(std::chrono::milliseconds{1},
                           [](void*, const muxio::SlowPollInfo& info) noexcept {
                               log_slow_poll(info.worker, info.elapsed_ns);
                           });
```

Cheap, always-ready `co_await` paths (an uncontended mutex, a queued channel
message, an already-cancelled token, `cancellation_point()`) draw from a
128-unit per-poll cooperative budget. When the budget is exhausted the task
keeps the resource or message it acquired, wakes itself and re-enters the
scheduler behind other runnable work, so a fast-path loop cannot starve its
peers. `RuntimeMetrics::budget_yields` reports how often this happened.

Compile with `-DMUXIO_DIAGNOSTICS=1` to record a `std::source_location` creation
point for every `spawn`/`block_on` and the current await point, and to export a
snapshot of live tasks (define this macro consistently for every translation
unit that includes Muxio):

```cpp
for (const auto& task : muxio::diagnostics::live_tasks()) {
    std::printf("#%llu created %s:%u, awaiting %s:%u\n", task.id,
                task.created.file_name(), task.created.line(),
                task.awaited.file_name(), task.awaited.line());
}
```

`runtime.diagnostic_tasks()` / `diagnostic_task_count()` isolate that runtime.
`diagnostics::annotate(task, "business.name", correlation_id)` attaches an owned,
47-byte bounded label without a wrapper coroutine or extra checkpoint. Snapshots
also expose the last worker, poll count and whether a poll is in flight.
`wait_kind` covers socket waits on all backends, timers, joins, blocking jobs,
sync/channel waits and native file completions. `resource` is a descriptor,
deadline, joined task ID or opaque identity according to the kind; never
dereference it. `none` means unannotated, not runnable. See
[the runtime guide](docs/guide/runtime.md) for the resource contract.
These are source-location snapshots, not full coroutine backtraces.
Slow-poll hooks receive a task snapshot copied at poll entry, safe even when
that poll completes and destroys a detached task.

`muxio::ManualClock` turns a runtime into a deterministic simulator. Time only
moves when the executor has no runnable work and a timer is armed, so timeouts,
retries and lease renewals resolve in insertion order without wall-clock waits:

```cpp
muxio::ManualClock clock;
muxio::LocalRuntime runtime;
runtime.set_clock(clock);
auto result = runtime.block_on(retry_with_backoff());
// clock.now_ns() is now exactly the sum of the backoff deadlines.
```

`Clock::now_ns()` and the other static `Clock` helpers remain real-time even
when a runtime uses `ManualClock`, so benchmarks and latency measurements are
unaffected. Virtual time covers timers and sleep awaiters; descriptor I/O and
blocking-pool jobs still complete in real time.

## Layout

```text
include/muxio/
  core/     error, clock, waker, Runnable, concepts
  detail/   thread-local coroutine frame and TaskControl pool
  runtime/  RuntimeContext, execution context, EventLoop, BlockingPool,
            RuntimeMetrics and opt-in task diagnostics
  sched/    LocalScheduler, WorkStealingScheduler, queues, timers
  coro/     task, flows, combinators (when_all/try_join/when_any/select), JoinSet
  api/      Runtime, block_on, spawn, spawn_blocking, timers, timeout, Interval
  channel/  oneshot, bounded/unbounded mpsc, watch, broadcast
  io/       TCP/UDP/Unix networking, vectors, codecs, buffered streams,
            fd, fs, signal, process, epoll/uring/kqueue/IOCP backends
  fs.hpp / signal.hpp / process.hpp
            async file I/O, signal streams and pidfd process management
  pal/      POSIX and Win32 socket ownership, address translation/options
  sync/     cancellation-aware synchronization primitives and cancellation tokens
test/       scheduler, coroutine, structured concurrency, channels, blocking pool,
            networking, DNS, codecs, filesystem, signals, processes, io_uring,
            kqueue driver harness, lifecycle, TCP, cooperative budget, metrics,
            diagnostics and virtual-time tests
bench/      bounded coroutine scheduling, error-chain and I/O benchmarks
```

## Filesystem, signals and processes

`muxio::fs` provides asynchronous regular-file and directory operations without
exceptions:

```cpp
auto written = co_await muxio::fs::write("config.txt", std::string_view{"port=8080\n"});
if (!written) co_return muxio::fail(written.error());
auto contents = co_await muxio::fs::read("config.txt");
if (!contents) co_return muxio::fail(contents.error());

auto file = co_await muxio::fs::open("data.bin", {.read = true});
if (!file) co_return muxio::fail(file.error());
std::array<std::byte, 4096> buffer{};
auto n = co_await file->read(buffer);
```

`File` exposes sequential `read`/`write`, explicit-offset `read_at`/`write_at`,
`sync`, `metadata` and `close`. `read`, `write`, `append`, `metadata`,
`create_dir`, `create_dir_all`, `remove_file`, `remove_dir_all`, `rename_file`
and `copy_file` are also available as free functions. On a Linux `io_uring`
build, file I/O uses `IORING_OP_OPENAT`/`READ`/`WRITE`/`FSYNC`; on Windows it
uses IOCP with overlapped `ReadFile`/`WriteFile`. Every other backend falls
back to `spawn_blocking` with shared buffers so a cancelled waiter can never
expose a destroyed buffer to the worker. Platform primitives live in
`pal/posix/fs.hpp` and `pal/win32/fs.hpp`.

See `examples/example_async_fs.cpp` for a runnable concurrent write/read demo
with a heartbeat task that keeps ticking while the I/O is in flight.

`muxio::signal` exposes process signals as awaitable streams:

```cpp
auto stream = muxio::signal::SignalStream::subscribe(SIGUSR1);
if (!stream) co_return muxio::fail(stream.error());
auto signum = co_await stream->next();
if (signum) std::printf("signal %d\n", *signum);

auto interrupted = co_await muxio::signal::ctrl_c();
```

Signals are coalesced while no consumer is waiting, `next()` is cancellable,
and `ctrl_c()` waits for `SIGINT`/`CTRL_C_EVENT`. On POSIX the dispatcher uses
a self-pipe written from `sigaction` handlers (async-signal-safe), so it does
not require blocking signals before threads are created; Windows uses
`SetConsoleCtrlHandler`.

`muxio::process` (Linux) provides `pidfd`-based child management:

```cpp
auto output = co_await muxio::process::output(
    muxio::process::Command{"/bin/sh"}.args({"-c", "printf out; printf err >&2; exit 7"}));
if (output) {
    // output->status == 7, output->out == "out", output->err == "err"
}

auto child = muxio::process::Command{"/bin/sleep"}.arg("5").spawn();
if (child) {
    (void)child->kill(SIGTERM);
    auto status = co_await child->wait(); // 128 + SIGTERM
}
```

`Command` supports arguments, environment overrides, working directory and
`Stdio::{inherit,piped,null}`. `Child` exposes `stdin_pipe`, `stdout_pipe`,
`stderr_pipe`, `wait`, `try_wait` and `kill`; `output()` reads both streams
concurrently while the child runs. `io::Fd` is the generic asynchronous
descriptor used for pipes and pidfds (and is also available for other pollable
descriptors).

## Build and verification

C++23 and `-fno-exceptions` are required. Primary support is GCC 13+ on Linux;
MSVC 2022 builds the Windows/IOCP backend with `/EHs-c-`, and Clang requires
libc++ (Clang with libstdc++ lacks `std::expected`). Use xmake:

```sh
xmake f -m release -y
xmake build -v
xmake test -j1
xmake run muxio_bench
xmake run muxio_bench_io
xmake run muxio_bench_chain
```

On Linux, select the completion backend explicitly:

```sh
xmake f -m release -y --io_driver=uring
xmake test -j1
```

The test configuration includes scheduler, coroutine/cancellation/timeout,
task error-chain, structured concurrency (`when_all`, `try_join`, `when_any`,
`select`, `JoinSet`, cancellation tokens), the channel matrix (bounded and
unbounded mpsc, watch, broadcast), synchronization (Local, one-worker, and
four-worker), lifecycle, TCP cases, the blocking pool (parallelism cap,
keep-alive recycling, abandoned jobs), multi-family networking (IPv6,
dual-stack, UDP, Unix stream/datagram, socket options, vectored I/O), async DNS,
codecs, `io_uring` batching/cancel/link-timeout, async filesystem, signal
streams and pidfd processes, cooperative budget, runtime metrics, diagnostics
and deterministic virtual time, with ASan/UBSan variants. Windows runs the same
suite minus the Linux-only signal/process/io_uring cases, and the kqueue driver
has a standalone harness for a provider such as libkqueue. Optional ThreadSanitizer
synchronization tests are enabled at configure time:

```sh
xmake f -m release -y --sync_tsan=y
xmake build -v
xmake test -v
```

A TSan runtime or environment startup failure is not a passing test; use a
supported TSan toolchain/runtime or leave `sync_tsan` disabled. Benchmarks run
bounded workloads, and the TCP benchmark keeps its listener alive until the
server child has completed.

Verification status is explicit rather than implied by portability claims:

- Linux GCC 13 with both `--io_driver=epoll` and `--io_driver=uring`: all 276
  registered tests, including the ASan/UBSan variants, pass on this tree.
- Linux Clang 18 with libc++ 18: the same 276 tests pass. This configuration
  required removing non-portable `constexpr` from `fail()` helpers and
  `Endpoint` factories (libc++ treats `std::unexpected` and the endpoint
  variant as non-literal) and replacing `std::jthread` in tests with explicitly
  joined `std::thread`.
- TSan: `sync_concurrency_tsan_test` runs 39 cases with 5 repeats and reports
  `failed=0`. On kernels that place the executable outside the TSan shadow
  mapping range, run it under `setarch "$(uname -m)" -R` (or lower
  `vm.mmap_rnd_bits`); without that the runtime aborts with
  `FATAL: ThreadSanitizer: unexpected memory mapping`, which is a runtime
  environment limitation rather than a test failure.
- Windows MSVC 2022 via the xmake remote build service: `xmake build -a`
  succeeds and all 270 applicable tests pass (the Linux-only signal, process
  and io_uring cases are excluded). `muxio_bench_memory` also completes its
  100,000-coroutine scaling run on Windows with zero measured leaks.
- `MUXIO_REQUIRE_URING=1 xmake run io_uring_test` makes a missing/unusable
  io_uring turn a `SKIP` into a failure; CI sets it on the `io_uring` jobs.
- The kqueue driver is registered as a native test on macOS/BSD. On Linux the
  same harness runs against libkqueue (`test/kqueue_driver.cpp`); this verifies
  the driver contract but not the macOS socket filter behavior.
- GitHub Actions (`.github/workflows/ci.yml`) runs on every push to `main` and
  every pull request:
  - Linux `ubuntu-24.04` with GCC 13: `epoll` (release, and debug with
    `--diagnostics=y`) and `io_uring` (release), ASan/UBSan variants,
    install/consumer smoke test and benchmark smoke checks.
  - Linux `ubuntu-24.04` with Clang 18 + `libc++` 18: both `epoll` and `io_uring`,
    plus a moving `ubuntu-latest` epoll toolchain check.
  - Linux ThreadSanitizer (`sync_concurrency_tsan_test` under `setarch -R`) and
    `libkqueue` kqueue driver contract checks.
  - macOS kqueue on `macos-latest` (Apple Silicon arm64) and `macos-15-intel` (x86_64).
  - Windows IOCP with MSVC 2022 on `windows-2022` (release and debug). Windows
    `*_sanitize_test` targets do not enable ASan/UBSan.
  - FreeBSD kqueue on FreeBSD 15 x86_64 in a KVM-backed VM (Clang + libc++),
    with `xmake-io` from ports.
- `xmake install -o <prefix>` installs only the complete `include/muxio` header
  tree and the MIT license (benchmarks and tests are non-default targets); the
  CI smoke test compiles a standalone consumer against the installed prefix
  without xmake.

## License

Muxio is distributed under the MIT License. See [LICENSE](LICENSE).
