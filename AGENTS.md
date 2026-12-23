# AGENTS.md

## Project
Muxio — dependency-free, header-only C++23 async runtime (stackless coroutines).

## Hard rules

### Language & build
- Standard is **C++23**. Do not downgrade.
- Compile with `-fno-exceptions`. **No try / catch / throw.**
- Headers live in `include/muxio/`, use `#pragma once`.
- Use angle brackets: `#include <muxio/...>`.
- Update `xmake.lua` whenever files are added.

### Error handling
- The built-in/system API boundary uses `std::error_code` (aliased as
  `muxio::error_code`). Fallible system operations return
  `std::expected<T, muxio::error_code>` (spelled
  `muxio::expected<T, muxio::error_code>`); user-facing task APIs may choose any
  error type `E` explicitly.
- Valueless success uses `muxio::status<muxio::error_code>` for system APIs;
  failure uses `muxio::fail(ec)` or `muxio::fail(std::errc::...)`.
- Prefer `flow(...).and_then(...).run()` for linear fallible pipelines. In
  coroutine bodies with loops, branches or joins, propagate with explicit
  `if (!result) co_return fail(...)` checks. There are no error-propagation
  macros and no chain members on `task<T>`; use `flow` or explicit checks.
- One-shot linear pipelines should use `flow(...).and_then(...).run()`:
  `and_then` (async or sync fallible continuation), `map` (sync value map),
  `map_error` (sync error-domain map), `recover` (async or sync recovery),
  and `tap` / `tap_error` (observation). They operate on expected/status
  tasks, the finished flow returns an ordinary `task`, and `and_then` requires
  the same `E`; switch error domains only through `map_error`/`recover`.
  Keep explicit checks for coroutine bodies with loops and branches.
- Flows can start from a `task` or a synchronous `expected`, including
  `spawn`, `detach` and calls such as `TcpListener::bind`. A flow threads one
  value with a single error layer. Fan-out/join shapes stay in coroutine bodies
  with the linear steps chained; `co_await JoinHandle<T>` yields the child's
  value directly, including when that value is itself an `expected`.
- `task<void>` success is `co_return {};`. A fallible task must explicitly use
  `task<std::expected<T, E>>`; system APIs use
  `task<muxio::expected<T, muxio::error_code>>` or
  `task<muxio::status<muxio::error_code>>`, while user APIs may choose any `E`.
  **Never `co_return;`** (a promise may not declare both return_void and return_value).

### Templates & concepts
- Every template boundary must be constrained by a concept. No bare `typename` generics.
- Existing concepts: `Awaiter` / `Awaitable` / `PromiseWithWaker` / `Scheduler`,
  plus the chain-step concepts `AsyncThenStep` / `SyncThenStep` / `TransformStep` / `TransformErrorStep` /
  `AsyncRecoverStep` / `SyncRecoverStep` / `InspectValueStep` / `InspectErrorStep`,
  the structured-concurrency/channel concepts `RuntimeError` / `SelectBranch` /
  `CopyableChannelValue`, and the streaming `Codec` contract.
- Put new concepts in `core/concepts.hpp`, use `requires` clauses, never `enable_if` / SFINAE.

### Performance red lines
- Hot path forbids: `malloc`/`new`, global locks, unnecessary syscalls.
- Scheduling nodes must be intrusive (reuse `Runnable`). No extra allocation.
- `Waker` stays a 16-byte POD. Do not add fields.
- Timer cancellation must be O(log n) (maintain `TimerEntry::index`).
- Until frames are arena-allocated, do not introduce allocation on the poll path.
  Coroutine frames and `TaskControl` use `detail::FramePool`; keep them one
  pooled allocation and keep `TaskControl` trivially destructible.
- Keep the coroutine frame aligned to `__STDCPP_DEFAULT_NEW_ALIGNMENT__`
  (16 on MSVC/GCC), not merely `alignof(std::max_align_t)`: MSVC defines the
  latter as 8 but emits 16-byte-aligned frame accesses.

### Blocking work
- Synchronous calls that may block (file I/O, `getaddrinfo`, compression, CPU
  kernels) go through `spawn_blocking`; never block a scheduler worker.
- `spawn_blocking(fn)` returns `BlockingJoinHandle<R>` directly. Awaiting it
  yields the invocation result in one layer: plain values become
  `expected<U, error_code>`, an `expected<U, E>` keeps its own domain, and
  `void` becomes `status<error_code>`.
- `BlockingPool` is owned by the Runtime. Configure it before the first job;
  cancellation abandons only the wait, while the function still runs and its
  result is destroyed by the worker.
- Dropping a blocking handle does not stop the function. Runtime destruction
  drains queued jobs and waits for all workers, so avoid unbounded blocking
  bodies in long-lived programs.

### Coroutine conventions
- Await boundaries are transparent: `co_await task<T>` and
  `co_await JoinHandle<T>` return `T` unchanged. The fallible execution entry
  `block_on(task<T>)` uses a single result: plain `T` becomes
  `expected<T, error_code>`, `void` becomes `status<error_code>`, and an existing
  `expected<V, E>` stays unchanged. Never nest an extra runtime `expected`.
- Submission is distinct from completion: `spawn(task<T>)` returns
  `expected<JoinHandle<T>, error_code>` and `detach(task<T>)` returns
  `status<error_code>`. Check admission before consuming the real handle.
  On partial fan-out failure, cancel and join accepted children before leaving
  any scope containing state they borrow.
- A task value that is already an `expected<T, E>` keeps that single error
  layer. `block_on`, `timeout` and blocking waits flatten it instead of nesting,
  so their new failures must be expressible in `E`; `RuntimeResult` /
  `RuntimeError` require `E` to be constructible from `error_code`. Map a
  business-only error domain explicitly at the application boundary.
- Environment/admission/startup failures return errors, including invalid root
  tasks, missing runtime for submission, and concurrent `block_on`. Internal
  corruption and invalid/consumed join handles remain diagnosed fatal contract
  violations; do not turn them into fabricated task values.
- Thread creation uses the fallible native thread primitive, never std::thread
  construction on library execution paths. OOM remains a separate fatal policy.
- `task<T>` is lazy (`initial_suspend` = `suspend_always`).
- `final_suspend` uses symmetric transfer. Never change it to `suspend_never`.
- Detached tasks self-destroy via the in-frame `Reaper`. **Never `destroy()` yourself inside `final_suspend`.**
- `co_await` on `task<T>` yields `T` directly. Errors must be explicit in the
  task value, such as `task<std::expected<T, E>>`; propagate them with explicit
  checks or `flow(...)`.
- Check coroutine handles with contextual conversion (`!handle` / `if (handle)`),
  never `handle == nullptr`: promise template arguments can introduce ADL
  equality overloads that hijack the comparison.
- Flow stages are lazy and continuations are moved into stage values. Keep the
  public flow members non-coroutine forwarders: a member coroutine would capture
  `this` past the lifetime of the temporary flow object.
- Do not use structured bindings (`auto [a, b] = ...`) inside coroutine bodies:
  GCC 15 `-O3` fails to destroy the hidden binding variable and leaks RAII
  members (`shared_ptr` refcounts never reach zero under LSan). Bind a named
  local and move its fields out with separate local declarations.

### Code style
- Namespace `muxio`; implementation details in `muxio::detail`.
- Types `PascalCase`, functions/variables `snake_case`, members with trailing underscore `foo_`.
- In-header definitions use `inline`; single-definition variables use `inline` / `inline thread_local`.
- Header-only. Do not add `.cpp` files.

### Verification
- After any change: `xmake test` must pass all cases.
- Memory/lifetime changes must pass `-fsanitize=address,undefined`.
- Do not regress the existing benchmarks (`xmake run muxio_bench`,
  `xmake run muxio_bench_io`) by an order of magnitude; `xmake run
  muxio_bench_chain` records the per-node error-chain overhead.

### Networking
- Numeric addresses are `Ipv4Endpoint`, `Ipv6Endpoint` and `UnixEndpoint`;
  `Endpoint` is their sum type. `TcpListener` picks the family from the
  endpoint, and IPv6 dual-stack mode is explicit in `TcpListenerOptions`.
- Linux defaults to the epoll readiness backend; `xmake f --io_driver=uring`
  selects the native `io_uring` completion backend. macOS/BSD select kqueue and
  Windows selects IOCP/Winsock2 automatically. Upper `TcpStream`/`UdpSocket`/
  `UnixStream` signatures must not name a backend.
- Keep readiness registration persistent for the descriptor lifetime on
  epoll/kqueue. Do not add per-operation `epoll_ctl` or a second waiter in the
  same direction there. Completion backends own one request per operation and
  must finish publishing the waker before marking the request done; `done` is
  the final callback-retirement fence. Cancellation requests kernel cancellation
  without an early readiness wake: the target completion supplies the only wake,
  so no stale readiness can resume a later, unrelated await. The coroutine frame
  stays alive until that kernel completion and wake have both retired.
- Hostname `connect` resolves through the blocking pool and races every
  returned address; losers are cancelled and drained before returning.
- Vectored I/O is capped at `max_iovecs` (64) without allocating an iovec array.

### System services
- `muxio::fs` uses native file completions on Linux `io_uring` and Windows
  IOCP (`ReadFile`/`WriteFile` on `FILE_FLAG_OVERLAPPED` handles); every other
  backend uses `spawn_blocking` and must copy caller buffers into shared
  storage so cancellation cannot expose a destroyed frame buffer. Platform
  file primitives live in `pal/posix/fs.hpp` and `pal/win32/fs.hpp`; `fs.hpp`
  only selects the completion path and the blocking fallback.
- `muxio::signal` dispatches from an async-signal-safe self-pipe on POSIX and
  `SetConsoleCtrlHandler` on Windows. Do not install blocking work or locks in
  a signal handler.
- `muxio::process` is Linux-only and uses `posix_spawn` plus `pidfd` readiness;
  the blocking `waitpid` path is only a fallback when pidfd is unavailable.
  Child stdio uses `io::Fd`; do not use regular-file offsets on pipes.

### Scheduling, observability and virtual time
- Cheap always-ready await paths (uncontended locks, queued channel messages,
  cancelled tokens, `cancellation_point()`) must call
  `detail::poll_budget_consume()`. On failure keep the acquired resource, set
  `Runnable::fair_`, wake the task and suspend; never spin in a fast path.
- `RuntimeMetrics` uses one cache-line slot per worker with a single writer.
  Do not replace it with contended global counters on the poll path.
- Task diagnostics are compile-time (`MUXIO_DIAGNOSTICS`); registry locks must
  not appear in ordinary builds.
- Timers and sleep awaiters must read the runtime clock
  (`RuntimeContext::now_ns()` / `EventLoop`'s installed `ClockSource`), not the
  static real-time `Clock`. Static `Clock` stays wall-clock for benchmarks.
  Virtual time may only advance when the executor has no runnable work and no
  poll is in flight.

### Process and signal safety
- Never send session-wide signals from background or orphaned shells: no
  `kill -1`, `kill 0`, `kill -INT $PPID`, or broad `pkill -f` patterns. An
  orphaned `sh` is reparented to `systemd --user`, so `$PPID` can resolve to the
  user session manager and permanently end the desktop session.
- To interrupt a long-running command, use
  `timeout --signal=INT --kill-after=10s 20s <cmd>`, or record the real PID
  first and signal that exact PID.
- Do not run orphaned watchdogs (`(sleep N; kill ...) &`) inside gdb or any
  other pty-driven session; use gdb's own Python timer with
  `os.kill(os.getpid(), signal.SIGINT)` or an explicit PID.
- Keep long builds and tests in managed background jobs, `tmux`, or `setsid`
  so they are decoupled from the session process group.

### Compiler support
- Primary target: GCC 13+ (Linux epoll/io_uring).
- MSVC 2022 builds the Windows IOCP/Winsock2 backend; use `/EHs-c-` to disable
  exceptions. The remote build service is the supported way to verify it:
  `xmake service --connect --host=windows`, then configure/build/test, then
  `xmake service --disconnect`.
- clang requires libc++; clang + libstdc++ lacks `std::expected` and is not
  guaranteed to build.
