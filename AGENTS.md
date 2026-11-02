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
- Propagate errors inside coroutines with `MUXIO_CO_TRY(expr)`. It is valid only
  when the enclosing task returns `expected`/`status`; do not use it to unwrap a
  plain `task<T>`. Do not hand-write `if (!r) co_return ...` boilerplate.
- `task<void>` success is `co_return {};`. A fallible task must explicitly use
  `task<std::expected<T, E>>`; system APIs use
  `task<muxio::expected<T, muxio::error_code>>` or
  `task<muxio::status<muxio::error_code>>`, while user APIs may choose any `E`.
  **Never `co_return;`** (a promise may not declare both return_void and return_value).

### Templates & concepts
- Every template boundary must be constrained by a concept. No bare `typename` generics.
- Existing concepts: `Awaiter` / `Awaitable` / `PromiseWithWaker` / `PromiseWithExecutor` / `Scheduler`.
- Put new concepts in `core/concepts.hpp`, use `requires` clauses, never `enable_if` / SFINAE.

### Performance red lines
- Hot path forbids: `malloc`/`new`, global locks, unnecessary syscalls.
- Scheduling nodes must be intrusive (reuse `Runnable`). No extra allocation.
- `Waker` stays a 16-byte POD. Do not add fields.
- Timer cancellation must be O(log n) (maintain `TimerEntry::index`).
- Until frames are arena-allocated, do not introduce allocation on the poll path.

### Coroutine conventions
- `task<T>` is lazy (`initial_suspend` = `suspend_always`).
- `final_suspend` uses symmetric transfer. Never change it to `suspend_never`.
- Detached tasks self-destroy via the in-frame `Reaper`. **Never `destroy()` yourself inside `final_suspend`.**
- `co_await` on `task<T>` yields `T` directly. Errors must be explicit in the
  task value, such as `task<std::expected<T, E>>`; `MUXIO_CO_TRY` only applies
  to an enclosing task whose result is `expected`/`status`.

### Code style
- Namespace `muxio`; implementation details in `muxio::detail`.
- Types `PascalCase`, functions/variables `snake_case`, members with trailing underscore `foo_`.
- In-header definitions use `inline`; single-definition variables use `inline` / `inline thread_local`.
- Header-only. Do not add `.cpp` files.

### Verification
- After any change: `xmake run muxio_test` must pass all cases.
- Memory/lifetime changes must pass `-fsanitize=address,undefined`.
- Do not regress the existing benchmarks (`xmake run muxio_bench`) by an order of magnitude.

### Compiler support
- Primary target: GCC 13+.
- clang requires libc++; clang + libstdc++ lacks `std::expected` and is not guaranteed to build.
