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
- The only error type is `std::error_code`.
- Fallible operations return `std::expected<T, muxio::error_code>` (alias `muxio::expected<T>`).
- Valueless success uses `muxio::status`; failure uses `muxio::fail(ec)` or `muxio::fail(std::errc::...)`.
- Propagate errors inside coroutines with `MUXIO_CO_TRY(expr)`. Do not hand-write `if (!r) co_return ...` boilerplate.
- `task<void>` success is `co_return {};`. **Never `co_return;`** (a promise may not declare both return_void and return_value).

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
- `co_await` on `task<T>` yields `std::expected<T, error_code>`, not `T`.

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
