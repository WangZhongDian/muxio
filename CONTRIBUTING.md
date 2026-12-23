# Contributing to Muxio

Thank you for considering a contribution! Muxio is a dependency-free,
header-only C++23 asynchronous runtime.

## Ground rules

- **C++23**, **`-fno-exceptions`** (`/EHs-c-` on MSVC): no `try` / `catch` / `throw`.
- Header-only (`include/muxio/**.hpp`), `#pragma once`, angle-bracket includes.
- Every template boundary constrained by a concept; no `enable_if` / SFINAE.
- No heap allocation on hot scheduling/poll paths; intrusive scheduling nodes.
- Update `xmake.lua` when adding source or test files.
- New public behavior requires tests; memory/lifetime changes must pass ASan/UBSan.

The full contributor guide (in Chinese, with architecture notes and coding style)
lives in [`docs/contributing/`](docs/contributing/) and on the
[documentation site](https://wangzhongdian.github.io/muxio/contributing/).

## Building and testing locally

Muxio uses [xmake](https://xmake.io/):

```sh
xmake f -m release -y
xmake build -a -y
xmake test -j 1 --output-on-failure -y
```

On Linux, both I/O backends can be selected with `--io_driver=epoll` (default)
or `--io_driver=uring`. Clang builds require `libc++` (`--cxflags="-stdlib=libc++"`
and `--ldflags="-stdlib=libc++"`).

## Pull requests and CI

Pull requests automatically run `.github/workflows/ci.yml` across Linux
(GCC 13 on epoll and io_uring, Clang 18 with libc++, ThreadSanitizer and
`libkqueue` checks), macOS (Apple Silicon and Intel kqueue), Windows (MSVC 2022
IOCP) and FreeBSD (kqueue in a VM).

Before requesting review, run at least:

```sh
xmake test -g sanitize -j 1 --output-on-failure -y
```
