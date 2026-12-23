# 安装与第一个程序

Muxio 是 header-only 库：没有需要编译的 `.cpp`，也没有第三方运行时依赖。集成工作只有三件事——把 `include/` 加进搜索路径、开启 C++23、关闭异常。

## 环境要求

| 项目 | 要求 |
| --- | --- |
| 标准 | C++23（需要 `<expected>`、concepts 与协程） |
| 编译器 | GCC 13+（Linux 主目标）、MSVC 2022（Windows）、Clang + libc++ |
| 异常 | 必须 `-fno-exceptions`（MSVC 为 `/EHs-c-`） |
| 平台 | Linux、macOS/BSD、Windows |

::: warning Clang + libstdc++ 不可用
libstdc++ 只有在 concepts 版本足够新时才提供 `<expected>`，因此 Clang 必须搭配 libc++。头文件在预处理阶段就会检查这一点并给出明确报错。
:::

## 集成

### xmake（推荐）

把仓库作为子模块放在 `third_party/Muxio`，然后在应用工程里：

```lua
add_rules("mode.debug", "mode.release")
set_languages("c++23")

target("app")
    set_kind("binary")
    add_files("src/main.cpp")
    -- 仅头文件：把 include/ 暴露给本 target 及其消费者
    add_includedirs("third_party/Muxio/include", {public = true})
    add_cxflags("-fno-exceptions")

    if is_plat("linux") then
        add_syslinks("pthread")
        -- 选择 io_uring 后端时再加：
        -- add_defines("MUXIO_IO_BACKEND_URING=1", {public = true})
    elseif is_plat("windows") then
        -- NOMINMAX 防止 windows.h 的 min/max 宏污染；_WIN32_WINNT 由 Muxio
        -- 头文件在未定义时自行兜底为 0x0601，使用更高版本 API 时可自行覆盖。
        add_defines("NOMINMAX", {public = true})
        add_cxflags("/utf-8")
        add_syslinks("ws2_32", "mswsock")
    end
```

### CMake（等价写法）

Muxio 本身用 xmake 开发，但消费侧不需要 xmake。定义一个 INTERFACE target 即可：

```cmake
add_library(muxio INTERFACE)
target_include_directories(muxio SYSTEM INTERFACE third_party/Muxio/include)
target_compile_features(muxio INTERFACE cxx_std_23)

if(MSVC)
  target_compile_options(muxio INTERFACE /EHs-c- /utf-8)
  # NOMINMAX 避免 windows.h 的 min/max 宏污染；_WIN32_WINNT 可不指定，
  # Muxio 头文件会在用户未定义时自行兜底为 0x0601（Win7）。
  target_compile_definitions(muxio INTERFACE NOMINMAX)
  target_link_libraries(muxio INTERFACE ws2_32 mswsock)
else()
  target_compile_options(muxio INTERFACE -fno-exceptions)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    target_link_libraries(muxio INTERFACE pthread)
  endif()
endif()

target_link_libraries(app PRIVATE muxio)
```

### 直接编译一个文件

```sh
g++ -std=c++23 -fno-exceptions -O2 -pthread -Iinclude main.cpp -o demo
```

Linux 的 io_uring 后端使用原生 `io_uring_*` 系统调用，**不需要链接 liburing**；切换到该后端只需要 `-DMUXIO_IO_BACKEND_URING=1`。

## 第一个程序

```cpp
// main.cpp
#include <muxio/muxio.hpp>

#include <chrono>
#include <cstdio>

namespace mx = muxio;
using namespace std::chrono_literals;

mx::task<mx::expected<int, mx::error_code>> compute_answer() {
    // 每个内建等待点都可能被取消，返回值必须检查
    auto slept = co_await mx::sleep_for(5ms);
    if (!slept) {
        co_return mx::fail(std::move(slept).error());
    }
    co_return 41;
}

mx::task<mx::expected<int, mx::error_code>> application() {
    auto answer = co_await compute_answer();
    if (!answer) {
        co_return mx::fail(std::move(answer).error());
    }
    co_return *answer + 1;
}

int main() {
    auto result = mx::block_on(application());
    if (!result) {
        std::printf("task failed: %s\n", result.error().message().c_str());
        return 1;
    }
    std::printf("answer: %d\n", *result);
    return 0;
}
```

保存为 `main.cpp` 后：

```sh
g++ -std=c++23 -fno-exceptions -O2 -pthread -Iinclude main.cpp -o demo
./demo
# answer: 42
```

同样的程序在仓库里就是 `examples/example_task_basics.cpp`：

```sh
xmake build example_task_basics
xmake run example_task_basics
```

## 读懂返回类型

`co_await task<T>` 和 `co_await JoinHandle<T>` 透明地返回 `T`；`block_on` 则是可失败的执行入口，返回扁平化的单层结果：

| 任务类型 | `block_on` 返回值 | await 返回值 |
| --- | --- | --- |
| `task<int>` | `expected<int, error_code>` | `int` |
| `task<void>` | `status<error_code>` | `void` |
| `task<expected<int, E>>` | `expected<int, E>` | `expected<int, E>` |

已有错误域的 `E` 必须能由 `error_code` 构造，以表达启动等运行时失败；否则入口在编译期拒绝。可在入口前通过 `flow(...).map_error(...).run()` 显式映射业务错误，见[错误处理](/guide/errors)。

`spawn` 返回 `expected<JoinHandle<T>, error_code>`，`detach` 返回 `status<error_code>`；先检查准入，再 await 真正的 handle。没有活动运行时、无效根任务、并发 `block_on` 和启动失败都返回错误。OOM、内部不变量以及无效/已消费的 join handle 仍会诊断后终止。

## 选择运行时

```cpp
// 默认：按硬件线程数工作窃取，调用者也是 worker 0
auto r1 = muxio::block_on(application());

// 显式配置 worker 数
muxio::DefaultRuntime runtime{muxio::WorkStealingOptions{.worker_threads = 4}};
auto r2 = runtime.block_on(application());

// 单线程：任务、定时器、I/O 都在调用 block_on 的线程上
muxio::LocalRuntime local;
auto r3 = local.block_on(application());
```

`block_on` 的返回值是值语义的；运行时对象可以在多次 `block_on` 之间复用。详见[运行时与调度器](/guide/runtime)。

## 编译期开关

| 宏 | 作用 |
| --- | --- |
| `MUXIO_IO_BACKEND_URING` | Linux 上改用 io_uring 完成队列后端（默认 epoll） |
| `MUXIO_IO_BACKEND_KQUEUE` | 手动指定 kqueue（通常由平台自动选择） |
| `MUXIO_DIAGNOSTICS` | 在 `TaskControl` 中嵌入创建位置等诊断信息，仅供调试构建 |
| `MUXIO_FS_NATIVE_URING` / `MUXIO_FS_NATIVE_IOCP` | 由 `fs.hpp` 依据平台与后端自动定义，不需要手动设置 |

::: tip 构建选项与宏保持一致
如果用 xmake，`xmake f --io_driver=uring` 会自动加上 `MUXIO_IO_BACKEND_URING=1`。手工编译时两者要同时设置，否则会出现头文件选择的后端与链接行为不一致。
:::

## 下一步

- 理解 `Runtime` 与线程模型：[运行时与调度器](/guide/runtime)
- 学会并发与等待：[任务与结构化并发](/guide/tasks)
- 把错误处理写成流水线：[错误处理与 flow](/guide/errors)
