# 同步原语

`muxio::sync` 提供可在协程中等待的同步工具。它们与 `std::mutex` 的根本区别是：**等待不会阻塞线程**，而是挂起当前任务；并且所有等待都可取消。

| 类型 | 用途 | 关键接口 |
| --- | --- | --- |
| `Mutex` | 互斥 | `lock` / `try_lock`，RAII `MutexGuard` |
| `Semaphore` | 计数信号量 / 并发上限 | `acquire` / `try_acquire` / `release(n)`，RAII `Permit` |
| `RwLock` | 读写锁（写者优先） | `read_lock` / `write_lock` / `try_*` |
| `Event` | 手动复位事件 | `set` / `reset` / `wait` |
| `OnceFlag` | 一次性初始化协调 | `claim` / `wait` / `complete` / `abort` |
| `Lazy<T, E>` | 异步惰性缓存 | `get_or_init` / `get` |

## Mutex

公平 FIFO、非递归：

```cpp
muxio::sync::Mutex mutex;

muxio::task<muxio::status<muxio::error_code>> worker(int& value) {
    auto locked = co_await mutex.lock();
    if (!locked) co_return muxio::fail(std::move(locked).error());

    auto guard = std::move(*locked);
    ++value;                       // 临界区
    co_return {};
}                                  // guard 析构时释放
```

非阻塞版本：

```cpp
if (auto guard = mutex.try_lock(); guard) {
    // 拿到锁
} else if (guard.error() != std::errc::resource_unavailable_try_again) {
    // 真实错误
}
```

## Semaphore

```cpp
muxio::sync::Semaphore semaphore{2};   // 初始 2 个许可

auto acquired = co_await semaphore.acquire();
if (!acquired) co_return muxio::fail(std::move(acquired).error());
auto permit = std::move(*acquired);
// ... 最多两个任务同时在这里 ...
// permit 析构时归还 1 个许可
```

`release(count)` 可以一次归还多个；`try_acquire()` 立即返回。适合限制并发连接数、文件描述符或下游 QPS。

## RwLock

写者优先，避免读多写少时写者饿死：

```cpp
muxio::sync::RwLock lock;

{
    auto reader = co_await lock.read_lock();
    if (!reader) co_return muxio::fail(std::move(reader).error());
    auto guard = std::move(*reader);
    // 共享读取
}

{
    auto writer = co_await lock.write_lock();
    if (!writer) co_return muxio::fail(std::move(writer).error());
    auto guard = std::move(*writer);
    // 独占写入
}
```

非阻塞变体是 `try_read_lock()` / `try_write_lock()`。

## Event

手动复位：`set()` 唤醒当前所有等待者，并保持已置位状态，直到显式 `reset()`。

```cpp
muxio::sync::Event ready;

auto wait_ready = [&]() -> muxio::task<muxio::status<muxio::error_code>> {
    auto waited = co_await ready.wait();
    if (!waited) co_return muxio::fail(waited.error());
    co_return {};
}; // 保存协程 lambda，使其活过子任务

auto waiter = muxio::spawn(wait_ready());
if (!waiter) co_return muxio::fail(waiter.error());
ready.set();      // 唤醒等待者
// join 后才销毁 ready；不会依赖丢弃 handle 来等待退出
auto joined = co_await std::move(*waiter);
if (!joined) co_return muxio::fail(joined.error());
ready.reset();    // 之后的新等待者会再次挂起
```

取消一个 `wait()` 只会移除该等待者，不影响其他等待者或事件状态。

## OnceFlag

把“只初始化一次”的协调显式化：

```cpp
muxio::sync::OnceFlag once;
int value = 0;

if (once.claim()) {
    // 我是初始化者；必须 complete() 或 abort()
    value = co_await load_config();
    once.complete();
} else {
    auto waited = co_await once.wait();
    if (!waited) co_return muxio::fail(std::move(waited).error());
}
```

- 成功的 `claim()` 者必须最终 `complete()` 或 `abort()`。
- 取消一个 `wait()` 者不会取消初始化者。
- 初始化失败时调用 `abort()`，让下一次 `claim()` 重新尝试。

## Lazy

`Lazy<T, E>` 是带缓存的一次性异步初始化：成功永久缓存，失败或取消后允许重试。

```cpp
muxio::sync::Lazy<int> config;

auto first = co_await config.get_or_init([]() -> muxio::task<muxio::expected<int, muxio::error_code>> {
    auto loaded = co_await load_config();
    if (!loaded) co_return muxio::fail(std::move(loaded).error());
    co_return *loaded;
});
if (!first) co_return muxio::fail(std::move(first).error());

auto second = co_await config.get_or_init(/* 不会再次执行 */ make_config);
std::printf("%d %d\n", first->get(), second->get());
```

规则：

- 工厂返回 `task<T>`（不可能失败）或 `task<expected<T, E>>`（可失败）。
- `E` 默认是 `muxio::error_code`；自定义错误类型必须能由 `muxio::error_code` 构造，以便运行时取消和状态错误共用同一错误层。
- 结果是 `std::reference_wrapper<T>`，返回的引用不得活过 `Lazy` 本身。
- `Lazy<void>` 被禁止；用 `OnceFlag` 表达“只初始化一次”。

## 生命周期与线程规则

::: danger 原语不可复制、不可移动
`Mutex`、`Semaphore`、`RwLock`、`Event`、`OnceFlag`、`Lazy` 都必须**活过**所有等待者、guard、permit 和并发操作。不要把它们放进会被移动的容器，也不要在 `co_await` 之后销毁。
:::

- guard / permit 在析构时归还；不要手动释放。
- 等待被取消时，排队或已授予的授权会回滚并返回 `operation_canceled`。
- 在多 worker 环境下，原语内部状态、通知和等待者取消都是同步的。
- `LocalRuntime` 上，外部线程的通知走运行时的 MPSC/eventfd lane。
- `Lazy` 返回的引用只保证初始化可见性，不负责后续对 `T` 的并发修改。

## 选择建议

| 需求 | 选择 |
| --- | --- |
| 保护一小段共享状态 | `Mutex` |
| 限制并发数量 | `Semaphore` |
| 读多写少 | `RwLock` |
| 广播“可以开始了” | `Event` |
| 只初始化一次 | `OnceFlag` 或 `Lazy` |
| 在线程/任务间传值 | [通道](/guide/channels) |
