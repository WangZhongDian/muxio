# 通道

`muxio::channel` 提供五类通道，全部支持取消感知的等待。它们解决的是**任务之间**传值；跨线程的操纵杆仍然通过运行时（例如 `RuntimeHandle`）或同步原语完成。

| 工厂 | 类型 | 生产者 | 消费者 | 特点 |
| --- | --- | --- | --- | --- |
| `make_oneshot<T>()` | `oneshot` | 单 | 单 | 一个值，一次性的 rendezvous |
| `make_bounded<T>(n)` | `mpsc` | 多（可 clone） | 单 | 有界 FIFO，满时背压 |
| `make_unbounded<T>()` | `unbounded_mpsc` | 多（可 clone） | 单 | 永不阻塞，分块链表 |
| `make_watch<T>(init)` | `watch` | 单（可 clone） | 多 | 只保留最新值，读侧各自跟踪版本 |
| `make_broadcast<T>(n)` | `broadcast` | 多 | 多 | 有界环，每个消费者独立游标 |

工厂返回 `expected<Pair<T>, std::error_code>`，`Pair` 里有 `sender` 和 `receiver`：

```cpp
auto made = muxio::channel::make_bounded<int>(16);
if (!made) co_return muxio::fail(made.error());
auto pair = std::move(*made);
```

## oneshot

```cpp
auto made = muxio::channel::make_oneshot<std::string>();
auto pair = std::move(*made);

auto sent = co_await pair.sender.send(std::string{"hello"});
if (!sent) co_return muxio::fail(sent.error());

auto received = co_await pair.receiver.recv();
if (!received) co_return muxio::fail(received.error());

auto closed = pair.receiver.try_recv();   // 已消费：channel_errc::closed
```

适合“启动信号”“一次性结果回传”“把回调桥接成 await”。

## 有界 mpsc

```cpp
auto made = muxio::channel::make_bounded<int>(2);
if (!made) co_return muxio::fail(made.error());
auto pair = std::move(*made);

auto producer = pair.sender.clone();       // expected<Sender<int>, error_code>
if (!producer) co_return muxio::fail(producer.error());
auto first = muxio::spawn(produce(std::move(*producer), 10));
if (!first) co_return muxio::fail(first.error());
auto second = muxio::spawn(produce(std::move(pair.sender), 20));
if (!second) {
    first->cancel();
    (void)co_await std::move(*first);
    co_return muxio::fail(second.error());
}

for (int i = 0; i < 4; ++i) {
    auto value = co_await pair.receiver.recv();
    if (!value) co_return muxio::fail(value.error());
    std::printf("%d\n", *value);
}
auto first_result = co_await std::move(*first);
auto second_result = co_await std::move(*second);
if (!first_result) co_return muxio::fail(first_result.error());
if (!second_result) co_return muxio::fail(second_result.error());
```

- 容量满时 `send` 挂起，形成背压。
- 最后一个 sender drop 或 `close()` 后，队列中已有的消息会**先被取完**，然后 `recv()` 返回 `channel_errc::closed`。
- `send` 被取消且尚未获得槽位时，等待者被移除，不改变队列。

## 无界 mpsc

```cpp
auto made = muxio::channel::make_unbounded<int>();
auto pair = std::move(*made);

for (int i = 0; i < 1000; ++i) {
    auto sent = co_await pair.sender.send(i);   // 从不阻塞
    if (!sent) co_return muxio::fail(sent.error());
}
```

底层是由固定大小块组成的链表：只有尾块满时才分配新块，消费者离开后立即归还；完全排空时最多保留一个块。适合日志、事件上报等“生产者不能被消费者拖慢”的场景。

## watch

只保留最新值，适合配置热更新、关闭广播：

```cpp
auto made = muxio::channel::make_watch<int>(1);
auto pair = std::move(*made);

auto observer = pair.receiver.clone();   // 独立观察者

auto updated = pair.sender.send(2);
if (!updated) co_return muxio::fail(updated.error());

auto waited = co_await pair.receiver.changed();   // 等到比已见版本更新
if (!waited) co_return muxio::fail(waited.error());

auto value = pair.receiver.borrow();
std::printf("value=%d, observer pending=%d\n", *value, observer->has_changed());
```

| 接口 | 行为 |
| --- | --- |
| `changed()` | 等待一个晚于本 receiver 已见版本的更新 |
| `borrow()` | 读取当前值，**不**标记已见 |
| `borrow_and_update()` | 读取并标记已见 |
| `clone()` | 从当前版本开始的新观察者 |
| `subscribe()` | 从最新版本开始的新观察者（Sender 侧） |
| `send()` | 没有 receiver 时失败；最后一个 sender 释放时以 `closed` 唤醒等待者 |

`watch` 要求 `T` 可复制：每个消费者拿到独立副本。

## broadcast

有界多生产者、多消费者环：

```cpp
auto made = muxio::channel::make_broadcast<int>(2);
auto pair = std::move(*made);
auto second = pair.receiver.clone();

for (int i = 0; i < 3; ++i) {
    auto sent = pair.sender.send(i);    // sender 永不阻塞
    if (!sent) co_return muxio::fail(sent.error());
}

// capacity=2：第一个 receiver 落后于保留窗口
auto lagged = co_await pair.receiver.recv();
if (!lagged && lagged.error() == muxio::channel_errc::lagged) {
    // 只报告一次；随后从最老的保留消息继续
}
```

- 每个 receiver 维护自己的序号并复制自己的值，因此 `T` 也必须可复制。
- 落后的 receiver 会**恰好一次**收到 `channel_errc::lagged`，然后从最老的保留消息继续，不会静默丢数据而不告知。
- `subscribe()` 从当前尾部开始；`clone()` 从源 receiver 的位置继续。
- sender 不会阻塞：环满时覆盖最老的条目。

## 取消语义

所有通道等待都是取消感知的：

- 在授权前取消，会移除等待者，不触碰队列消息，也不推进 watch/broadcast 游标。
- 如果值在同一瞬间被授予，则采用**粘性授予**：值仍然交付，取消在下一个检查点生效。

这保证了取消不会造成“消息凭空消失”或“游标跳过一个值”。

## 值类型要求

| 概念 | 要求 |
| --- | --- |
| `ChannelValue` | move 构造与析构不抛异常 |
| watch / broadcast | 额外要求 copy 构造（每个消费者独立一份） |
| oneshot / mpsc / unbounded | 只需 move |

这些约束由 concept 在编译期检查，错误信息会直接指向不满足的类型。

## 选择建议

- 请求/响应一次性结果 → `oneshot`
- 任务队列、需要背压 → `bounded mpsc`
- 日志、指标、不能阻塞生产者 → `unbounded mpsc`
- 配置、开关、最新状态 → `watch`
- 事件分发给多个订阅者 → `broadcast`

需要“等待多个来源中的任意一个”时，把通道读取放进 [`select`](/guide/tasks#select-与不可移动的-awaiter)，而不是自己轮询。
