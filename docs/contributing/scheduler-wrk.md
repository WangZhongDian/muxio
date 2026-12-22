# mj / wrk 调度排查（2026-12-08）

上游基线：`b3de5e9`。下游为本地 mj 的 `example_simple`，路由
`/hello?name=world`，响应 `hello, world`。本轮生产样本统一关闭
`MUXIO_DIAGNOSTICS`；不将诊断构建、strace 或 preload 采样数据混入性能对照。

## 已确认的问题

### 停车漏唤醒

旧顺序为 ready 空检查 → epoch 快照 → wait。如果生产者在前两步之间完成
ready 计数、节点发布和通知，worker 可能采到新 epoch 后睡过已有任务。
修复是在取得 epoch 后再次检查 ready；更晚的发布则由 epoch 变化阻止入睡。
准入、pending 退休及 session 进入/停泊屏障保持不变。

`scheduler_parking.cpp` 只在 `MUXIO_TEST_FAULTS` 构建中安装 gate，固定住所有
worker 的竞态窗口。1/4 worker、外部唤醒/提交及重复 session 均检查真正的任务
进展和返回；失败后才发 rescue。临时副本仅删除二次检查时，四种组合均在 rescue
前明确失败，不把超时或 rescue 后完成误判成通过。生产构建没有 hook 字段或分支。

### 三条队列的服务公平性

旧选择顺序会让持续外部事件压住 injection 中的预算让出任务。仅在“最老本地
任务探测失败”后补查 injection 仍不够：本地队列同时繁忙时继续饥饿。

最终每 16 次选择分别在 turn 0/4/8 优先探测 external/injection/最老本地任务。
turn 4 的 injection 为空时继续原来的 LIFO 路径。原有 FIFO 窃取、本地局部性和
发布前计数不变。这是有界的服务机会，不是墙钟延迟或生产者链接完成的保证。

回归同时保持 external、local deque 和私有 LIFO 槽有工作，并使用真实
`cancellation_point()` 预算耗尽进入 injection。全部 16 个起始相位中，旧补丁
约等待 3920 次竞争任务选择，新实现要求少于 16 次；有限 spinner 使负例能够排空。
最终版本另作单变量 mutation：只删除 turn-4 优先探测，全部 16 个相位均等待
4608 次竞争选择后才恢复并明确失败。预算重置检查证明测试确实跨过了一次 poll，
不能因预算挂起失效而“零等待通过”。

## 保留与撤回的性能改动

保留三项可由所有权和执行路径直接解释的减负，HTTP 收益另由对照评估：

- 真实时钟 session 不更新仅供虚拟时间推进读取的 `running_`，虚拟模式仍维护
  在途 poll 防护；自定义时钟安装期间模式必须稳定。
- 私有、不可窃取的 LIFO 槽交给已运行 owner 时不通知闲置同伴；共享发布和
  完成/session 通知仍保留。
- `RuntimeContext::execute()` 不再每 poll 复制 `service_` shared_ptr。context
  自己拥有 controller，调度 session 退出屏障保护 execute 尾部；销毁 detached
  frame/control 不会销毁 context。仍禁止活动 `block_on` 期间销毁 Runtime。

以下实验无稳定 HTTP 收益，未保留：共享队列 `try_pop()`、轮转窃取起点、
ready-positive 重试的有限 pause。没有改写队列 stub/最后节点退休协议，也没有
新增 poll 分配、全局锁、生产诊断计数或运行时诊断开关。

## 测量方法与边界

- Linux、GCC 13、C++23、`-fno-exceptions`、release；机器为 i7-14700KF。
- server CPU 0–15、client CPU 16–27，物理核不重叠。正式阶段另将 worker
  逐一固定在 0/2/4/6/8/10/12/14；4-worker reactor 在 14，8-worker reactor
  在 15（与最后一个 server 核共享 SMT）。不更改系统配置。
- 保存基线/候选二进制，每轮新进程，3 秒预热，12 client threads、400
  connections；4/8 workers 各 3 轮 15 秒交错 A/B，另检查 1600 连接和 1 worker。
- 采集 P50/P95/P99/P99.9、错误、存活、前后完整响应及每线程 CPU/context
  switches。CPU/请求来自 `/proc` CPU 时间差，不由 QPS 反推。
- 最初 8-thread wrk 的约 129 万 req/s 平台不是服务器上限：同一基线改用
  12 threads 达约 177 万。8-worker 正式样本仍可能受 client 饱和影响，
  4-worker 留有 client 余量；不把两种基准条件混算成优化收益。
- `perf_event_paranoid=4` 阻止 perf。strace 严重扰动负载，只用于发现可达
  路径，不能据此推算未追踪时的 syscall 频率；临时 yield 采样也只作归因。
- 同机闭环压测不证明开放负载延迟上界，不追认旧报告的 700 次 read errors
  或预热尾部异常已被本次修复解释。

原始二进制、脚本、JSON、wrk/server 日志和负向 mutation 证据保存在
`/tmp/opencode/muxio-scheduler-wrk/`。正式样本前缀为 `formal-`、
`formalstress-`、`formal-single-`，不与初筛或采样样本合并。

## 正式性能结果

以下为每组 3 轮的 QPS 和 CPU/请求中位数；延迟展示全部轮次（µs），
不把不同轮次的 percentile 合并成一个虚构的总体 percentile。

| workers | 版本 | req/s 中位数 | CPU µs/请求 | P50（各轮） | P99（各轮） | P99.9（各轮） |
| ---: | --- | ---: | ---: | --- | --- | --- |
| 4 | 基线 | 1,032,327 | 4.518 | 379/375/374 | 454/1124/444 | 1017/2627/772 |
| 4 | 候选 | 1,041,920 | 4.475 | 374/374/372 | 449/498/1805 | 830/1301/3061 |
| 8 | 基线 | 1,820,573 | 4.902 | 111/108/110 | 322/291/245 | 2482/1402/2458 |
| 8 | 候选 | 1,848,464 | 4.828 | 108/108/111 | 289/285/239 | 2030/1452/2536 |

4-worker QPS 中位数 +0.93%、CPU/请求 -0.96%；8-worker +1.53%/-1.50%。
这些小变化接近样本波动，8-worker 又受 client 上限影响，**不宣称显著吞吐提升**。
4-worker 候选第三轮 P99/P99.9 反而更差，因此也不能宣称普遍降低尾延迟。
12 个 400-connection 正式样本及其预热均无客户端错误，server 存活、前后响应正确。

### 高连接与单 worker 异常（不剔除）

| 负载 | 版本/轮次 | req/s | P99 µs | P99.9 µs | 正式 timeout |
| --- | --- | ---: | ---: | ---: | ---: |
| 4w/1600c | 基线 0 | 1,026,542 | 7957 | 538234 | 0 |
| 4w/1600c | 基线 1 | 1,021,961 | 1941 | 3375 | 40 |
| 4w/1600c | 候选 0 | 1,010,869 | 1833 | 2201 | 0 |
| 4w/1600c | 候选 1 | 1,021,586 | 1792 | 2272 | 0 |
| 1w/400c | 基线 | 266,953 | 1507 | 1837 | 26 |
| 1w/400c | 候选 | 266,831 | 1527 | 2151 | 0 |

1600c 预热：两轮基线分别有 129/9 次 timeout，候选第 0 轮有 1 次 read error；
候选第 1 轮无错误。所有正式样本 read/connect/write/status 错误为零。
诊断关闭样本没有逐任务时间线，不能确认这些异常究竟来自停车、公平性、
accept/连接建立或系统抖动，也不能将候选两轮正常当作尾部问题已经根治。

## 验收

- Linux epoll 完整 `xmake test -j4 --output-on-failure`：diagnostics off
  **293/293**、on **291/291**，包含 ASan/UBSan 目标；配置已恢复 off。
- 下游 mj 完整测试 **5/5**，含普通、ASan/UBSan 和 diagnostics App 集成目标。
- io_uring + diagnostics 的八个 ASan/UBSan 程序通过：parking、fairness、
  virtual_time、runtime_handle、event_lifecycle、tcp_io、diagnostics、completion_failures。
- `xmake run muxio_bench`、`muxio_bench_io`、`muxio_bench_chain`、`muxio_bench_sched`
  均成功；另保存相同 GCC 13/-O3 的基线/候选微基准，交错运行各三轮，无数量级回退。
- Windows MSVC 2022 x64/IOCP 相关目标：diagnostics off **17/17**、on **8/8**。
  覆盖新三个测试、scheduler、virtual_time、runtime_handle、runtime_failures、
  event_lifecycle、tcp_io，以及宏开启后的 diagnostics 和新测试。实际远端汇总及
  每条结果均检查，服务已断开；Windows sanitize 命名目标不代表 ASan/UBSan 覆盖。
- `pnpm docs:build` 通过。并发/生命周期审查未发现本轮生产代码阻塞项。

### 微基准（3 轮中位数）

| 指标 | 基线 ns | 候选 ns |
| --- | ---: | ---: |
| Local wake/schedule/resume | 168.76 | 169.44 |
| TCP 1-byte RTT | 8601 | 8636 |
| chain/op | 37.5 | 36.5 |
| WorkStealing yield storm，1 worker，ns/switch | 66.3 | 50.7 |
| WorkStealing yield storm，2 workers，ns/switch | 183.8 | 125.4 |
| WorkStealing yield storm，4 workers，ns/switch | 162.4 | 115.1 |

yield storm 为 10000 个协程各 yield 100 次。同机 CPU 0–15 限制下调度密集场景
有改善（1/2/4 worker 每次切换约 -24%/-32%/-29%），但它不是 HTTP 性能；
多 worker 结果仍有抖动，不能将微基准幅度套用到 mj。核心目标的约 0.4% 变化
只说明基本持平，不解释为退化或收益。基线/候选日志在原始数据目录的 `micro/`。

仍需在原生 macOS/BSD 上验证。Windows 完整 DNS 门禁的既有 Fake-IP 环境问题
不在本次更改范围；没有修改 Windows DNS、代理或系统 perf 权限。

## 后续：私有 LIFO 与共享就绪计数分离

以 `4bac999` 为本轮基线。原 `ready_` 同时统计共享队列和不可窃取的私有
LIFO 槽：其他 worker 找不到可执行任务时，仍可能因为私有任务而反复扫描、
`yield`。现在 `shared_ready_` 只统计本地可窃取 deque、injection、external
及其发布过程。私有槽存取不再对该计数做增减，省去每次私有交接的一对
调度器全局原子 RMW；这不意味着整个 poll 不再有全局原子操作。

共享任务仍在发布前计数，external 的 `prepare_schedule()`、epoch 快照后的
二次检查以及 ready-positive 重试保持不变。没有增加闲置 worker 计数、
自旋策略、批量出队、生产诊断字段或分支，三队列公平性不变。

不能只靠 `running_` 说明虚拟时间安全：它在选择任务之后才增加，poll 之间
也会归零。未改动的 `RuntimeContext::pending_runnables_` 在每次 enqueue
之前增加、poll 返回之后才退休，覆盖私有排队、已选中以及执行中的任务。
虚拟空闲的两次检查和 session quiescence 都保留该计数；owner 的 `next()`
也不会在自己的私有槽非空时返回空，因此其他 worker 可以停车而不会搁置
这个 owner 的任务。

### 新回归与验证

- `scheduler_parking.cpp` 在私有发布后才 arm，动态识别 owner，丢弃每个
  peer 的首次回调以排除发布前已通过空检查的旧回调。2/4 worker 各四次
  session 都要求其他 worker 在 owner 仍被测试 gate 持有、child 未运行且
  pending 为 2 时再次到达停车检查点。它证明停车资格，不证明内核实际睡眠。
- 临时 overlay 仅恢复旧私有计数域及对应取出减计数，原停车漏唤醒测试仍
  通过，新用例在释放 owner 前记录 `eligible=0x0 peers=0x1` 并失败（exit 1）；
  候选同参数构建 exit 0。失败之后才释放、排空，没有用 rescue 伪装进展。
- 普通 `scheduler.cpp` 在 1/4 worker、各四次 session 中运行 4096 次私有
  raw-runnable 重入；每次 poll 要求 ManualClock 仍为 0，排空之后 timer 才到
  10ms。存储位于 root frame 外；它覆盖重复间隙，正确性仍依据上述计数生命期，
  不声称强制了特定间隙交错。
- Linux epoll 全量 diagnostics off **293/293**、on **291/291**，包含
  ASan/UBSan；配置恢复 off。io_uring + diagnostics 的七个真实 ASan/UBSan
  程序通过：scheduler、parking、fairness、virtual_time、runtime_handle、
  tcp_io、event_lifecycle。下游 mj **5/5**，安装头文件与候选核对一致。
- Windows MSVC/IOCP 相关 tests 在 diagnostics off/on 各 **17/17**；新普通
  scheduler 虚拟时间用例和停车用例均实际执行。sanitize 命名目标不是 Windows
  ASan/UBSan。完整 DNS 门禁和原生 macOS/BSD 的既有限制仍在。

命令、退出状态、原始日志、负向 mutation、保存的同参数二进制及复现脚本均在
`/tmp/opencode/muxio-private-ready/`。Linux/Windows 首次 diagnostics-on 编译
均被 host 的 120 秒后台任务预算中断，保留日志但不算通过；扩大预算后续跑并
检查实际测试汇总，全量源代码未因此更改。

### 本轮性能与保留边界

双方从同一份 mj/llhttp 源码重建，GCC 13/C++23/`-O3 -fno-exceptions`，
`MUXIO_DIAGNOSTICS=0`；区别只有 Muxio 头文件。先在相同八个物理核 mask
上做不逐线程 pin 的交错 A/B，client 使用独立十二核、wrk 十二线程。

| 初轮条件 | QPS 中位数变化 | CPU/请求变化 | baseline P99.9 各轮 µs | candidate P99.9 各轮 µs |
| --- | ---: | ---: | --- | --- |
| 4w/400c，3×12s | -2.71% | +0.94% | 790/720/1125 | 767/700/1086 |
| 8w/400c，3×12s | -0.32% | +0.32% | 2899/1857/2462 | 2663/2883/2697 |
| 4w/32c，2×8s | -0.24% | +1.00% | 369/313 | 206/368 |
| 4w/1600c，2×8s | -0.61% | +0.71% | 2339/3313 | 2225/4844 |
| 1w/400c，2×8s | -1.16% | +1.17% | 1697/1836 | 1829/1783 |

每轮均新进程、预热三秒。初轮 **不是 HTTP 优化证据**；候选有吞吐和
CPU/请求不利结果，1600c 第二轮尾部也更差，不剔除。8-worker client
约 1170–1186%/1200%，仍不能当作服务器上限。

4-worker 初轮存在 worker CPU 时间及抢占差异，故限定追加三轮双方同等逐
线程 pin，再追加三轮反转起始顺序的不 pin 对照。查看追加结果之前固定
实用判据：若持续复现约 2–3% 吞吐损失、CPU/请求恶化超过 2% 或可重复
错误/尾部回退则暂停/撤回；这不是有统计功效的非劣性检验，也不覆盖初轮。

| 4w/400c 复核 | baseline → candidate QPS | CPU µs/请求 | QPS 变化 | CPU/请求变化 |
| --- | --- | --- | ---: | ---: |
| 同等逐线程 pin，3×15s | 1062385 → 1059999 | 4.375 → 4.388 | -0.22% | +0.28% |
| 不 pin 独立重复，3×12s | 1029484 → 1043459 | 4.365 → 4.438 | +1.36% | +1.67% |

没有稳定复现初轮 2–3% 吞吐损失，但也没有证明 HTTP 吞吐或 CPU 效率提升；
不能用 pin 结果抹掉不 pin 的不利样本，单 worker 结果也不能归因于 peer
停车。全部 36 个初轮/复核正式样本及预热 connect/read/write/status/timeout
错误为零。完整 P99/P99.9 各轮值、响应核对和配置区别保存在临时报告，不混合
两种 pin 条件，也不合并 percentile。

同参数构建、三轮交错的调度微基准中位数：

| 指标 | baseline ns | candidate ns | 变化 |
| --- | ---: | ---: | ---: |
| 单 owner yield，1 worker | 47.336 | 40.457 | -14.53% |
| 单 owner yield，4 workers | 49.010 | 42.587 | -13.11% |
| 单 owner yield，8 workers | 50.886 | 44.438 | -12.67% |
| 10000×100 yield storm，1 worker | 50.7 | 45.3 | -10.65% |
| 10000×100 yield storm，2 workers | 118.3 | 76.1 | -35.67% |
| 10000×100 yield storm，4 workers | 111.8 | 81.3 | -27.28% |
| Local wake/schedule/resume | 169.71 | 170.62 | +0.54% |
| TCP 1-byte RTT | 7954 | 7796 | -1.99% |
| flow delta/op | 14.6 | 15.6 | +1ns |

四个 `xmake run muxio_bench*` 对应目标均成功，无数量级回退。保留此最小
改动的理由限于：负向回归证明无效共享就绪条件被消除、私有交接少一对全局
RMW、调度密集场景有可重复收益。**不宣称 HTTP 提速或长尾根治**，也不继续
加入未经证实的批量通知或调度策略。复现与全部数据见临时目录的 `RESULTS.md`、
`README.md`、`summary.json`、`recheck-summary.json`、`micro/summary.json`。
