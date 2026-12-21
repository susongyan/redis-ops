# ADR-054：砍掉增量内存队列：读线程只写 spool，写线程只用游标回放

- 状态：Accepted
- 日期：2026-12-18
- 决策者：Redis Governance Platform
- 关联契约：ADR-049（队列满时读线程改写 spool：第 2 节两态协议与第 4 节事件、计数器由本文取代，限速
  按批与游标回放不变）、ADR-040（目标侧两段式重放模型，第 5 节）、ADR-048（组提交与回放提速）、
  ADR-051（增量批字节上限）、ADR-052（恢复先续传探测）、ADR-053（接收时间索引，逐字节保留）。涉及
  `IncrementalInbox`、`EncryptedSpool`（`replayCommands`/`ReplayCursor`/定位标记，不动）、
  `ClusterSyncTaskRunner`、`StandaloneSyncTaskRunner`。

## 背景

ADR-049 之后读线程（readLoop）与写线程（applyLive）之间是一个两态协议：`QUEUED` 态下命令进
10,000 条 / 32 MiB 编码字节的内存队列（不可配），队列满即转 `OVERFLOW`、清空队列，写线程改用游标从
spool 回放，追平后读线程再回到队列。但 `publish` 本来就是**每条先 `spool.append` 再入队**——队列只是
spool 前面的一层内存预读缓存，不是绕盘旁路；它能省下的只有写线程回放时的一次解码。

2026-12-18 的微基准（`/tmp/spool-bench/qvs`，无 Redis，8 vCPU KVM、无 AES-NI）把两种交付方式放在同一
读入速率下对比：

| 命令大小 | 纯 spool 对队列的吞吐差 | 代价 |
|---|---|---|
| 小命令（132 B `SET`） | 0% | 写线程 CPU 与分配约翻倍 |
| 100 KB 值 | 0% | 同上 |
| 1 MiB 值 | −3…−5% | 同上 |

调大队列不换吞吐：不限速时卡在读线程（≈20–21 万条/秒/通道），限速时卡在限值。读线程每 MiB 的拆解
（`/tmp/spool-bench/rc`）：解码 0.59 ms、CRC 0.52 ms（本机无 `pclmulqdq`）、文件写 ≈1.25 ms CPU——
大头在读线程与盘，不在队列。同日线上看到的另一件事：100 KB–1 MB 的大 value 很快冲破 10,000 条 /
32 MiB 的队列，任务实际上长期活在 `OVERFLOW` 态，纯 spool 路径早已是事实上的主路径。

两态协议换来的这点收益，代价是一整套只为它存在的机制：溢出/恢复的翻转与上报、"`QUEUED` 态下队列
是流的连续窗口"这个不变量、两条取批路径、读空之后"再看一眼"的 `replayedThrough` 逻辑、读线程 FINISH
检查在 `OVERFLOW` 态恒真。这是一次**用简化换复杂度**的决策，不是为了提速。

## 决策

`IncrementalInbox` 只剩一条路径：读线程把每条命令写进 spool、推进"已收到"offset，从不等写线程；写线程
用游标从 spool 回放到"已收到"的位置。纯 worker 改动：零 DDL、零契约变更、零配置项、零 spool 记录格式
变更；ADR-053 的接收时间索引（采样环 + 密封边车 `receive-times.bin`）逐字节保留。

1. **`publish`**：`spool.append` → 锁内 `trackTransaction` → `received` 推到记录尾 → ADR-053 采样 →
   `changed.signal()` → 锁外 `snapshotIfDue()`。没有入队分支，没有容量/预算判断。
2. **`next(maxCommands, timeoutNanos)`**：锁内取 `after = max(已应用, 已交给写线程)`、`through = 已收到`，
   **只有 `after < through` 才读**——每次回放都是生产性的；读 spool 时不持 inbox 锁，读线程照常发布；
   读到非空 → `handedThrough = 末条 endOffset`、返回；读到空而 `after < through` →
   `BLOCKED_REQUIRES_FULL_RESYNC`（"the sync spool is missing the commands between offsets …"，spool 缺记录，
   不跳过）；没有区间 → 在锁内等 `changed`，最多剩余的超时。检查与等待同在锁内、信号也在锁内发，不会丢
   唤醒，不再需要"读空后再看一眼"。
   - **读空即缺记录的依据**：每条发布的命令都先落了 spool 才推进 `received`，而 `received` 总落在记录尾
     或流的起点 offset 上（`append` 在 spool 锁内 `flush`，`standing()` 在同一把锁下取段大小）；prune 只
     删尾 offset ≤ 已持久 ≤ 已应用的段，不会删掉未应用的。所以区间里有 offset 却读空，只能是 spool 缺
     记录。这个检查从"只在 `OVERFLOW` 态做"变成**每批都做**，比原来更严，且不会误报。
   - **`handedThrough` 必须留**：`applyBatch` 在 MULTI 中间停下时（事务未闭合、命令留在装配器里），已应用
     落后于已交出，游标要跟后者；`max(两者)` 同时覆盖首次调用（游标在 −1）。
   - **字节上限**：回放单批受 `incremental-apply-batch-max-bytes`（默认 4 MiB）约束——原来是收件箱私有的
     1 MiB 常量；超大命令独占一批，runner 的 `applyOrdinaryBatch` 再按条数/字节二次切批，目标事务的
     大小上限与原来相同。
   - **三条启动路径都安全**：全新全量时 `received = applied = full.offset()`，区间为空、直接等；同 epoch
     续传时读线程先于 `replaySpool()` 起跑（ADR-052），`replaySpool` 按已应用 offset 应用到快照为止，
     之后第一个 `next()` 从 `max(已应用, −1)` 起回放——正好只回放快照之后读线程追加的那段，不重放已
     应用的、也不误报缺记录；无游标通道重做全量时，新建收件箱之后才有 `received` 推进，窗口里没有读写
     线程。
3. **`drained()`** = 锁内 `max(handedThrough, 已应用) >= 已收到`，即"已收到的都已交给写线程"，取代
   `isEmpty()`。CAUGHT_UP 的进出仍按它判：`!drained()` ⇒ 已应用 < 已收到。
4. **读线程的 FINISH 检查不再看收件箱**：只留 `finishing && !inbox.insideTransaction() &&
   !transactionBatcher.hasOpenTransaction()`——读线程在事务外的第一个循环顶退出，读到的都在 spool 里，
   由写线程的 `finishing && reader 结束 && inbox.drained()` 门负责取完再 `endOfInput`。**不能**让读线程
   等 `drained()`：源端持续有写入而写线程被限速时，"取完"和 1 s 读超时都永远等不到，FINISH 永不完成。
   FINISH 的边界因此与原 `OVERFLOW` 态一致（不是原 `QUEUED` 态的"队列空"）。
5. **事件与计数器一并删除**：`INCREMENTAL_OVERFLOW` / `INCREMENTAL_RESUMED` 事件、
   `sync_inbox_overflow_total` / `sync_inbox_resumed_total` 计数器随队列消失。"是否被限速"由通道表的
   源/目标速率对任务限速回答（目标速率贴着限值而源速率更高 = 被限速；限速是任务级的，多通道同时落后
   时把各通道 target 速率相加再比），详情页的"正在被带宽限速"提示照旧。
6. **构造器收敛**（包内可见，去掉容量/预算/事件参数）：3 参（mock spool 的测试，不采样）、4 参
   `+ replayBatchBytes`、7 参 `+ clocked / sourceMinusLocal / journalFailed`（两个 runner，时钟取系统）、
   9 参 `+ nanoTime / epochMillis`（ADR-053 测试）。校验只剩 `replayBatchBytes < 1` →
   `IllegalArgumentException`。
7. **不要开关**：spool 格式不变，回退 = 回退 jar；新旧 worker 可以先后接管同一个 spool 目录，混部安全，
   platform 不必先行。

## 后果

- **写线程的 CPU 与分配约翻倍**（每条命令回放时重解码，值分配约 3×），吞吐不变。这是已知的、接受的代价；
  消除它的做法另立项（见下）。
- **每批一次 spool 目录列举**（`standing()`，≈20 µs + 3 µs/段）：2 段下不到 1% CPU，50 GiB 积压（200 段）
  ≈0.6 ms/批，摊到一批上千条命令上可忽略。
- **缺记录检查每批都做**：比原来严，且由上面的不变量保证不误报。
- **内存**：增量阶段不再驻留 10,000 条 / 32 MiB 的命令，只剩在途批与事务装配器。
- **可观测性**：发版后 `/actuator/prometheus` 里 `sync_inbox_*` 两个序列消失，引用它们的看板会空（已知）。
  更直接的"被限速耗时"指标归到任务级 Prometheus 指标（尚未立项）。
- `next` 的 250 ms 上限不变 → 暂停/取消/租约检查的节律不变；PAUSE 期间不调 `next`，恢复后从游标续读。
- 90% 的 spool 背压仍在两个 runner 的读循环里（`ClusterSyncTaskRunner.java:1142`、
  `StandaloneSyncTaskRunner.java:748`），不受影响。2026-12-19 修订（[ADR-053](ADR-053-absolute-expiry-rewriting.md)
  文末）：等待改为只在事务外、停下时封掉活动段、空闲的写线程也 prune，超硬限由写前
  `BLOCKED_SPOOL_LIMIT_EXCEEDED` 封任务——否则限额低于段大小 ÷ 0.9 时读线程冻在 90% 线上。
- 2026-12-19 修订（[ADR-055](ADR-055-task-level-memory-incremental-buffer.md)）：纯 spool 仍是 `SPOOL` 任务
  （默认）唯一的增量路径，但不再是唯一的路径——`sync_task.buffer_mode = MEMORY` 的任务追平后切到内存相，
  命令只经按任务共享的内存池交给写线程，进程内不回落 spool；续传点由"spool 末尾"推广为
  `max(游标, spool 末尾)`，本文的路径在 spool 相里结果不变。

## 没选的做法

- **更大的队列**：不换吞吐；而且线上早被大 value 冲破，等于没有。
- **保留队列当预读缓存 + 开关**：为没有实测收益的东西养两条要各自正确的路径。
- **缓存 spool 的目录列举**：要处理 `rotate`/prune 的失效，不值得和这次绑在一起。
- **回放免重解码（零拷贝/池化缓冲）**：CPU 翻倍是这次接受的代价，另立项。
- **读线程 FINISH 等 `drained()`**：持续写入 + 限速下永不完成（设计核查时发现）。
- **"被限速"耗时指标（`ApplyPacer` park 时长）**：比删掉的事件更直接，作为任务级 Prometheus 指标的第一版
  内容（尚未立项）。

## 落地与验证

- `IncrementalInbox` 重写（472 行，原 748 行）；`ClusterSyncTaskRunner`、`StandaloneSyncTaskRunner`：
  `newInbox()` 去掉事件与计数器，`reportTransitions` 删除，`isEmpty()` → `drained()`，读线程 FINISH 谓词
  去掉收件箱项；`application.yml` 的 `incremental-apply-batch-max-bytes` 注释改写。
- `IncrementalInboxTest` 26 条 = ADR-054 组 14 条 + ADR-053 组 12 条（后者逐字节未动）：流序交付、按
  "已交出"而非"已应用"推进游标所以不重交、从直接回放已应用的后面读、读线程跑在前面的 2 万条并发
  （256 KiB 段、 uneven 批）恰好一次、事务整单元交给装配器、超大命令独占一批、spool 缺记录（两处）、
  唤醒等待的写线程、写线程读 spool 期间读线程发布的命令下一次 `next(…, 0)` 立刻拿到且不等、事务状态
  跟随流、`drained()` 的进出、`replayBatchBytes`/`maxCommands` 非法的拒绝、按回放字节切批 + 超大独占。
- `StandaloneTransactionExecutionTest` 改 3 参构造器；`SourceExecutionBatcherTest` 的一条注释改写。
- 两条 IT `spillsABurstIntoTheSpoolWhileTheApplierIsRateLimited`（Cluster / Standalone）删掉事件断言，
  改以行为证明 ADR-049 的点：burst 之后 `received − applied` 仍大于半个 burst、目标 `dbsize` 仍落后，
  随后 ≥4 s 的限速追平；Cluster 版另经 `upsertChannel` 的检查点证明收到侧已到 burst 尾。**2026-12-19
  活体已过**：私有 177xx/277xx 实例、detached worktree 叠加 ADR-053 kill -9 修订的 4 个文件（`run-tree.sh`），
  Cluster 1 run / 0 failures / 8.569 s，Standalone（端口在 worktree 里临时改成 17721/17722）1 run /
  0 failures / 8.526 s。64 MiB fsync 批量下的大 value 读入、高速率 kill -9 后续传见 ADR-053 的活体节。
- 本机单测（JDK 21，`mvn test -DREDIS_SYNC_IT=false -DREDIS_SYNC_CLUSTER_IT=false`）：sync-protocol
  198 条、sync-service 574 条（128 条 IT 按门控跳过）全绿；过滤 `spotless:apply` 改了 4 个文件
  （两个 runner 与两个 IT 的换行、`IncrementalInboxTest` 的格式），无过滤 `spotless:check` 绿。
