# ADR-049：限速按批计，队列满时读线程改写 spool

- 状态：Accepted
- 日期：2026-12-10
- 决策者：Redis Governance Platform
- 关联契约：契约 10、`ApplyPacer`、`IncrementalInbox`、`EncryptedSpool`、`ClusterSyncTaskRunner`、
  `StandaloneSyncTaskRunner`、ADR-040（第 5 节的说法由本文取代）、ADR-048

> **2026-12-18 修订（[ADR-054](ADR-054-spool-only-incremental-inbox.md)）**：第 2 节的两态协议与第 4 节的事件、计数器
> 已由 ADR-054 取代——内存队列删除，读线程只写 spool，写线程只从 spool 回放；`INCREMENTAL_OVERFLOW` /
> `INCREMENTAL_RESUMED` 事件与 `sync_inbox_overflow_total` / `sync_inbox_resumed_total` 一并删除。第 1 节（限速
> 按批）与第 3 节（游标回放与定位标记）不变，第 3 节的回放路径现在是增量的唯一路径。

> **2026-12-19 修订（[ADR-053](ADR-053-absolute-expiry-rewriting.md) 文末）**：spool 90% 背压的等待改为只在事务外
> 暂停、暂停时封掉活动段（否则限额低于段大小 ÷ 0.9 时读线程冻在线上；第 2 节表里"90% 背压不变"的那一行
> 不再成立），空闲的写线程也 prune；超过硬限由"写后抛 `IllegalStateException`、读线程重连重写同一条记录"
> 改为写前 `BLOCKED_SPOOL_LIMIT_EXCEEDED`。

## 背景

增量链路上有两件事在 2026-12-09 的实测里（HEAD `2d83fa2`，8 vCPU KVM、无 AES-NI、timer slack 50µs，私有
回环 Redis 5.0.7，132 字节的 `SET`）离设计都差得远：

1. **限速配多少不是多少。** 默认限速 5 万 ops/s，实际只有约 1.24 万 ops/s/任务；配在 1.3 万到 100 万之间
   都只有 1.2–2.9 万。原因是 `throttle()` 给每条命令 `parkNanos` 一次：要睡 20µs，实睡 58–77µs，
   5 万条就是 2.9–3.9 秒的额外睡眠。`throttleGate` 和 `lastApplyNanos` 又是 runner 外层的字段，一个任务的
   所有通道共用一把锁。
2. **写目标一慢，读线程就停，停久了重新全量。** 读线程把命令 `spool.append` 之后还要 `queueBudget.acquire`
   加 `queue.put`，队列（1 万条 / 32 MiB）一满就阻塞。worker 兜不住的部分压在源端的 replica 输出缓冲里
   （Redis 5 默认 `client-output-buffer-limit slave 256mb 64mb 60`），撑爆即断链。300 万条的突发下，默认
   限速读了 4.8 万条、不限速读了 86.9 万条，连接就被重置，任务 `BLOCKED_REQUIRES_FULL_RESYNC`。全量
   RDB 导入期间（`applyRdb` 在主线程上跑，`applyLive` 还没起）没有人出队，吸收的上限同样是 1 万条 / 32 MiB。

三个事实决定了改法：

- **spool 里每条命令都有。** 读线程一直是先 `spool.append` 再入队，入队只是给写线程的内存通知。所以
  "队列满"只需要换一条通知路径，不需要新的持久化语义。
- **写线程本身不慢。** 一批 1000 条落单目标节点约 36–40 万条/s，不限速时端到端 20–21 万条/s；慢的是限速
  自己的睡眠。但限速值低于源端速率时积压照样出现，所以两件事都要做：限速修好，积压由 spool 吸收。
- **ADR-048 的 ACK 规则已经就位。** ACK 不超过 `max(durableEnd, appliedEnd, streamBase)`，写线程落后时
  源端保留 backlog，worker 不丢、源端不删。

## 决策

### 1. 限速按批

- 新增包内可见的 `ApplyPacer`，每个任务一个，替换两个 runner 里的 `throttle()`、`throttleGate`、
  `lastApplyNanos`。
- `acquire(operations, bytes, rateLimitOps, bandwidthLimitBytesPerSecond)`：本批的耗时额度是"按条数折算的
  纳秒"和"按字节折算的纳秒"里大的那个，任一项限额不大于 0 表示该项不限。时间表是
  `start = max(now, nextFree)`、`nextFree = start + 额度`，`start` 在 `now` 之后才 `parkNanos(start − now)`，
  **一批只睡一次**。
- 空闲之后不积累额度：停下再起步的第一批不等，也不因此多出可以突发的量。限额每次调用现读，
  `updateLimits` 下一批生效。线程已经被中断时立即返回、中断标志保留，和原来 `parkNanos` 被打断后照常
  提交一致。
- 纳秒折算用整数，商加余数向上取整；乘法溢出时才退到浮点。
- **口径和调用点都没变。** 条数是计划出的目标命令数（standalone 每条源命令算 1），字节是批内
  `endOffset − startOffset + 1` 之和。普通批在 rewrite 之后、提交之前调一次，事务单元在单元提交之前调一次
  （条数是单元内的命令数）。
- 批的条数加一个上限：`min(配置值, max(1, ops 限额 / 5))`，落在 `incrementalBatchSize()` 里。默认 5 万
  对应上限 1 万，配置的 1000 不受影响，限速 1000 时一批 200 条。不加的话，低限速下一批 1000 条要睡 1 秒，
  暂停和停机都会跟着变慢。
- 回放（`replaySpool`）走的是同一个 `applyBatch`，所以恢复和全量收尾的回放也从逐条限速变成按批限速，
  语义不变。

### 2. 队列满时读线程改写 spool

新增包内可见的 `IncrementalInbox`，两个 runner 共用，每通道一个。它把队列、字节预算（原
`ReplicationQueueBudget`）和状态收进一把锁和一个条件变量；容量 1 万条、预算 32 MiB 沿用原值。

**两个状态**：`QUEUED` 和 `OVERFLOW`。

读线程 `publish(command)`，永远不等写线程：

1. `spool.append`，在锁外；
2. 进锁。处于 `OVERFLOW` 而写线程已经应用到 `spoolTail`（`applied >= spoolTail`）→ 切回 `QUEUED`；
3. `QUEUED` 且队列没满、预算够 → 预留并入队；否则第一次不满足时 `overflow()`：置 `OVERFLOW`，在同一个
   临界区里清空队列、释放它们的预算，被清掉那一段的尾 offset 记进 `spoolTail`。此后每条只写 spool，
   `spoolTail = command.endOffset()`；
4. 记下命令流是否站在 `MULTI` 里，`received` 推进，唤醒写线程。

`spoolTail` 是最后一条"不在队列里"的命令的 endOffset，被清掉的和只写 spool 的都算。切回队列的条件看它，
而不是只看只写 spool 的那一段，否则刚被清掉的 1 万条会被跳过。

写线程 `next(批上限, 250ms)`，返回流上按序的一批命令，空列表表示超时：

- `QUEUED`：从队列头部取，和原来一样。
- `OVERFLOW`：从 spool 读 `(max(applied, handedThrough), spoolTail]`，读到就返回。**读 spool 时不持 inbox
  的锁**，读线程照常发布。读到空，说明 spool 里 `spoolTail` 之前的都读过了：此时若
  `max(applied, handedThrough) < spoolTail`，就是 **spool 缺记录**，抛
  `SyncBlockedException("BLOCKED_REQUIRES_FULL_RESYNC", …)` 明确失败，而不是跳过去；否则等读线程。
  等之前先回到循环开头再看一次：读线程恰好在不持锁的那段时间里发布了命令的话，它唤醒的是还没开始等的
  写线程，不再看一次这条命令就要等到下一次发布或者超时。

让流保持完整的是四条：

- **只在 `QUEUED` 下入队，入队的只有读线程；离开队列模式只经由 `overflow()`，它在同一个临界区里清空
  队列。** 所以队列永远是流的一段连续区间，写线程拿到的命令按流的顺序，不论来自队列还是 spool。
- **spool 只从 `max(applied, handedThrough)` 起读**，没有东西被交付两次。重投也无害：`endOffset <= applied`
  守卫和 `SourceExecutionBatcher.consumedOffset` 都还在。
- **事务不会被拆到两个来源上。** `applied` 要等整个单元提交才前进，`MULTI` 之后的命令留在 spool 里，直到
  `EXEC` 落定。
- **`received` 在锁内、在通告之后推进**，"收到的都交出去了吗"总是一致的视图。

runner 里的判断随之变化：

| 位置 | 改后 |
|---|---|
| 读线程收尾退出 | `finishing && inbox.isEmpty() && !inbox.insideTransaction()` 且无未完事务。溢出态下队列本来就是空的，`MULTI` 的后半段可能还在 spool 里，所以要看命令流自己的状态，写线程的 assembler 落后于它 |
| 写线程收尾检查 | `inbox.drained()`：队列空，且 `max(handedThrough, applied) >= received`。然后才 `endOfInput()` / `assertCompleteTransactionInput()` |
| CAUGHT_UP 和离开 CAUGHT_UP | `inbox.isEmpty()`，即队列空。溢出态下积压再多队列也是空的，和原来"队列空即追平"的含义一致 |
| spool 用到限额 90% 时的背压 | 不变：读线程每条命令之后检查，睡 100ms |

全量阶段的顺序不变：读线程仍然先于 `applyRdb` 起跑。导入期间写线程不在，读线程溢出进 spool；导入结束后
`replaySpool()` 把 spool 从头到尾读一遍（含溢出的部分，这次回放没有改），`applyLive()` 起来后读到空就等
读线程的下一条，那一条发布时切回 `QUEUED`。队列里溢出前入队的旧命令会被守卫跳过。

### 3. 从 spool 追：游标读，加上位置标记

`EncryptedSpool` 新增：

- `ReplayCursor`：写线程在 spool 目录里站的位置（段号 + 段内字节位置），属于一个写线程，跨多次溢出
  复用。
- `replayCommands(cursor, afterOffset, throughOffset, maxCommands, maxBatchBytes, consumer)`：按顺序交付
  `afterOffset < endOffset <= throughOffset` 的记录，最多 N 条、M 字节（单条超限的独占一批），返回交付
  条数。游标停到最后一条已交付记录之后。一次调用只读到调用开始时各段完整的大小，正在追加的记录既不会被
  切半也不会被交付；下一次调用接着读，并自然读到期间新追加的。
- 游标每次调用至多被放回一次：它无处可站（第一次、或者换了目录），或者所在的段已经被 prune。那时它被放到
  `afterOffset` 之后的第一条记录之前；整段都结束在 `afterOffset` 之前的段连打开都不打开。

要游标的原因：原来的 `forEachCommandAfter` 每次调用都从每个段的段首重扫，按 1 MiB 一批去追平是平方级的。
明文段跳过一条记录约 170ns，加密段每条都要解密才能拿到 offset。

**位置标记**把"放回一次"的代价也压下去：`append` 在锁内、记录写完之后，在一段的第一条记录处、以及离上一
个标记 1 MiB 以上的记录处留一个标记（文件位置 + 该记录的 endOffset）。重新定位时取"endOffset 不超过
`afterOffset` 的最后一个标记"，从那里读，而不是从段头。标记在进程内存里：本进程追加过的段才有，别的
进程留下的段从段头读。

恢复 / 全量收尾的 `replaySpool()` 没有改，仍是 `forEachCommandAfter` 的一次遍历：它本来就是从头读到尾，
换成循环调 `replayCommands` 没有收益。

### 4. 可观测性

- 计数器 `sync_inbox_overflow_total`、`sync_inbox_resumed_total`，标签 `channel`。
- 任务事件 `INCREMENTAL_OVERFLOW gapBytes=<received − applied>` 和 `INCREMENTAL_RESUMED gapBytes=…`，
  每通道每类 60 秒内至多一条（源端速率贴着限速上下波动时会每几秒溢出一次）。事件由写线程发：事件是一次
  数据库写，读线程不做。2026-12-18 起积压改为按 MiB 记（`gapMiB=<MiB>`，一位小数），同一行追加任务当前限速
  `rateLimitOps=` / `bandwidthLimitMiBPerSecond=` 与本通道最近 1 秒的 `sourceMiBPerSecond=` / `targetOpsPerSecond=` /
  `targetMiBPerSecond=`：目标速率贴着某项限值而源速率更高是被限速，各项都低于限值是目标真的慢（限速是任务级的，
  多通道同时落后时按通道求和比）。

## 后果

同一台机器，改前是 2026-12-09 的 HEAD `2d83fa2`，改后是 2026-12-10 落地本文的提交，都是私有的回环实例：

| 项 | 改前 | 改后 |
|---|---|---|
| 限速 5 万 ops/s（默认，含带宽 100 MiB/s） | 约 1.24 万 ops/s/任务 | 49,816–50,013 条/s（写线程 49,719–50,002） |
| 限速 1 万 / 1 千 ops/s | 配 1.3 万到 100 万都只有 1.2–2.9 万 | 9,945 / 1,003 条/s（写线程 10,000 / 1,000） |
| 带宽限 5 MiB/s | — | 39,625 条/s，折 5.0 MiB/s |
| 不限速，单目标节点 | 约 20–21 万条/s | 195,773 条/s |
| 不限速，三节点目标 | 约 16 万条/s | 202,566 条/s |
| 限速 5 万，源端 15 万条/s 灌 300 万条 | 默认限速下读 4.8 万条后断链，`BLOCKED_REQUIRES_FULL_RESYNC` | 不断链；spool 峰值 341 MB；源端停写后按 50,013 条/s 追平 |
| 限速 5 万，源端 29.8 万条/s 灌 300 万条 | — | 不断链；spool 峰值 391.3 MB |
| 同上，AES_GCM | — | 读线程 7.2–7.4 万条/s，其余压在源端缓冲（211 MB）；不断链；spool 峰值 208.1 MB |
| 写线程停 30 秒，源端 5 万条/s | 队列满即停读，差额压在源端缓冲 | 读线程不停，停顿期间读 144.3 万条，spool 涨 236.7 MB；恢复后第一批 0.010s，19.15 万条/s 追平 |
| 同上，AES_GCM | — | 第一批 0.033s，7.4 万条/s 追平 |
| 限速 5 万，源端 4 万条/s，写线程停 10 秒，AES_GCM，256 MiB 的段 | — | 不断链；第一批 0.026s；57.23s 追平 268.9 万条（46,983 条/s）；追平后回到队列 |
| 重新定位到 256 MiB 段内 94% 深处（只测 spool） | 明文 227ms；AES_GCM 11,222ms | 明文 8ms；AES_GCM 55ms |

行为上的变化：

- **突发、暂停、全量导入期间的吸收量**从 1 万条 / 32 MiB 变成 spool 限额的 90%（`sync_task.spool_limit_bytes`，
  平台默认 50 GiB；cluster 每个通道是 `max(segmentBytes, spoolLimitBytes / 通道数)`），之后才走原有的 90%
  背压 → 源端缓冲 → 断链。
- **吸收的是"写目标侧慢于读"的那一部分**：限速低于源端速率、目标端抖动或变慢、暂停、全量导入。读线程自身
  的上限（明文约 20–21 万条/s/通道，AES_GCM 约 7.4 万条/s）以上的超出仍然压在源端缓冲，spool 帮不上：
  源端每批 10 条、不限速灌 300 万条时读线程到了 20 万条/s 的上限，连接照样被重置。
- **追平期间照样受限速**，和回放一致：限速 5 万、源端 15 万，每秒净涨 10 万条，能扛多久由 spool 限额决定。
- **追平要付 spool 读取代价**，只对溢出过的数据：从 spool 读的写线程是 19.15 万条/s（从队列是 20.3–20.8
  万），AES_GCM 下 7.4 万条/s。
- CAUGHT_UP 的含义不变：队列空且 `applied == received`。

**已知残留：**

- **FINISH 的 60 秒排空上限**在积压大、限速低时仍然会到：限速 1 万、积压 100 万条要 100 秒。以前到不了
  这么大的积压（早就断链了），现在更容易撞上。
- **追平不放开限速。** 改它会改变"限速"的含义，要做请单独说。
- **读线程自身的上限**（明文约 20–21 万条/s/通道，AES_GCM 约 7.4 万条/s）。源端 `repl-backlog-size` 和
  `client-output-buffer-limit` 是运维侧的调优。AES_GCM 下源端 15 万条/s 时源端缓冲到了 211 MB，离默认的
  256 MB 上限只剩 45 MB。
- **源端速率不低于限速时，通道停在 `OVERFLOW`**，直到源端的下一次写入才切回 `QUEUED`（切回发生在
  `publish` 里）。无害：溢出态下每条命令照常落 spool，写线程每 250ms 一轮去读。
- **位置标记是进程内的。** 重启后的恢复回放（`forEachCommandAfter`）仍然从段头扫，重启后第一次溢出的
  定位也没有标记可用：256 MiB 的段，明文 0.2–0.4 秒，AES_GCM 约 11 秒，现存的每个段各扫一遍（通常是最后的
  一两个）。
- **中间丢了一个段，live 路径发现不了**：它只在"读到空而 `after < through`"时报缺口。段只会被 prune 到
  游标之后，丢中间的段意味着盘坏了或被人删了；`forEachCommandAfter` 同样发现不了，本次之前就如此。
- 单条命令编码后超过 32 MiB 的，回放和尾部检查抛错（旧残留）。写目标侧没有多线程或分片并行。

## 替代方案与取舍

1. **三态协议（`QUEUED` / `OVERFLOW` / `BOUNDARY`）。** 送审稿里写线程追平后由读线程发布一个边界，写线程
   先读完 `(applied, B]` 再回队列。独立复核指出硬伤：`applied` 只在事务单元提交时前进，只写 spool 的尾巴
   若是 `MULTI`、或者落在事务中间，读完 `(applied, B]` 时 `applied < B` 仍然成立，会被当成缺口；事务还会
   被拆到 spool 和队列两个来源上。两态更简单也更稳，所以采用两态。
2. **逐条核对命令的连续性**（`start(N+1) == end(N) + 1`）。`SourceTransactionAssembler` 只查顺序，逐条核对
   要在每个交接点带上前后文；队列批按构造就是连续的，只有 spool 读空这一处需要查缺口。
3. **把队列加大，或者不加界。** 治的是症状：多兜的量仍然在堆里，撑不了几分钟的积压，GC 压力先到。
4. **读线程侧限速。** 读慢了 ACK 就慢，源端缓冲照样涨，只是把瓶颈挪了个地方。
5. **追平期间不限速。** 见残留：它改变"限速"的含义。
6. **盘上的位置索引。** 能让重启后的定位也走标记，但要加一种文件并处理它和段的一致性；现在的代价是恢复
   时现存每个段扫一遍，列为残留。
7. **`replaySpool()` 改成循环调 `replayCommands`。** 它本来就是从头读到尾的一次遍历，没有收益，不改。

## 落地与验证

1. `ApplyPacer`（新）、`ClusterSyncTaskRunner`、`StandaloneSyncTaskRunner`：限速按批，批的条数上限。
2. `IncrementalInbox`（新）、`ReplicationQueueBudget`（删除）、两个 runner：读线程 `publish`、写线程
   `next`、收尾和追平的判断、事件与计数器。
3. `EncryptedSpool`：`ReplayCursor`、`replayCommands`、位置标记。
4. 纯单测，不碰 Redis / MySQL：
   - `ApplyPacerTest`（9 条，假时钟，不睡觉）：两项都不限不等待；限 5 万时每批 1000 条的等待相隔正好
     20ms，批的大小混着来时累计等待等于总条数除以限速；带宽和条数哪个紧按哪个算；空闲后的第一批不等、
     也不多出额度；折算向上取整、乘法溢出也有结果；运行中改限速下一批生效；线程已中断时等待被截短、标志
     仍在，已带标志的线程不再等；每条命令的字节至少算 1。
   - `IncrementalInboxTest`（13 条）：放得下就入队，交出去之后 `drained()`；放不下的那一刻整个队列让给
     spool，写线程从 spool 读到整段；spool 里的都应用了才回到队列，交给写线程的 offset 严格递增；读线程
     溢出的同时写线程并发地取，拿到的 offset 恰好覆盖 1..N、不重不漏；事务躺在 spool 里也整个交给
     assembler；单条超过预算的命令进 spool 而不是挡住读线程；spool 里有缺口、或缺口在 spool 还留着的部分
     之外，都明确失败；`publish` 唤醒等待的写线程；读线程在写线程放开锁去读 spool 的那段时间里发布（只写
     spool 的一条，和让通道回到队列的一条），写线程读到空之后不等超时、立刻交出它；跟着命令流记 `MULTI`
     的状态；每次转换计一次数、事件一分钟至多一条；交不出一条命令的取批上限被拒绝。放不下和回到队列两条用
     明文和 AES_GCM 各跑一遍。
   - `EncryptedSpoolTest`（39 条，其中 7 条是游标读和位置标记，都用明文和 AES_GCM 各跑一遍）：游标读出的
     序列等于 `forEachCommandAfter` 的结果，新游标和一路读上来的游标都一样；`through` 停在中途时游标停在
     那条记录之前，放大之后接着读不丢不重；建好游标后继续 `append`，下一次读到新记录；游标所在的段被
     prune 之后接着读后面的段；超过批字节上限的记录独占一批，批也按字节切；游标不带到另一个 spool 的
     目录；标记每隔 1 MiB 留一个，定位时跳到不越过 offset 的最后一个，落在记录中间的 offset 不从越过它的
     标记起读。原有的回放和残尾用例不改，`forEachCommandAfter` 没动。
   - `ClusterTransactionExecutionTest`（3 条）、`StandaloneTransactionExecutionTest`（6 条）原样通过，
     `applyBatch` 的入参没变。
5. 全量单测通过（`sync-protocol` 175 条；`sync-service` 492 条，0 失败，122 条集成测试按环境变量门控
   跳过），`spotless:check` 通过。
6. 集成测试（2026-12-10，私有的 177xx 实例，`SYNC_IT_POLICY_VERSION=v3`）：
   `ClusterSyncTaskRunnerIntegrationTest` 15 条、0 失败、3 条门控跳过；
   `StandaloneSyncTaskRunnerIntegrationTest` 26 条、0 失败、11 条门控跳过。两个类各加一条
   `spillsABurstIntoTheSpoolWhileTheApplierIsRateLimited`：限速 5 千、突发 3 万条，任务不进 `BLOCKED`，
   结束后源和目标的键一致。

   同一次运行暴露了两条既有用例自己的问题，都改在用例上、代码没动：

   | 用例 | 现象 | 原因 | 改法 |
   |---|---|---|---|
   | `anUnknownCommandIsBlockedWithItsArgumentCountInTheRecord` | 带 `SYNC_IT_POLICY_VERSION=v3` 跑时 MSETNX 被应用、任务不进 `BLOCKED`（基线 HEAD 同样 6/6 失败，不带 v3 时 20/20 通过） | 用例的任务策略跟着环境变量走，v3 把 MSETNX 当作条件多键命令应用，是既有的设计 | 任务固定用严格策略 `{}`，和环境变量无关 |
   | `copiesADisklessFullSyncWithTheWritesBufferedDuringTheTransfer` | 目标比源快照多出最新的 20–120 个 `buffered:*` 键（基线 HEAD 重复 8 次失败 8 次） | 用例在写线程还在灌的时候比对两边的键集合；同步越快，比对越早落在灌数据的中途 | 等 `diskless-writer` 结束、再次追平之后比对（18,000 个键，值也一致） |

7. 基准（2026-12-10）：`/tmp/spool-bench` 下的隔离脚手架，不进仓库，驱动的是真实的 `ApplyPacer`、
   `IncrementalInbox`、`EncryptedSpool`，一个通道从私有的源节点到私有的目标。数字见"后果"。定位的代价
   另有一个只测 spool 的小基准：256 MiB 的段，重新定位到 94% 深处。
8. 活体（测试环境）还没有做，等确认。
