# ADR-052：恢复先续传探测，源端无法续传的通道在本 epoch 内重做全量

- 状态：Accepted
- 日期：2026-12-15
- 决策者：Redis Governance Platform
- 关联契约：ADR-040 §3（恢复入口与游标）、ADR-047（spool 目录绑定 epoch）、ADR-048 §2/§4（ACK 策略与
  组提交）、ADR-049（队列满改写 spool，重投无害）、ADR-050（并发槽位）、ADR-051（帧/事务限额）；
  本 ADR 修订 ADR-047：恢复可能在持锁下丢弃**一个通道**的本 epoch 目录。
  涉及 `StandaloneSyncTaskRunner`、`ClusterSyncTaskRunner`、`NativeSyncCoordinator`、
  `FullSyncProgressTracker`、`EncryptedSpool`、`WorkerSyncExecutionPort` / `WorkerSyncStatePort`。

## 背景

线上任务 81（`p2:6380` → `p1:6380`，集群源，3 个通道）在 RDB 已落盘、`RESTORING` 中途失败后恢复，
暴露出恢复路径的两个结构性问题（用户原话：“如果全量写入阶段失败，如果这个时候 resume 是先判断
checkpoint 还在 backlog 范围内吗，不然写入完 backlog 还是超过了，最终还是会断开”）：

1. **恢复不先探测，盲做完再连**。两个 runner 的恢复流程都是“有游标 → `replaySpool → PSYNC`；
   无游标 → **重放整份 RDB（可能数小时）→ replaySpool → PSYNC**”。源端 backlog 在重放期间持续前进，
   等 PSYNC 时偏移早已掉出 backlog，源端答 FULLRESYNC 且不落在我们的偏移上 → 确定性
   `BLOCKED_REQUIRES_FULL_RESYNC`。几小时 RESTORE 全部白做，唯一出口是人工“重新全量”（新 epoch，
   所有通道从 0 开始）。有游标的通道同样暴露：任务 81 的 `.222` 通道先回放了 ≈682 MB spool 再 PSYNC。
2. **无游标的通道撞缺口只能 BLOCKED**。它丢的只是时间——目标上的槽位是“一次不完整的 RESTORE”，
   重做全量是唯一出路，但代码把它当成与有游标的通道同样的终态。跨主机接管（旧 worker 死在别处，
   新主机没有 spool）更是必然 BLOCKED（“channel has no target checkpoint or local full RDB spool”）。

顺带发现的两处“看起来不对”的可观测问题：

3. `sync_full_progress` 的 upsert 用 `GREATEST(old, new)`（`WorkerSyncMapper`），恢复后重做的进度在界面上
   看着不动；恢复 runner 为每个通道新建 tracker，任一通道失败时会把**已完成全量的通道**的行改成
   FAILED（`channelFailed → FullSyncProgressTracker.failed()`，新 tracker 的 `completed=false`）。
4. `NativeSyncCoordinator.resume` 只看 `fullSyncEpoch == null` 决定恢复后的状态，有未完成全量通道的任务
   恢复后被标成 `INCR_SYNCING`；而 `INCR_SYNCING → FULL_SYNCING` 是非法迁移，状态必须在 RESUMING
   那一步就选对。

## 决策

### 1. 恢复先续传探测（connect-first），两个 runner、两个分支统一

恢复流程改成与全新启动相同的顺序（全新路径本来就是“先起读线程、再 `applyRdb`、再 `replaySpool`”）：

```
publishFence()
游标?  → replicationId/sourceDatabase 取游标；applied=persisted=游标偏移；incremental=true
无游标 → metadata=spool.fullMetadata()；replicationId 取之；applied=persisted=baseOffset
continuation = spool.durableEndOffset() >= 0 ? durableEndOffset : (游标偏移 | baseOffset)
received = continuation
PSYNC(continuation) ── CONTINUE ──────────────────────────────► 起读线程
                     ─ FULLRESYNC 恰在我们的偏移(空闲分片) ──► drain 后继续（现有逻辑不变）
                     ─ 缺口/replid 变了 ─┬─ 有游标 ───────────► BLOCKED_REQUIRES_FULL_RESYNC（同今天，只是不再白等几小时）
                                         └─ 无游标 ───────────► 进入 §2（开关关闭则同今天 BLOCKED）
无游标：applyRdb(baseOffset)（本次尝试的进度从 0 计，见 §3）
replaySpool()；applyLive()
```

- **续传偏移用 spool 末尾而不是游标偏移**：有游标分支今天 PSYNC 的偏移是回放后的 `applied`（= spool
  末尾）；现在先连，所以显式取 `durableEndOffset`（RDB 不是命令记录，没有记录时为 -1，此时退回
  游标/baseOffset，与今天等价）。游标分支的 `replaySpool()` 仍从游标偏移开始。
  2026-12-19 修订（[ADR-055](ADR-055-task-level-memory-incremental-buffer.md)）：续传点推广为
  `max(游标偏移, spool 末尾)`，两个 runner 的 `continuationOffset` 同改。spool 相里末尾不小于游标，结果与本文
  相同；`buffer_mode = MEMORY` 的任务追平后命令不再落盘，末尾停在切换点（或没有记录），这时取游标。
- **为什么先起读线程再回放是安全的**：`IncrementalInbox.next()` 在 QUEUED 态不过滤已应用命令，但两个
  runner 的 `applyBatch` 都跳过 `endOffset <= applied`（ADR-049“重投无害”）；ACK 策略
  `acknowledgeUpTo(spool, applied)` 保证不 ACK 既未落盘又未应用的记录；spool 90% 水位背压照旧。全新
  路径已按此顺序运行，不是新组合。`replaySpool` 的 `forEachCommandAfter` 对段大小取快照，读线程边追边写
  不会让回放停不下来。
- **为什么用 PSYNC 的回答而不是 `INFO replication` 推算**：PSYNC 回答是唯一真值（同时覆盖 backlog
  释放、replid 变更、failover），`repl_backlog_first_byte_offset/histlen` 只是启发式且要多开一条连接。
- **在线路径不动**：`readLoop → reconnect(offset) → connectPartial(offset,false)` 缺口仍然抛 BLOCKED，
  既有在线断链用例语义不变。

### 2. 无游标通道在本 epoch 内重做全量（开关：默认开）

**触发**（仅无游标通道）：① PSYNC 被拒（`SOURCE_BACKLOG_GAP`：缺口 / replid 变更）；② spool 没有
`fullMetadata`（`SPOOL_METADATA_MISSING`：跨主机接管、旧目录被锁后走 takeover 目录）。

**步骤**（两个 runner 相同）：

1. 关掉刚被拒的源会话；记事件
   `FULL_RESYNC_STARTED channel=<c> reason=<SOURCE_BACKLOG_GAP|SPOOL_METADATA_MISSING> continuationOffset=<n> fromReplId=<id> toReplId=<id> sourceOffset=<n>`
   （集群走 `targetEvent`，单机走 `reportRecovery("FULL_SYNCING", …)`；ADR-041 §2 不含 key/value）。
2. **丢弃该通道的 spool**：不新写 `reset()`（要复位十几个字段，易漏），而是**关掉旧 `EncryptedSpool` 后用
   `recovery=false` 新建并 `prepare()`**——这正是 ADR-047 “开始本 epoch 的启动只用自己的目录并清空它”
   的路径（`prepare() → wipeFreshEpochDirectory()`，持 `.owner.lock`，只删本通道目录、fsync）。同一 JVM
   内必须先关旧的再建新的，否则 `OverlappingFileLockException`。单机的 `prepareSpool()` 抽成
   `openSpool(boolean fresh)`，保留 `SpoolLockedException → takeover-<uuid>` 回退。
3. 新建 `IncrementalInbox`；`sync.deleteFullProgress(taskId, epoch, channel)`（见 §3）。
4. **复用全新启动的全量主体**：集群 `freshFull()`；单机直接走 `spoolRdb(source, full)`。fence 在恢复
   顶部已经发布，同一 generation；`applyRdb` 末尾照常写游标。
5. 集群 `Channel` 的 `spool`/`inbox`/`fullProgress` 由 `final` 改为可替换（`volatile`，
   `channelFailed` 会从别的通道线程关闭它们），runner 侧 `phase` 若为 `RESUMING` 则置 `FULL_SYNCING`。

**为什么按通道重做是正确的**：集群每个通道是独立的源分片与独立复制流，槽只属于一个分片，通道之间没有
跨通道顺序约束；“一个通道晚做全量”与全新启动里“各通道进度不同”是同一种情形。fan-in 逻辑已有：该通道
`applyRdb` 完成后 `incremental=true`，全通道增量时 `channelIncremental()` 报 INCR_SYNCING，再 CAUGHT_UP。

**开关**：`sync.engine.resume-fresh-full-on-backlog-gap`（默认 `true`，env
`SYNC_ENGINE_RESUME_FRESH_FULL_ON_BACKLOG_GAP`）。关闭时无游标通道撞缺口仍 BLOCKED（但已不再白做 RDB
重放）。工厂 `create()` 对两个 runner 调 `configureResumePolicy(boolean)`，与 `configureSpoolFsync` /
`configureReplicationLimits` 并列；runner 字段默认 `true`，旧单测构造器不受影响。

### 3. 进度与状态做真

- **进度按本次尝试重置**：新增 `WorkerSyncExecutionPort.deleteFullProgress(taskId, epoch, channel)`
  （`DELETE FROM sync_full_progress WHERE task_id=? AND full_sync_epoch=? AND channel_id=?`，主键前缀）。
  两处使用：重做全量（§2）前；无游标通道**重放本地 RDB**前——否则 `GREATEST` 让重放看着不动。重放前
  新建 tracker，并用新增的 `EncryptedSpool.rdbBytes()`（RDB 的**线上长度**，从文件分块框架读出，
  `full.rdb.plain|enc` 两种格式与 V1 旧格式一致）调 `startReceiving(b)+rdbReceived(b)`，界面能看到
  “已接收/解析/写入”的真实本次进度；单机 `applyRdb` 里的惰性 `startReceiving(-1)` 分支随之消失。
- **未启动的 tracker 不写 FAILED**：`FullSyncProgressTracker` 加 `attemptStarted`（`startReceiving` /
  `rdbReceived` 置位），`failed()` 在未置位时直接返回。恢复 runner 里已完成全量的通道不再被改成 FAILED
  （任务 81 的 `.222`）。
- **状态在 RESUMING 那步选对**：`NativeSyncCoordinator.resume` 改为
  `fullSyncEpoch == null || service.hasUnfinishedFullProgress(taskId, epoch) ? FULL_SYNCING : INCR_SYNCING`；
  新端口方法 `WorkerSyncStatePort.hasUnfinishedFullProgress`（`lane=-1 AND status<>'COMPLETED'`）。
  **不能用 `sync_channel_checkpoint.status`**：`updateChannelThrottled` 每秒把它写成 RUNNING。配合上面的
  守卫，“status≠COMPLETED ⇔ 该通道本 epoch 全量未完成”成立。唯一的窄窗口：进度行缺失（进度 upsert 在
  MySQL 故障时被吞掉）时协调器会选 INCR_SYNCING，随后某通道重做全量——runner 的运行时 phase 仍是
  FULL_SYNCING，任务状态等该通道进入增量后由 fan-in 补齐，只是这段时间界面状态偏乐观。
  **游标分支补 `incremental = true`**：今天恢复 runner 的所有通道 `incremental` 都是 false，全靠协调器
  直接标 INCR_SYNCING；改成 FULL_SYNCING 后必须由 runner 报 INCR_SYNCING。

## 后果

- **PRESERVE 残留语义（与“重新全量”的差别，必须知道）**：同 epoch 重做不会再 FLUSH 目标；PRESERVE 模式
  下，首轮已经 RESTORE 到目标、之后在源端被删除的 key 会残留（新 RDB 不含它、旧 spool 里那条 `DEL`
  被丢弃）。这与 restart-full + PRESERVE 是同一类已知语义（PRESERVE 从不删 RDB 里没有的 key），只是窗口
  更窄。要绝对干净仍用“重新全量”（新 epoch + 目标重置）。FLUSH 模式不受影响（目标在 START 时已清空）。
- **混部须全量升级 worker**：旧 jar 的 worker 若接管同一任务，仍走旧的“盲做再 BLOCKED”路径；本 ADR 不改
  磁盘格式，新旧 jar 读同一目录是安全的，只是行为不同。
- **事件可读**：`FULL_RESYNC_STARTED` 事件带 reason 与偏移，运维能直接判断是 backlog 缺口还是 spool 缺失。
- **零 DDL、零契约变更、零 spool 磁盘格式变更、前端零改动**（事件原文展示；`blockedReasonLabel` 不变）。
- **有游标的通道撞缺口仍 BLOCKED**：它丢的是增量数据，重做全量是运维决策（RESUME 越不过去时再
  “重新全量”）。若希望也自动化，是同一机制的扩展。

## 替代方案与取舍

- **`INFO replication` 推算 backlog 是否覆盖偏移**：启发式（`repl_backlog_first_byte_offset` 与
  `histlen` 不含 replid 变更、failover），且要多开一条连接；PSYNC 回答本身就是真值，弃。
- **整任务自动 restart-full**：一个通道的缺口让所有通道从 0 重做，代价是数量级的；按通道重做利用了
  “通道 = 独立复制流”的事实，弃整任务方案。
- **检查点通道也自动重做**：丢的是增量数据，静默重做会把数据缺口藏起来；保持 BLOCKED 让运维决策。
- **放宽 `INCR_SYNCING → FULL_SYNCING`**：状态机里 FULL→INCR 是单向的，放宽会让“增量中”状态失去意义；
  改为在 RESUMING 那步选对状态，弃放宽。
- **新写 `Channel.reset()` 复位字段**：要复位十几个字段，易漏；关旧 spool 走 ADR-047 的 fresh-prepare 路径
  更稳，弃。

## 落地与验证

- 代码：`StandaloneSyncTaskRunner`（`runRecoveryPipeline` 重排、`freshFullOnResume`、`restartFullProgress`、
  `connectPartial(long)`、`openSpool/newSpool/newInbox`、`configureResumePolicy`）；
  `ClusterSyncTaskRunner`（`freshFull/spoolAndApply/runRecovering/freshFullOnResume/restartFullProgress`、
  `newSpool/newInbox/newTracker`、`channelFullRedone`、`configureResumePolicy`）；
  `NativeSyncCoordinator.resume` 状态规则；`EncryptedSpool.rdbBytes()`；`FullSyncProgressTracker`
  `attemptStarted` 守卫；`WorkerSyncExecutionPort.deleteFullProgress`、`WorkerSyncStatePort.hasUnfinishedFullProgress`
  （`WorkerSyncMapper` / `WorkerMyBatisSyncRepository`）；`StandaloneSyncTaskRunnerFactory` 开关透传。
- 配置：`application.yml`、`deploy/conf/redis-ops.env.example`、`deploy/config/application.yml.example`。
- 单测：`FullSyncProgressTrackerTest`（未启动的 tracker `failed()` 不写行；启动过的仍写 FAILED）、
  `EncryptedSpoolTest`（`rdbBytes()` 两种模式等于线上长度、discard 后为 0）、`EncryptedSpoolEpochLayoutTest`
  （同 epoch 关闭后以 `recovery=false` 重新 `prepare()` 清空 RDB/metadata/段）、
  `NativeSyncCoordinatorTest`（`hasUnfinishedFullProgress=true` → RESUMING 转 FULL_SYNCING）、
  `StandaloneSyncTaskRunnerFactoryTest`（开关透传到两个 runner，默认开）。
- 集成测试（真实 Redis，`StandaloneSyncTaskRunnerIntegrationTest` / `ClusterSyncTaskRunnerIntegrationTest`）：
  ① 单机首个 runner 在 RDB 落盘后、应用前停下（applier 在 start 前 pause，目标无游标）→ 释放源端 backlog →
  恢复 runner **先探测**（`RECOVERY_FROM_PSYNC` 事件在前，探测前没有任何进度 upsert）→ 自动全量（事件
  `FULL_RESYNC_STARTED channel=standalone reason=SOURCE_BACKLOG_GAP`，`fromReplId ≠ toReplId`；`deleteFullProgress`
  被调；CAUGHT_UP；目标 key 齐；宕机期间的写在目标上）；② 同场景开关关闭 → `BLOCKED_REQUIRES_FULL_RESYNC`
  （事件 `FULL_RESYNC_REQUIRED … reason=BLOCKED_REQUIRES_FULL_RESYNC`），且没有任何 `deleteFullProgress` /
  进度 upsert，目标 RESTORE 计数不变（证明不再白做）；③ takeover 目录场景（epoch 目录被别的持有者锁住 → 回退
  目录无 metadata）→ 自动全量（`reason=SPOOL_METADATA_MISSING`）成功；④ 集群：三个通道停在 RDB 落盘后
  （无游标），其中一个通道的 master 释放了 backlog → 该通道重做全量（`SOURCE_BACKLOG_GAP`），另两个通道重放
  本地 RDB 后续传，任务 CAUGHT_UP，三个 master 上宕机期间的写入都在目标上；第二次恢复删掉该通道的游标
  （spool 已无 RDB）→ `SPOOL_METADATA_MISSING` 重做，另两通道从游标续传，`deleteFullProgress` 与进度 upsert
  只针对该通道。⑤ 既有在线断链 / PSYNC 恢复用例（`ClusterSourceFailureIntegrationTest`、两个 runner 的恢复
  用例）语义不变、保持绿色。
- 顺带修正 `ClusterSourceFailureIntegrationTest` 一处既有的偶发（与本 ADR 无关）：三处“空闲样本”的取样
  （`startAndCatchUp` 的首个 RPO=0 样本、CLUSTERDOWN 后的恢复样本、NOPERM 后的降级样本）改为显式取
  `targetBytesPerSecond()==0` 的样本。原因：Redis 5 源端每 10 s 向副本发一个 PING（首个 PING 相对链路
  建立的相位在 0–10 s 内均匀分布，私有实例实测），被跳过的 PING 仍推进 `applied`；它落入取样窗口时
  `estimated_lag_seconds` 按 ADR-043 的定义是 `0 / targetRate = 0` 而不是 null，原断言随机失败。
