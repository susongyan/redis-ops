# ADR-050：并发槽位与租约解耦，以及控制作业等待延后

- 状态：Accepted
- 日期：2026-12-14
- 决策者：Redis Governance Platform
- 关联契约：契约 3、契约 5、`SyncTaskRunner`、`NativeSyncRunnerManager`、`NativeSyncCoordinator`、
  `SyncControlWorker`、`NativeSyncRecoveryWorker`、`WorkerControlJobMapper`

## 背景

2026-12-02 排查同步启动路径时暴露了两处叠加放大的缺陷，复核中又补出若干关联竞态：

1. **僵尸 runner 永久占槽。** `NativeSyncRunnerManager` 原先用 `Semaphore(max-concurrent-tasks)`（默认 `2`）卡并发；
   runner 进入 `BLOCKED` / `FAILED` 后故意留在 `active` 里继续续租，以保住本机磁盘上的加密 spool 亲和（便于 `RESUME` 原地重建恢复），但信号量许可直到 `remove()` 才归还。只要一台 worker 上有 2 个任务曾进过 `BLOCKED`/`FAILED`，并发名额就永久归零：之后无论启动新任务还是手动 `RESUME`，都立即抛 `IllegalStateException("sync worker concurrency limit reached")`，经 `failIfPossible` 把原本可恢复的任务直接打成 `FAILED`。
2. **控制作业把暂时性等待当失败烧光重试次数，且耗尽无痕。** `async_job.max_attempts` 默认 3 次，指数退避累计仅约 6 秒。
   并发满或另一 worker 暂持租约时，作业走 `retryOrFail` 几秒内即耗尽转 `FAILED`，且不向 `sync_task_event` 写入任何记录，任务静默卡在 `STARTING`/`RESUMING`。同时 `WorkerControlJobMapper.claimRouted` 只认领 `status IN ('PENDING','RETRY')`，漏掉租约过期的 `RUNNING` 作业，worker 崩溃时路由类作业永远无人接管。
3. **关联竞态**：
   - `BLOCKED`/`FAILED` 刚翻转 `phase` 时源/目标连接与在途写批次尚未关完，按 `resumableInPlace()` 立即释放名额会导致瞬时超额接纳；
   - 满槽时 `resume()` 若在检查名额前先 `discardTornDown`，会白白丢掉本地僵尸租约与 spool 亲和；若先改 DB 状态为 `INCR_SYNCING` 再 `prepare`，遇到恢复扫描抢先接管（`SyncRuntimeLeasedException`）会误把活体任务打死；
   - 队列里排在 `SYNC_RESTART_FULL` 之前的过期 `SYNC_RESUME`、无活跃 runner 时的 `SYNC_RATE_LIMIT`、预检已在等待期间过期的 `SYNC_START`、恢复扫描遇满槽/已租时的噪音事件，都会放大误杀或日志污染。

## 决策

### 1. 并发槽位与租约解耦（`SyncTaskRunner` + `NativeSyncRunnerManager`）

- **`SyncTaskRunner.occupiesSlot()`**：默认委托给 `resumableInPlace()`；`ClusterSyncTaskRunner` 与
  `StandaloneSyncTaskRunner` 新增 `volatile boolean channelsClosed`，覆写为 `return !channelsClosed;`。
  两者的 `channelFailed()`/`fail()` 与 `close()` 均把关源/目标连接、等待在途写批次（`awaitIdleApplies`）与终态保留键清理放在 `try { ... } finally { channelsClosed = true; }` 内——只有真正撤完连接资源、不再消耗网络与线程的僵尸才归还并发槽，且即使上报状态抛出异常也必然归还。
- **槽位账本替换 `Semaphore`**：`NativeSyncRunnerManager` 用轻量内存锁 `slotLock`（绝不持锁做 I/O）维护
  `occupiedSlots() = preparingSlots + closing.size() + count(m in active where m.runner().occupiesSlot())`：
  - `prepare()` 在锁内占住 `preparingSlots`，锁外建 runner 与抢租约，成功后迁入 `active`、失败则在 `closeQuietly` 完成后释放；
  - `remove()`/`removeParked()` 在锁内把仍占槽的条目迁入 `closing`，直到 `closeQuietly` 结束后移出，防止连接未关完提前让出名额；
  - `activeCount()` 仍返回 `active.size()`（含续租中的僵尸），与租约管理解耦；
  - 名额满时抛出包内可见的 `SyncCapacityException extends IllegalStateException`（沿用原消息 `"sync worker concurrency limit reached"`）。
- **`prepareForResume` 先检名额再拆僵尸**：
  - 本机存在 `resumableInPlace()` 的 `PAUSED` 活体时直接复用（已占本机槽，满槽 worker 上也可立即恢复）；
  - 需新建/重建僵尸时，先检查 `atCapacity()`，满槽直接抛 `SyncCapacityException` 而**不**丢弃僵尸与租约，保住本地 spool 亲和。

### 2. 满槽等待与租约移交（`NativeSyncCoordinator`）

新增两项配置（`application.yml`，均可由环境变量 / Apollo 覆盖）：
- `sync.engine.capacity-defer-seconds`（默认 `5`）：满槽或租约等待时的作业延后秒数；
- `sync.engine.slot-handover-seconds`（默认 `300`，`-1` 永不移交，`0` 立即移交）：满槽时为本地僵尸保留租约的最长等待时长。

分动作策略：
- **`SYNC_RESUME`（prepare-first）**：
  - 读任务行，若非 `RESUMING` 或 `desiredAction="RESTART_FULL"` 则静默返回（避免过时 `SYNC_RESUME` 误杀即将重新全量的任务）；
  - 先 `prepareForResume`，再复核状态仍为 `RESUMING` 后写 `engineTransition` 并 `resumePrepared`；
  - 遇 `SyncRuntimeLeasedException` 说明另一 worker 的恢复扫描已接管并拉起任务，静默返回；
  - 遇 `SyncCapacityException` 且本机持僵尸租约：在 `slotWaitSince` 内计时，超过 `slot-handover-seconds` 后调用 `discardTornDown` 释放租约、追加 `SLOT_HANDOVER_RELEASED` 事件并抛出 `SyncCapacityException.immediateHandover(...)`（建议延后 1s）让空闲 worker 接手；未超阈值则保留僵尸与租约并延后重试，绝不调 `failIfPossible`。
- **`SYNC_RESTART_FULL`**：重新全量会换新 `full_sync_epoch`、无本地 spool 亲和需求。若本机是 `PAUSED` 活体则原地 `abort` 并复用自身槽位；若本机是僵尸且满槽，则立即 `discardTornDown` 释放租约、记 `SLOT_HANDOVER_RELEASED` 并走 1s 短延后移交其他 worker。
- **`SYNC_START`**：先用数据库时钟复核最新预检是否仍 `PASSED` 且 `valid_until > CURRENT_TIMESTAMP(3)`，过期则直接 `failIfPossible` 拒绝执行（不 `FLUSH` 目标）；若本机留有旧 `FAILED` 僵尸先丢弃；满槽抛 `SyncCapacityException` 走延后，不打成 `FAILED`。
- **`SYNC_RATE_LIMIT`**：无本机可恢复 runner 时静默返回（新限速已落库，下次 `prepare` 自动生效）。
- **`NativeSyncRecoveryWorker` / `recover()`**：满槽直接跳过扫描；单候选遇 `SyncCapacityException | SyncRuntimeLeasedException` 记 DEBUG 静默跳过不写任务事件；其他 `RuntimeException` 逐候选记 WARN 不中断整轮扫描。

### 3. 控制作业认领、延后与耗尽事件（`WorkerControlJobMapper` + `SyncControlWorker`）

- **`claimRouted` 回收过期 `RUNNING`**：`WHERE j.status IN ('PENDING','RETRY','RUNNING')`，与 `claim` 对齐，配合已有 `(j.lease_until IS NULL OR j.lease_until < CURRENT_TIMESTAMP(3))` 回收崩溃 worker 遗留的路由作业。
- **按空槽收敛认领，避免满载 worker 抢占无主作业**：
  - `claim` 增加 `allowUnassigned`：`SYNC_PRECHECK` 恒传 `true`，`SYNC_START` 传 `!coordinator.isAtCapacity()`（满槽只认领显式指派给自己的任务，不抢无主任务）；
  - `SYNC_RESUME` / `SYNC_RESTART_FULL` 传 `allowExpiredRuntime = !coordinator.isAtCapacity()`（满槽只认领本机仍持租约的任务；移交释放租约后不会再被满载 worker 抢回）；
  - `SYNC_CANCEL` / `SYNC_FINISH` / `SYNC_RATE_LIMIT` 恒传 `allowExpiredRuntime = true`。
    `SYNC_PAUSE` 当时仍为 `false`，后由 [ADR-071](ADR-071-sync-orphaned-pause.md) 放开失主结算。
- **`defer` 不烧 `attempts`**：`UPDATE async_job SET status='PENDING', lease_owner=NULL, lease_until=NULL, attempts=GREATEST(attempts-1,0), last_error=#{error}, next_run_at=DATE_ADD(CURRENT_TIMESTAMP(3), INTERVAL #{delaySeconds} SECOND) WHERE id=#{id} AND lease_owner=#{owner} AND status='RUNNING'`，0 行更新静默返回。
  - `SyncControlWorker` 捕获 `SyncCapacityException` / `SyncRuntimeLeasedException` 后记 INFO、调 `defer`，并按 60s 冷却节流写入 `WAITING_FOR_SLOT` / `WAITING_FOR_LEASE` 事件（立即移交时已写 `SLOT_HANDOVER_RELEASED`，不再重复写 `WAITING_FOR_SLOT`）。
- **耗尽写任务事件**：真失败走 `retryOrFail` 返回 `true`（到达 `max_attempts`）且作业属于 `SYNC_PRECHECK`/`SYNC_START`/`SYNC_RESUME`/`SYNC_RESTART_FULL` 时，追加 `CONTROL_JOB_EXHAUSTED` 任务事件，排障无需翻 `async_job` 表；同时 `poll()` 逐类型捕获异常，单个动作异常不拖死同拍其余动作。

## 后果

- **收益**：`BLOCKED`/`FAILED` 僵尸不再永久锁死 worker 并发名额；满槽等待不再 6 秒烧光重试并静默卡死，也不再把可恢复任务误打 `FAILED`；满槽僵尸在本地 spool 亲和与跨节点移交之间可配平衡；崩溃 worker 遗留的路由作业能被自动回收；控制作业耗尽在任务时间线可见。
- **升级要求（无混部灰度）**：旧版 jar 仍按 `Semaphore` 为僵尸扣住并发许可，且满槽走 `failIfPossible` 直接打 `FAILED`。本改动无 DDL，但**发布时须全量升级所有 `redis-ops-sync` worker 实例**，不可新旧长期混部。

## 替代方案与取舍

- **方案 A（`BLOCKED`/`FAILED` 时直接释放租约并移出 `active`）**：实现最简，但另一台 worker 恢复扫描会立刻抢走未清理的 `BLOCKED` 或丢掉本地加密 spool 亲和，失去本地续传优势。因此保留租约、只解耦并发槽，再用可配的 `slot-handover-seconds` 兜底移交。
- **方案 B（仅调大 `async_job.max_attempts`）**：仍会烧尽并按 60s 退避拉长恢复延迟，且满载 worker 会持续抢占无主作业造成饥饿。改为 `defer` + 按空槽收敛 `claim`/`claimRouted` 才能治本。

## 落地与验证

- 核心实现：`SyncTaskRunner`、`ClusterSyncTaskRunner`、`StandaloneSyncTaskRunner`、`SyncCapacityException`、
  `NativeSyncRunnerManager`、`NativeSyncCoordinator`、`SyncControlWorker`、`NativeSyncRecoveryWorker`、
  `WorkerControlJobMapper`、`WorkerMyBatisControlJobRepository`、`WorkerSyncMapper`、`WorkerMyBatisSyncRepository`。
- 单元测试覆盖：
  - `RunnerSlotOccupancyTest`（`Cluster`/`Standalone` 失败收尾窗口内占槽、`finally` 必然释放）；
  - `NativeSyncRunnerManagerTest`（僵尸关完释放槽位且继续续租、`prepareForResume` 复用 `PAUSED` 与满槽保留僵尸租约、`remove` 关闭期间持槽）；
  - `NativeSyncCoordinatorTest`（prepare-first、移交计时与立即移交、S2/S6/S9/S12/S13 竞态防护、等待事件节流）；
  - `SyncControlWorkerTest`、`NativeSyncRecoveryWorkerTest`、`WorkerMyBatisControlJobRepositoryTest`、`WorkerPolicyMysqlTest`、`WorkerMyBatisSyncRepositoryTest`。
