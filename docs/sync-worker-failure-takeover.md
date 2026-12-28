# Sync Worker 停顿、崩溃与安全接管

> 本页保留旧版本背景。M1 的全量授权、暂停、ACK、日志与恢复规则以 [M1 设计](sync-hybrid-design.md) 和[升级手册](sync-operations-runbook.md)为准。

## 1. 安全模型

系统采用两层互补控制：

- MySQL runtime 租约决定哪个 Worker 可以运行任务。
- 目标 Redis Fence 决定哪个 Worker 的数据事务可以真正提交。

租约用于调度，Fence 是数据面的最终写屏障。只依赖租约无法阻止因长 GC 暂停、随后恢复的旧进程继续使用已经建立的 Redis 连接。

![Worker 故障与接管时序](images/sync-worker-failure-takeover.svg)

## 2. 租约与 Lease Guard

Worker 领取 `sync_runtime` 时，MySQL 校验原租约为空或已经过期，写入新的 `runtime_id` 和
`lease_owner`，递增 `fencing_generation`，并设置默认 30 秒租期。

Runner 同时持有使用单调时钟的 `LeaseGuard`，在数据库租约截止前预留默认 2 秒安全边界。
续租由独立高优先级线程每 5 秒执行。每次目标写入、源读取、spool fsync、复制 ACK 和恢复操作前
都必须检查 Lease Guard。

Lease Guard 一旦过期或被撤销就不可恢复。旧 Worker 从长 GC 恢复后不能通过“补一次续租”
重新获得写权限，只能销毁 Runner 后重新参与领取。

## 3. 目标 Redis Fence

Standalone 任务使用以下保留 Key：

```text
__redis_ops_sync_fence__:{taskId}:standalone
__redis_ops_sync_ckpt__:{taskId}:standalone
__redis_ops_sync_full_progress__:{taskId}:{lane}
```

Fence 保存 `epoch`、`fencingGeneration`、`runtimeId`、`workerId` 和 `publishedAt`。

新 Worker 的接管顺序固定为：

1. 原子领取过期 MySQL runtime，获得更高 generation。
2. `WATCH fenceKey checkpointKey` 并读取现有 Fence 和 checkpoint。
3. `MULTI/SET fenceKey/EXEC` 发布新 Fence。
4. 如果旧 Worker 在读取期间更新 checkpoint，`EXEC` 冲突并重新读取。
5. Fence 成功后才能读取 spool、发起 PSYNC 或修改目标数据。

Fence 成功时，新 Worker 得到的一定是旧 generation 最后一个合法 checkpoint，offset 不会因
generation 变化而回退。

## 4. 增量与全量冲突处理

每个增量批次同时 `WATCH fenceKey checkpointKey`，校验 epoch、generation、runtimeId 和
workerId，然后在同一个事务中提交业务命令与 checkpoint。

长 GC 发生在旧 Worker 已经检查 generation 之后时：

- 如果旧事务先完成，新 Fence 发布会观察到 checkpoint 变化并重试，新 Worker 从最新 offset 接管。
- 如果新 Fence 先完成，旧事务的 `EXEC` 因 Fence 被修改而失败。
- Redis 不会出现旧事务执行一半、新事务插入其中的情况。

全量阶段允许多连接并发，但每个 lane 的 RESTORE 批次都先 `WATCH fenceKey`，并在同一个
`MULTI/EXEC` 中提交 `RESTORE ... REPLACE ABSTTL` 和 lane 进度。每批同时受任务 pipeline
数量和默认 4 MiB 事务字节上限控制。Functions 加载也使用相同 Fence。

`RESTORE REPLACE ABSTTL` 允许从完整 RDB spool 重新播放；Fence 防止旧快照在接管后覆盖
新 Worker 已恢复的数据。

## 5. Spool 与恢复顺序

M1 已统一 SPOOL、MEMORY、HYBRID 的恢复依据。同机重启、跨机接管和断源重连都从目标确认游标请求增量。

1. 核对租约、目标 Fence、在途结果及全部预期通道的目标 checkpoint。以原轮次、通道、复制 ID、源 DB 和最后确认字节 C 为准。Cluster 会参考本轮进入 STARTING 之后的通道观测识别冲突，观测数据不能证明全量完成。
2. 核验源角色、复制历史和 backlog。只请求从 C + 1 开始的部分同步。整任务恢复须全部通道返回 `CONTINUE` 后才能应用增量。
3. 缺少基准、历史不兼容或无法续传时等待人工处理。不得接受新的 `FULLRESYNC`，不得自动重新导入快照或执行 `FLUSHDB`。槽集改变时保留 `BLOCKED_CLUSTER_TOPOLOGY_CHANGED`。

SPOOL 和 HYBRID 每次使用独立的运行目录和文件锁。仅目标暂时断联且原复制会话、租约和运行队列仍有效时，可以继续缓冲并在目标恢复后核验和消费。重建执行者时，即使同机能取得旧文件锁，也不复用旧分段或 RDB。MEMORY 不写本地 Spool。详见 [ADR-086](adr/ADR-086-sync-runtime-spool.md)。

需要重新全量时，按[新轮次授权流程](sync-buffer-api.md)核对目标残值和清空结果，重新预检，并在十分钟内确认目标写隔离、任务号和处理方式。只有显式选择 `FLUSH` 且另行授权才清空目标。普通恢复、旧控制作业重投和直接 `restart-full` 均不能替代本次确认。

## 6. 崩溃边界

| 崩溃位置 | 恢复行为 |
|---|---|
| 已接收增量但目标未确认 | 刷盘不能推进增量 ACK，重新连接时只从目标确认位点的下一字节请求增量 |
| 目标已确认但 ACK 未发出或丢失 | 以目标确认游标恢复，不重复导入全量 |
| SPOOL 已确认快照接收基准但目标尚未确认全量 | 快照握手不证明目标已完成，停止并等待人工处理 |
| 业务请求已发，游标尚未提交 | 数据可能部分生效，恢复会有重放风险 |
| 目标游标提交后、MySQL 更新前 | 读取目标 checkpoint 重建 MySQL 摘要 |
| 全量 RESTORE 批次已提交但基准确认结果不明 | 在新连接核实本次 Fence 和目标基准，确认后仅续接增量，不能确认则停止 |
| 任一通道缺少有效目标基准或源 backlog 不足 | 整任务停止恢复，等待核对目标并人工启动新轮次 |

## 7. 自动接管与观测

恢复扫描器只处理租约过期且任务处于 `STARTING`、`FULL_SYNCING`、`INCR_SYNCING`、
`CAUGHT_UP` 或 `RESUMING` 的 runtime。多个 Worker 可以同时发现候选任务，但只有一个能够
通过 MySQL 条件更新。

成功者依次进入 `TAKEOVER_CLAIMED`、`FENCE_PUBLISHING`、`RECOVERING_SPOOL` 或
`RECOVERING_PSYNC`。平台记录 `LEASE_EXPIRED`、`TAKEOVER_STARTED`、`FENCE_PUBLISHED`、
`RECOVERY_FROM_SPOOL`、`RECOVERY_FROM_PSYNC`、`OLD_WORKER_REJECTED` 和
`FULL_RESYNC_REQUIRED` 事件。

运行页面同时展示 MySQL generation、目标 Fence generation、Fence 发布时间、恢复来源、
接管次数、租约、Worker 心跳和 spool 使用量：

- 两个 generation 一致表示控制面与数据面属于同一 Worker。
- MySQL generation 更大但 Fence 尚未更新表示新 Worker 仍在 `FENCE_PUBLISHING`，不能写目标。
- `OLD_WORKER_REJECTED` 是旧进程或在途事务被正常拒绝，不代表目标数据损坏。
- `BLOCKED_REQUIRES_FULL_RESYNC` 表示无法从 backlog 或完整 spool 继续，需要人工重新全量。
