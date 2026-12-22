# Sync Worker 吞吐和启动排查

## 已实现的观测点

按任务 ID 和同一次启动查 Worker 日志。先看阶段耗时，再判断限速和积压。日志不需要业务键值。

| 现象 | 查找内容 | 能确认什么 |
|---|---|---|
| 预检或启动迟迟不开始 | `SYNC_CONTROL` 的 action、attempt、ageMs、dueMs、executeMs、outcome | 作业总年龄、距计划执行的时间、Worker 本次执行与结算耗时 |
| 预检久 | `precheck passed=`、`totalMs`、`checksMs` | 最慢检查。看不到完成记录时先核对控制作业领取、延后与 Worker 在线情况 |
| 启动久 | `SYNC_START`、`SYNC_TARGET_RESET` | 资源准备、领取、旧保留键处理及已确认的目标重置耗时。`ownKeyCleanup=SKIPPED_PENDING_FLUSH` 只表示跳过同任务旧键扫描，重置结果另见逐节点 `TARGET_FLUSH` |
| Cluster 进入全量久 | `SYNC_FULL_STAGE` | 按通道分别看 SOURCE_OPEN、HANDSHAKE_TO_RDB_HEADER、RDB_RECEIVE_AND_SPOOL、RDB_APPLY_AND_CHECKPOINT。通道并行，比较最慢通道 |
| 调速没效果 | `SYNC_LIMITS` 的 PREPARE 和 UPDATE | 任务值、Worker 回退值及实际生效批量。只在准备完成和更新时输出 |
| 同步积压 | 每通道 `offset_gap_bytes`、`backlog_bytes` 和源接收、目标应用字节率 | 前者是本地已接收与已应用之差。后者还考虑相同复制历史下观测到的源端位点。源端读取落后时，两者可能相差很大 |
| 磁盘快满 | `sync_runtime.spool_bytes` 与 `spoolBytesPerChannel` | 前者是整个运行实例使用量，后者是单通道容量。热点通道可能先进入背压 |

预检与启动的保留键读扫描按实际主节点并发。预检的版本、命令能力和数量等独立读探测也按主节点并发。
Cluster 启动准备阶段只取一次目标槽表，用于版本探测和各通道的初始路由。各通道独立持有连接，
重连仍刷新拓扑。写前清理及目标重置使用各自的实时检查。
扫描全部成功后才按顺序处理允许清理的保留键。分段计时在对应阶段结束后输出。
预检读超时由 `SYNC_ENGINE_PRECHECK_SOCKET_TIMEOUT_MS` 设置，默认 30000 ms。
目标运行时读超时由 `SYNC_ENGINE_FULL_APPLY_SOCKET_TIMEOUT_MS` 设置，默认 300000 ms，也用于增量。
单次超时与整轮耗时不同，不能凭时间接近就认定某次等待触发了超时。

控制作业租期由 `SYNC_ENGINE_CONTROL_LEASE_SECONDS` 设置，默认 30 秒，每隔租期的三分之一续租。
每个 Worker 单独执行当前预检，扫描期间继续轮询其他控制操作。下一项预检仍留在 MySQL 等待领取。
预检报告、任务状态、事件和作业完成在同一事务提交，过期或被替代的结果不能生效。
运行租约 `SYNC_ENGINE_LEASE_SECONDS` 与控制作业租约各自生效，详见 [ADR-063](adr/ADR-063-sync-control-precheck-lease.md)。

### 排队与全量握手

`SYNC_CONTROL` 在每次控制作业结束时输出。ageMs、dueMs 在领取时由数据库时钟计算，
分别相对创建时间、最近计划执行时间。主动延后会更新计划时间。旧作业过期重领时，
dueMs 可能包含上次执行，不能全部当作排队。executeMs 用本地单调时钟计算。
RETURNED 只说明调用已返回，预检是否通过以本次报告为准，启动后继续按通道查全量日志。

`SYNC_FULL_STAGE` 的 HANDSHAKE_TO_RDB_HEADER 包含以下三段，不能与子项重复相加。

| 阶段 | 耗时范围 |
|---|---|
| PSYNC_SETUP | 认证、PING、REPLCONF 到 PSYNC 发出 |
| PSYNC_REPLY | 等待 FULLRESYNC 回复，包含期间的心跳 |
| RDB_HEADER | 收到 FULLRESYNC 后，等待 RDB 长度或 EOF 标记，包含期间的心跳 |

子项结束时记录 outcome。超时或协议异常可以定位到 FAILED 的子项。尚未完成的等待要看最后完成的阶段。

### 限速与持久化

Micrometer 计时器 `sync_apply_pacer_wait` 记录增量应用实际进入限速休眠的次数和耗时。
同时受 OPS 与字节率影响。动态调速或中断可能提前唤醒，线程调度和 GC 也可能延长休眠。
它按进程汇总，多个通道的等待可以重叠，累计值不能直接从整轮耗时中扣除。
各通道独立定时刷盘，达到刷盘字节阈值时，源线程仍可能主动刷盘，详见
[ADR-064](adr/ADR-064-spool-flush-isolation.md)。

## 如何读 SYNC_LIMITS

| 字段 | 来源与作用 |
|---|---|
| `rateLimitOps`、`bandwidthBytesPerSecond` | 任务级共享额度。页面带宽以 MiB/s 录入，Worker 按源复制命令的编码字节计费。UNLIMITED 表示该维度未限速 |
| `effectiveBatchCommands`、`batchSource` | 每个源通道的增量 Pipeline 条数。优先采用任务正值，否则回退到 `SYNC_ENGINE_INCREMENTAL_APPLY_PIPELINE_SIZE`，默认 1000 条。有多少取多少，不等凑满。OPS 和带宽只决定发送节奏 |
| `maxFrameBytes`、`transactionMaxCommands`、`transactionMaxBytes` | 复制协议单帧校验与源事务装配的独立边界。普通增量批次不按字节切分 |
| `ioChunking`、`pipelineWait` | Cluster 增量显示 `NONE` 和 `NODE_BATCH`。节点组内连续写、多命令同时读回复，仅组末显式刷新，每条命令前复核租约。单机目标显示 `MULTI` 和 `SINGLE_TARGET_MULTI`，仅该路径输出 `ioChunkCommands` 和 `ioChunkBytes`，按 1000 条或 1 MiB 收取入队回复 |
| `setConcurrency` | BATCH_MASTERS 表示纯 SET 按本批命中的所有目标 Master 并发，每个节点保持顺序。混合和广播命令保留顺序。下一逻辑批仍等本批确认。源与目标槽边界可以不同 |
| `fullConcurrencyPerChannel`、`fullBatchCommands` | 全量恢复建池时采用任务正值，否则从 `SYNC_ENGINE_FULL_APPLY_CONCURRENCY` 和 `SYNC_ENGINE_FULL_APPLY_PIPELINE_SIZE` 读取。已建池不会因调速重建 |
| `segmentBytes`、`spoolBytesPerChannel`、`spoolHighWaterBytes` | Cluster 每通道额度取任务容量均分与一段大小的较大值。默认段大小由 `SYNC_ENGINE_SEGMENT_BYTES` 指定，为 256 MiB。事务外达到 90% 时停读等待。硬限在建链时确定，修改容量需核对新运行实例的 PREPARE |
| `fsyncIntervalMs`、`fsyncBatchBytes` | `SYNC_ENGINE_FSYNC_INTERVAL_MS`、`SYNC_ENGINE_FSYNC_BATCH_BYTES` 默认 200 ms 和 64 MiB。关段也刷盘。间隔为零时每条刷盘 |
| `connectTimeoutMs`、`targetSocketTimeoutMs` | 运行时连接和目标读超时，单位毫秒。连通但无回复可能一直等到读超时 |

## 已改动的增量批量规则

[ADR-061](adr/ADR-061-cluster-pipeline-window.md) 移除 Worker 的
`SYNC_ENGINE_INCREMENTAL_APPLY_BATCH_MAX_BYTES` 及 `sync.engine.incremental-apply-batch-max-bytes`。
升级时请从旧部署配置移除这两项。原有按 OPS 除以五缩小 Pipeline 的逻辑也已移除。
SPOOL 和 MEMORY 在有积压时均可取满任务配置的条数。源事务与同一源命令展开的多个操作保持原确认边界。

例如三个源通道各取满 1000 条、每条 1 MiB 时，单批在途净荷合计约 2.93 GiB。
任务级带宽限制控制长期平均速率，单批仍可能突发。大值或低速任务可通过任务详情直接调整增量 Pipeline。
磁盘 Spool 容量和 MEMORY 模式的待取队列容量不控制普通批次大小。

## 诊断边界

- 1 MiB 的值每秒 1000 条仅净荷就需要 1000 MiB/s，1.25 MiB 则需要 1250 MiB/s。
  还要计入 RESP 和网络开销。带宽上限不能当成实测吞吐。
- 复制 ACK 受租约及刷盘或已应用的安全位置限制。Spool 回收只认已确认的目标游标。
  已有可信游标的 SPOOL 增量可在可识别的目标传输断开时等待，间隔从 1 秒逐次增加至 4 秒。
  重连不会增加业务重发预算。失租、游标不连续、磁盘故障和命令拒绝仍按各自规则处理。
- 大值分配测试观察同一线程解析、写日志、读日志、规划和编码的分配字节。
  这是累计分配量，不能当成峰值堆占用。双集群压测同时看实际输入、每秒游标差和停写追平时间。
  测试写入端为了避免源 Redis 主动断开副本连接，会在任一副本 ACK 落后达到 128 MiB 时等待，
  并用 `replica_guard_ms` 单列等待毫秒。该保护只属于测试。

## 独立分支的云端验证

推送到 `codex/sync-throughput` 会执行 Worker 控制与恢复回归，MySQL 为运行器上的临时实例。
需要性能对照时，在本次推送的最后一条提交消息中加入 `[sync-bench]`，另开独立的性能任务。
工作流也保留了 `workflow_dispatch` 入口。性能任务只使用合成数据和临时 Redis 集群。

对照基准固定在 `4030d39`，两版在同一台运行器上先后执行，源和目标使用不同的槽边界。
同一发生器先在无 Worker 的源集群上测量，再用 1000 MiB/s 比较两版，最后给新版单独设 2000 MiB/s。
每次使用新集群。大值固定 Pipeline 1000、磁盘 Spool 分段 256 MiB。无 Worker 一档不包含复制开销。
测试输出 `pacer_wait_ms` 为发生器写入到追平期间所有通道限速休眠之和，旧版未采集时输出 NA。
`info_ms`、`head_wait_ms`、`drain_ms` 分别是发生器检查副本进度、等待队首回复和采样点排空请求的耗时。
看 `actual_ops` 确认发生器实际写入速度，看 `confirmed_ops` 确认从开始写到目标游标追平的平均速度。
`frames_per_exec` 是源命令数与各目标节点 EXEC 次数的比值，只在隔离的 SET 测试中近似反映单次游标提交批量。
`jvm_heap_sample_max_MiB` 包含压测客户端和测试代码，是采样值。内存盘仅用于区分刷盘成本。
