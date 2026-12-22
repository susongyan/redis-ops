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
| Spool 快满 | `SYNC_SPOOL` 的 `highWaterRemainingBytes`、`estimatedHighWaterSeconds` | 查看哪个源通道可能最早停读。运行实例总量 `sync_runtime.spool_bytes` 可能掩盖热点通道 |

预检与启动的保留键读扫描按实际主节点并发。预检的版本、命令能力和数量等独立读探测也按主节点并发。
Cluster 启动准备阶段只取一次目标槽表，用于版本探测和各通道的初始路由。各通道独立持有连接，
重连仍刷新拓扑。写前清理及目标重置使用各自的实时检查。
扫描全部成功后才按顺序处理允许清理的保留键。分段计时在对应阶段结束后输出。
预检读超时由 `SYNC_ENGINE_PRECHECK_SOCKET_TIMEOUT_MS` 设置，默认 30000 ms。
目标运行时读超时由 `SYNC_ENGINE_FULL_APPLY_SOCKET_TIMEOUT_MS` 设置，默认 300000 ms，也用于增量。
单次超时与整轮耗时不同，不能凭时间接近就认定某次等待触发了超时。

控制作业租期由 `SYNC_ENGINE_CONTROL_LEASE_SECONDS` 设置，默认 30 秒，每隔租期的三分之一续租。
每个 Worker 的并行预检任务数由 `SYNC_ENGINE_PRECHECK_CONCURRENCY` 指定，默认 1。超出时留在 MySQL 等待领取。启动和重新全量也移出轮询线程，不同任务可以按可用槽位并行准备。同任务后台动作未完成时，其余控制作业延后领取。
预检报告、任务状态、事件和作业完成在同一事务提交，过期或被替代的结果不能生效。
运行租约 `SYNC_ENGINE_LEASE_SECONDS` 与控制作业租约各自生效，详见 [ADR-063](adr/ADR-063-sync-control-precheck-lease.md)。

### 预检项目和耗时

普通非降级 SPOOL 任务有 16 项。13 项参与通过判定，其中有些仅在相应模式下访问 Redis。
另外 3 项只提供提示，仍在本轮结束前等待结果。当前各项依次执行，独立的主节点读取可以并行。

| 判定 | 报告项目 | 成本与用途 |
|---|---|---|
| 必需 | DISTINCT_CLUSTERS、SOURCE_ASSET、TARGET_ASSET、DATABASE_MAPPING、COMMAND_POLICY | 防止同资产互写、无效资产、DB 或命令策略错误。同一轮报告复用资产信息 |
| 必需 | VERSION_COMPATIBILITY、RUNNER_TOPOLOGY | 逐主节点探测实时版本、路由和兼容性。必要时核实降级目标无法加载的 Function 库 |
| 复用已有结果 | SOURCE_CONNECTION、TARGET_CONNECTION | 报告的节点数来自资产库。真实连通性在版本探测中验证，成功后复用主节点数并省去重复的凭据加载。保留原有报告和错误处理 |
| 必需 | WORKER_SPOOL_STORAGE、RESERVED_NAMESPACE | 检查可用空间、外来恢复位点及归属。后者在清理前重新解析目标拓扑，按主节点并行，但每个主节点内部要走完 SCAN 游标 |
| 按模式必需 | TARGET_RESET_MODE、TARGET_BULK_LIMIT | 仅 FLUSH 核实清空命令可用性。启用拆分时核对目标协议上限，与采样开关独立 |
| 仅提示 | SOURCE_COMMAND_HISTORY、TARGET_DATA_POLICY、SOURCE_KEY_SAMPLE | 历史写命令、保留模式目标存量以及大键和类型风险。历史统计和抽样都无法保证未来所有写入可同步 |
| 条件提示 | DOWNGRADE_RISK、SOURCE_REPLICATION_BUFFER | 分别只在降级和 MEMORY 模式出现。降级风险复用命令历史 |

源端采样使用 `SYNC_ENGINE_FULL_APPLY_PRECHECK_SAMPLE_KEYS`，默认每主节点 500，设为 0 关闭。
源节点并行，各自按配置数量取样，过滤前计数。SCAN COUNT 只是提示，单页请求沿用最多 1000，
最后一页按剩余预算请求，多出的键不再探测。只对范围内样本流水发送 TYPE 和 MEMORY USAGE。
某个节点失败时报告样本不可用，保留其他必需检查和运行期的类型、大小校验。

若 RESERVED_NAMESPACE 最慢，检查目标各主节点键数和网络往返。即使 MATCH 命中很少，
游标仍遍历整个键空间，COUNT 10000 不保证页长。在 PRESERVE 新全量下，SYNC_START
还会查找本任务上轮的旧键。已确认 FLUSH 的启动跳过本任务旧键扫描，预检仍检查外来键。
不能用预检后的空库结论代替启动时的任务冲突和租约检查。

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

### 如何读 SYNC_SPOOL

增量应用线程按现有指标周期采样，默认 1 秒。查看同一次运行的 `taskId` 和 `channel`。
Cluster 的 `slot-N` 取源通道的第一个槽，与目标分片无关。切入 MEMORY 后不再估算磁盘压力。
INFO 输出首个样本、观察到的水位跨越，以及首样本后首次有积压的采样。持续积压期间每分钟汇报一次。
需要每次采样时，将 Worker 的 `io.github.susongyan.redisops.worker.runtime.SpoolPressure` 日志级别调为 DEBUG。
长批次或等待目标回复会拉长实际采样间隔，短暂的水位跨越可能落在两个样本之间。

| 字段 | 判读 |
|---|---|
| `usedBytes`、`highWaterBytes`、`highWaterRemainingBytes` | 当前通道计入额度的字节、读端实际停读水位、距水位剩余字节。达到水位后，源事务仍要读到事务边界 |
| `hardRemainingBytes` | 距建链时 Spool 硬上限剩余的字节。主机文件系统可用空间另看 Worker 负载页 |
| `estimatedHighWaterSeconds` | 预计多少秒到停读水位。按相邻样本中源接收量减目标已确认游标推进量，再按本期实际记录开销折算磁盘净增长。整段回收会造成波动。已达水位显示 0，净增长不为正、样本不足或硬上限先到时显示 UNKNOWN |
| `backlogBytes`、`estimatedCatchUpSeconds` | 从本地增量尾部和同一复制历史的源水位取较大值，减去已应用位点。按两个新鲜源水位样本间的积压净减少速度估算追平秒数。源水位新鲜且积压为零时显示 0，积压不降、历史变化、缺少新读数或水位超过 3 秒时无法推算，显示 UNKNOWN |

两项时间都按实际采样间隔外推，向上取整。停读后本地队列可能缩短，源端仍可能继续增长。
判断任务追平要核对所有源通道。估算只用于排障，不参与暂停、回收、ACK 或恢复决策。

## 如何读 SYNC_LIMITS

| 字段 | 来源与作用 |
|---|---|
| `rateLimitOps`、`bandwidthBytesPerSecond` | 任务级共享额度。页面带宽以 MiB/s 录入，Worker 按源复制命令的编码字节计费。UNLIMITED 表示该维度未限速 |
| `effectiveBatchCommands`、`batchSource` | 每个源通道的增量 Pipeline 条数。优先采用任务正值，否则回退到 `SYNC_ENGINE_INCREMENTAL_APPLY_PIPELINE_SIZE`，默认 1000 条。有多少取多少，不等凑满。OPS 和带宽只决定发送节奏 |
| `maxFrameBytes`、`transactionMaxCommands`、`transactionMaxBytes` | 复制协议单帧校验与源事务装配的独立边界。普通增量批次不按字节切分 |
| `ioChunking`、`pipelineWait` | Cluster 增量显示 `NONE` 和 `SOURCE_PREFIX_OR_BATCH`。可重放的连续写按源提交已确认前缀，其余按批确认，发送和读取回复独立，组间可以合并刷新，每条命令前复核租约。单机目标显示 `MULTI` 和 `SINGLE_TARGET_MULTI`，仅该路径输出 `ioChunkCommands` 和 `ioChunkBytes`，按 1000 条或 1 MiB 收取入队回复 |
| `targetConcurrency` | `SHARED_TARGET_MASTERS` 表示已规划的增量命令按目标槽表分组，多个源共享同一个目标 Master 的业务连接。每个目标独立推进。源和目标槽边界可以不同 |
| `fullConcurrencyPerChannel`、`fullBatchCommands` | 全量恢复建池时采用任务正值，否则从 `SYNC_ENGINE_FULL_APPLY_CONCURRENCY` 和 `SYNC_ENGINE_FULL_APPLY_PIPELINE_SIZE` 读取。已建池不会因调速重建 |
| `segmentBytes`、`spoolBytesPerChannel`、`spoolHighWaterBytes` | Cluster 每通道额度取任务容量均分与一段大小的较大值。默认段大小由 `SYNC_ENGINE_SEGMENT_BYTES` 指定，为 256 MiB。事务外达到 90% 时停读等待。硬限在建链时确定，修改容量需核对新运行实例的 PREPARE |
| `fsyncIntervalMs`、`fsyncBatchBytes` | `SYNC_ENGINE_FSYNC_INTERVAL_MS`、`SYNC_ENGINE_FSYNC_BATCH_BYTES` 默认 200 ms 和 64 MiB。关段也刷盘。间隔为零时每条刷盘 |
| `connectTimeoutMs`、`targetSocketTimeoutMs` | 运行时连接和目标读超时，单位毫秒。连通但无回复可能一直等到读超时 |

## 已改动的增量批量规则

[ADR-061](adr/ADR-061-cluster-pipeline-window.md) 移除 Worker 的
`SYNC_ENGINE_INCREMENTAL_APPLY_BATCH_MAX_BYTES` 及 `sync.engine.incremental-apply-batch-max-bytes`。
升级时请从旧部署配置移除这两项。原有按 OPS 除以五缩小 Pipeline 的逻辑也已移除。
SPOOL 和 MEMORY 在有积压时均可取满任务配置的条数。源事务与同一源命令展开的多个操作保持原确认边界。

[ADR-075](adr/ADR-075-sync-shared-command-transport.md) 将 [ADR-069](adr/ADR-069-sync-target-channels.md)
的共享目标连接扩展到 Cluster 全部已通过规划的增量命令。每个 Master 有一个业务队列，
不同来源可以合并刷新。节点内按组有序，节点间独立发送。每个源各自持有锚点和游标。

| 最终发往目标的命令 | 同一目标共享发送 | 实时跨批预读 |
|---|---|---|
| 无条件 SET 和仅带 EXAT/PXAT 的 SET | 是 | 同类、一对一时可以。相对过期只有成功改写成单条无条件绝对时间 SET 才能进入 |
| HSET/HMSET/HDEL、SADD/SREM、无选项 ZADD/ZREM | 是 | 分别按 Hash、Set、ZSet 同类连续预读 |
| 单键 DEL、UNLINK、PERSIST | 是 | 同类、一对一时可以 |
| 计数、追加、条件写、相对过期、独立 EXPIREAT/PEXPIREAT、混合类型、事务、广播与一对多拆分 | 是 | 保持批次边界。事务规划、广播确认和拆分命令的同一源偏移不拆开 |

实时窗口达到每源 Pipeline 条数时停止追加。回复能唤醒正在等输入或限速的源应用线程，
每次只确认连续成功的源偏移。首次历史回放沿用 Spool 迭代器的取批边界。
明确未写出或整组暂时被拒绝时可以按原预算重试。不可重放组一旦写入结果不明或仅部分成功，
保留游标并阻塞，先核实业务结果再手动处理。一个组的 Redis 错误不会令其他源的组一起重发。
单机目标和全量恢复的写入路径不受影响。

下列 Micrometer 指标中 target 统计全部共享通道，window 只统计可跨批的窗口，按 Worker 聚合，无任务、地址、Key 或 Value 标签。
分布摘要用相同时间区间的 sum 增量除以 count 增量求均值。字节按 RESP 编码计，含已刷新后又重试的发送。

| 指标 | 采样单位 |
|---|---|
| `sync_cluster_window_source_commands` | 每次被窗口接纳的源命令条数 |
| `sync_cluster_target_flush_commands`、`sync_cluster_target_flush_bytes` | 每个目标连接一次显式 flush 覆盖的条数和字节数，包含合并的多个源组 |
| `sync_cluster_target_group_time` | 每个成功目标组从提交到收齐回复且完成刷新，包含排队和建连 |
| `sync_cluster_window_cursor_time` | 每次写游标的耗时，包含失败尝试 |
| `sync_cluster_window_checkpoint_commands` | 每次确认游标实际推进的窗口命令条数，丢回复后读回成功也只算一次 |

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

若只做存储对照，在推送的最后一条提交消息中使用 `[sync-storage]`。性能任务在同一台
运行器上各建一次独立的双集群，按 2,000 MiB/s 对照磁盘目录（high）和内存文件系统（tmpfs）。
两次都走 SPOOL 的写入、刷盘、回放和确认逻辑。tmpfs 断电后数据会丢失，只用于定位开销，
不能用来证明生产磁盘持久化吞吐。控制与恢复回归仍执行。

对照基准固定在 `4030d39`，两版在同一台运行器上先后执行，源和目标使用不同的槽边界。
同一发生器先在无 Worker 的源集群上测量，再用 1000 MiB/s 比较两版，最后给新版单独设 2000 MiB/s。
每次使用新集群。大值固定 Pipeline 1000、磁盘 Spool 分段 256 MiB。无 Worker 一档不包含复制开销。
测试输出 `pacer_wait_ms` 为发生器写入到追平期间所有通道限速休眠之和，旧版未采集时输出 NA。
`info_ms`、`head_wait_ms`、`drain_ms` 分别是发生器检查副本进度、等待队首回复和采样点排空请求的耗时。
看 `actual_ops` 确认发生器实际写入速度，看 `confirmed_ops` 确认从开始写到目标游标追平的平均速度。
`frames_per_exec` 是源命令数与各目标节点 EXEC 次数的比值，只在隔离的 SET 测试中近似反映单次游标提交批量。
`jvm_heap_sample_max_MiB` 包含压测客户端和测试代码，是采样值。内存盘仅用于区分刷盘成本。

### 压测期间的积压

固定条数短测分别写入 1,152 条 1 MiB 和 960 条 1.25 MiB 的 SET。新版另外记录
`target_flushes` 和 `frames_per_flush`，并核对共享目标通道发送的总条数。
`window_reads` 和 `window_checkpoints` 分别统计源取批次数和窗口游标确认次数。
各源限速等待可以重叠，`pacer_wait_ms` 不能直接除以墙钟耗时作为占比。

无复制的源端基准和 2,000 MiB/s 的新版追加 `SYNC_PROBE_SECONDS=8` 的定时写入。
在独占的临时集群上，每毫秒计划发一条，时间到即停发。在途源请求最多 12 条，
每 48 条核对副本进度。两个值都是压测客户端的参数，Worker 不读取。
每秒独立采样源端成功响应数、源复制位点与目标游标的差、Spool 占用。
只输出汇总和计数。两组分别读回 72 个环形覆盖键的最后一版内容。

* `SYNC_LOAD_RESULT` 里 `actual_ops` 按截止前收到的成功回复数计算。
  `INSUFFICIENT_INPUT` 表示本轮没有验证到持续 1,000 OPS，即使最终读回成功也一样。
* `gap_slope_Bps` 取写入期间末次与首次采样的位点差变化量，除以实际采样间隔。
  正数表示该区间积压增加。每个节点的读数有时间差，结合 `SYNC_LOAD_SAMPLE` 逐秒查看波动。
  源端单测没有目标游标，斜率记为 NA。
* `catchup_ms` 只计源端最后一个回复返回后等待游标追平的时间。
  短测可用于对照，无法推断跨机房长期稳定吞吐。
