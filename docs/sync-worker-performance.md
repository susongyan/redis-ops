# Sync Worker 吞吐和启动排查

## 已实现的观测点

按任务 ID 和同一次启动查 Worker 日志。先看阶段耗时，再判断限速和积压。日志不需要业务键值。

| 现象 | 查找内容 | 能确认什么 |
|---|---|---|
| 预检久 | `precheck passed=`、`totalMs`、`checksMs` | 最慢检查。看不到完成记录时先核对控制作业领取、延后与 Worker 在线情况 |
| 启动久 | `SYNC_START`、`SYNC_TARGET_RESET` | 资源准备、领取、旧保留键处理及已确认的目标重置耗时 |
| Cluster 进入全量久 | `SYNC_FULL_STAGE` | 按通道分别看 SOURCE_OPEN、HANDSHAKE_TO_RDB_HEADER、RDB_RECEIVE_AND_SPOOL、RDB_APPLY_AND_CHECKPOINT。通道并行，比较最慢通道 |
| 调速没效果 | `SYNC_LIMITS` 的 PREPARE 和 UPDATE | 任务值、Worker 回退值及实际生效批量。只在准备完成和更新时输出 |
| 同步积压 | 每通道 `offset_gap_bytes`、`backlog_bytes` 和源接收、目标应用字节率 | 前者是本地已接收与已应用之差。后者还考虑相同复制历史下观测到的源端位点。源端读取落后时，两者可能相差很大 |
| 磁盘快满 | `sync_runtime.spool_bytes` 与 `spoolBytesPerChannel` | 前者是整个运行实例使用量，后者是单通道容量。热点通道可能先进入背压 |

预检与启动的保留键读扫描按实际主节点并发。预检的版本、命令能力和数量等独立读探测也按主节点并发。
扫描全部成功后才按顺序处理允许清理的保留键。分段计时在对应阶段结束后输出。
预检读超时由 `SYNC_ENGINE_PRECHECK_SOCKET_TIMEOUT_MS` 设置，默认 30000 ms。
目标运行时读超时由 `SYNC_ENGINE_FULL_APPLY_SOCKET_TIMEOUT_MS` 设置，默认 300000 ms，也用于增量。
单次超时与整轮耗时不同，不能凭时间接近就认定某次等待触发了超时。

## 如何读 SYNC_LIMITS

| 字段 | 来源与作用 |
|---|---|
| `rateLimitOps`、`bandwidthBytesPerSecond` | 任务级共享额度。页面带宽以 MiB/s 录入，Worker 按源复制命令的编码字节计费。UNLIMITED 表示该维度未限速 |
| `requestedBatchCommands`、`batchSource` | 任务正值优先，否则使用 `SYNC_ENGINE_INCREMENTAL_APPLY_PIPELINE_SIZE`，默认 1000 条 |
| `effectiveBatchCommands`、`batchClamp` | 普通增量批的生效条数。正 OPS 限速时取请求值与每秒额度五分之一向下取整的较小值，至少一条。触发时显示 RATE_BURST，用于约束低速突发 |
| `batchBytes` | `SYNC_ENGINE_INCREMENTAL_APPLY_BATCH_MAX_BYTES`，默认 4 MiB。单条超大命令单独成批，事务另有独立预算 |
| `ioChunkCommands`、`ioChunkBytes`、`overlapWindowBytes` | 当前实现分块为 1000 条或 1 MiB。单条超出分块仍完整发送。Cluster 增量同一逻辑批内的多块收发窗口为 4 MiB。此值独立于逻辑批量，单机目标不使用此重叠窗口 |
| `setConcurrency` | BATCH_MASTERS 表示纯 SET 按本批命中的所有目标 Master 并发，每个节点保持顺序。混合和广播命令保留顺序。下一逻辑批仍等本批确认。源与目标槽边界可以不同 |
| `fullConcurrencyPerChannel`、`fullBatchCommands` | 全量恢复建池时采用任务正值，否则从 `SYNC_ENGINE_FULL_APPLY_CONCURRENCY` 和 `SYNC_ENGINE_FULL_APPLY_PIPELINE_SIZE` 读取。已建池不会因调速重建 |
| `segmentBytes`、`spoolBytesPerChannel`、`spoolHighWaterBytes` | Cluster 每通道额度取任务容量均分与一段大小的较大值。默认段大小由 `SYNC_ENGINE_SEGMENT_BYTES` 指定，为 256 MiB。事务外达到 90% 时停读等待。硬限在建链时确定，修改容量需核对新运行实例的 PREPARE |
| `fsyncIntervalMs`、`fsyncBatchBytes` | `SYNC_ENGINE_FSYNC_INTERVAL_MS`、`SYNC_ENGINE_FSYNC_BATCH_BYTES` 默认 200 ms 和 64 MiB。关段也刷盘。间隔为零时每条刷盘 |
| `connectTimeoutMs`、`targetSocketTimeoutMs` | 运行时连接和目标读超时，单位毫秒。连通但无回复可能一直等到读超时 |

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
