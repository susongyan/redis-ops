# Sync Worker 同步链路指标

已实现。Prometheus 可抓取各 Worker 已有的 `/actuator/prometheus` 端点。以下示例使用默认服务端口，请在监控网络内替换实例地址。统一看板仍在规划中。

```yaml
scrape_configs:
  - job_name: redis-ops-sync
    metrics_path: /actuator/prometheus
    scrape_interval: 15s
    static_configs:
      - targets: ['worker-a:8081', 'worker-b:8081']
```

新指标按 Worker 汇总，不带任务 ID、节点地址、Redis Key 或 Value。可用 Prometheus 的 instance 标签区分 Worker。抓取只读进程内数据，没有额外的 Redis、MySQL 或磁盘请求。计时器记录累计秒数与次数，多个通道并行且计时区间有重叠，不能相加得到端到端延迟。部分序列要启动任务后才会出现。

## 注册清单与导出名

[设计](sync-worker-design.md) · [参数](sync-worker-parameters.md) · [排障](sync-worker-performance.md) · [实测](benchmarks/worker/README.md)

以 sync-service 的直接注册名为准。下表 Prometheus 列为默认命名规则的基础序列，未做线上抓取。timer、summary 展开为 _count、_sum，另看实际 exporter 是否提供 _max 或 bucket。counter 保留一个 _total。按相同时间段先对每条计数序列 rate 再 sum，均值用 sum 的速率除以 count 的速率，分母为零记缺测。max 有滚动窗口，不能用累计均值推 P99。gauge 直接看当前值或区间峰值，不能取 counter 速率。

| 注册名 | 类型 | Prometheus 基名 | 标签 | 单位和观察点 |
|---|---|---|---|---|
| `sync_source_received_bytes` | summary | `sync_source_received_bytes` | 无 | B/成功发布帧，含 RESP 开销，end−start+1 |
| `sync_inbox_publish` | timer | `sync_inbox_publish_seconds` | 无 | s/发布，成功入 Inbox，含等待和追加，0 间隔含同步 force |
| `sync_source_ack_send` | timer | `sync_source_ack_send_seconds` | 无 | s/发送，后台成功含心跳，不含首次全量握手 |
| `sync_source_ack_failures` | counter | `sync_source_ack_failures_total` | 无 | 次，后台 ACK 失败，含失租退出 |
| `sync_spool_force` | timer | `sync_spool_force_seconds` | path | s/force，文件刷盘，threshold 含切段，timer 定时，locked 同步或关闭 |
| `sync_spool_force_failures` | counter | `sync_spool_force_failures_total` | 无 | 次，刷盘 I/O 失败 |
| `sync_spool_used_bytes` | gauge | `sync_spool_used_bytes` | 无 | B，活跃 Spool 观测占用，含未回收段 |
| `sync_spool_unflushed_bytes` | gauge | `sync_spool_unflushed_bytes` | 无 | B，已追加尚未刷盘 |
| `sync_spool_flush_pending_segments` | gauge | `sync_spool_flush_pending_segments` | 无 | 段，已封段待刷盘 |
| `sync_received_apply_gap_bytes` | gauge | `sync_received_apply_gap_bytes` | 无 | B，每通道 max(0,接收−应用) |
| `sync_received_ack_gap_bytes` | gauge | `sync_received_ack_gap_bytes` | 无 | B，每通道 max(0,接收−最近本地发送 ACK) |
| `sync_source_ack_pending_bytes` | gauge | `sync_source_ack_pending_bytes` | 无 | B，安全上界减本连接已发 ACK 的正差，尚未首次 ACK 记零 |
| `sync_apply_pacer_wait` | timer | `sync_apply_pacer_wait_seconds` | 无 | s/等待，OPS 或带宽限速睡眠，调速、中断可唤醒 |
| `sync_cluster_target_pipeline_wait` | timer | `sync_cluster_target_pipeline_wait_seconds` | 无 | s/等待，准入或在途额度等待 |
| `sync_cluster_target_pipeline_reserved` | summary | `sync_cluster_target_pipeline_reserved` | 无 | 条/采样，入队时排队和在途之和 |
| `sync_cluster_target_pipeline_outstanding` | summary | `sync_cluster_target_pipeline_outstanding` | 无 | 条/采样，写出时在途数，峰值与 reserved 不一定同刻 |
| `sync_cluster_target_queue_time` | timer | `sync_cluster_target_queue_time_seconds` | 无 | s/组，提交至开始写 |
| `sync_cluster_target_send_time` | timer | `sync_cluster_target_send_time_seconds` | 无 | s/轮，编码、写 socket、flush |
| `sync_cluster_target_reply_time` | timer | `sync_cluster_target_reply_time_seconds` | 无 | s/组，首写至收齐回复，含发送、排队影响及网络 |
| `sync_cluster_target_group_time` | timer | `sync_cluster_target_group_time_seconds` | 无 | s/成功组，提交至完成，含建连、排队和回复 |
| `sync_cluster_target_flush_commands` | summary | `sync_cluster_target_flush_commands` | 无 | 条/flush，合并刷新命令数，含重试 |
| `sync_cluster_target_flush_bytes` | summary | `sync_cluster_target_flush_bytes` | 无 | B/flush，已刷目标 RESP 字节，含重试 |
| `sync_cluster_target_rejected_groups` | counter | `sync_cluster_target_rejected_groups_total` | 无 | 组，出现错误回复的组 |
| `sync_cluster_target_io_failures` | counter | `sync_cluster_target_io_failures_total` | 无 | 次，目标通道 I/O 故障 |
| `sync_cluster_window_source_commands` | summary | `sync_cluster_window_source_commands` | 无 | 条/次，窗口接纳的源写入 |
| `sync_cluster_window_checkpoint_commands` | summary | `sync_cluster_window_checkpoint_commands` | 无 | 条/确认，连续窗口游标推进，读回确认也只计一次 |
| `sync_cluster_window_cursor_time` | timer | `sync_cluster_window_cursor_time_seconds` | 无 | s/尝试，窗口写游标耗时，含失败尝试 |
| `sync_absolute_expiry_rewritten_total` | counter | `sync_absolute_expiry_rewritten_total` | channel | 次，成功改写相对到期时间 |
| `sync_absolute_expiry_unavailable_total` | counter | `sync_absolute_expiry_unavailable_total` | channel | 次，需要改写但缺可用依据 |
| `sync_source_clock_unavailable_total` | counter | `sync_source_clock_unavailable_total` | channel | 次，源时钟不可用，检查 TIME 权限及采样 |
| `sync_source_watermark_failed_total` | counter | `sync_source_watermark_failed_total` | channel | 次，源复制水位读取失败，检查 INFO 和 replId |
| `sync_receive_time_journal_failed_total` | counter | `sync_receive_time_journal_failed_total` | channel | 次，接收时间旁路日志失败，检查本地文件和可用空间 |
| `sync_split_keys_total` | counter | `sync_split_keys_total` | channel | 键，全量集合拆分 |
| `sync_split_elements_total` | counter | `sync_split_elements_total` | channel | 元素，拆分重建的元素 |
| `sync_split_batches_total` | counter | `sync_split_batches_total` | channel | 批，拆分重建批次 |
| `sync_split_fallback_total` | counter | `sync_split_fallback_total` | channel | 次，拆分回退，另查实际 RESTORE 结果 |
| `sync_skipped_oversize_keys_total` | counter | `sync_skipped_oversize_keys_total` | channel | 键，超限跳过，需对账 |
| `sync_skipped_unsupported_keys_total` | counter | `sync_skipped_unsupported_keys_total` | channel | 键，不支持类型跳过，需对账 |

SyncFlowMetrics 与 NativeSyncRunnerManager.bindMetrics 对活跃 runner 和通道汇总，空 Spool、负的未初始化位点可贡献 0。MEMORY 不产生磁盘进度。ClusterTargetChannels 为目标通道计时，ClusterSyncTaskRunner 的窗口仅覆盖可预读路径。StandaloneSyncTaskRunner 和各源通道及 SplitKeyRestoreWriter 按 channel 注册部分计数。Meter 可能等到组件创建才出现，进程重启清零，任务结束后累计量可保留。channel 不一定全局唯一，勿推断为单任务，也不要增加任务、节点地址、Key 或错误原文标签。多线程等待和各阶段时长可重叠，不能相加估算端到端延迟。回包时长不能代表 Redis 执行时间，需对照 commandstats、网络和在途。

## MySQL、租约与负载

M1 的增量 ACK 受目标已确认游标限制，force 完成不能提前 ACK。HYBRID 在全量确认后才产生增量段。旧日志不参与恢复。任务 RPO 写回失败进入 BLOCKED_RPO_UPDATE，保留目标游标，阻塞时清除旧 RPO 并拒绝迟到更新。源水位读取失败只表示未知。

- WorkerSyncMapper.upsertChannel 写 sync_channel_checkpoint 的 replication_id、received_offset、applied_offset、status、last_heartbeat_at。采样可能滞后，未持久保存每次 ACK 和刷盘上界。SYNC_SPOOL 及上表用于解释本地差值。源 INFO replication 中 master_repl_offset、repl_backlog_first_byte_offset、repl_backlog_histlen 及副本 ACK 用于判定历史覆盖，需逐 Master 对齐复制 ID。目标恢复查 Redis checkpoint。
- insertMetric → sync_metric_snapshot，按 task_id、channel_id、collected_at 取样。offset_gap_bytes 为接收减应用的正差。backlog_bytes 取该差与同 replId 源采样位点减应用的正差之大者，和源 backlog 环形缓冲区容量不同。source_bytes_per_second、target_apply_bytes_per_second 是相邻采样的接收与应用复制 offset 非负增量折算 B/s，不等于业务净荷或网卡流量。
- estimated_lag_seconds 为 backlog / 应用速率，应用为零时空。catch_up_eta_seconds 以净追赶速率估算，不能净追赶时不要外推。整除截断到 0 不证明追平。SourceOffsetWatermark.provesZero 要求 live、同 replId、采样距今 ≤3 s 且应用覆盖源水位。此时 rpoSeconds → timestamp_lag_seconds 为 0，rpoMethod → calculation_method 为 OFFSET_WATERMARK，confidence 为 HIGH。否则 RPO 为空，OFFSET_THROUGHPUT、MEDIUM。Cluster 镜像 sync_task.last_rpo_seconds 取所有通道最近判零的交集，检查缺报及陈旧样本。状态 CAUGHT_UP 或 FINISHED 不能授权切流。
- sync_full_progress 以 task_id、full_sync_epoch、channel_id、lane 区分，比较 stage、total_bytes、received_bytes、parsed_bytes、applied_bytes 和各数量。未完成不能当成可续写位置。sync_runtime 的 heartbeat_at、lease_until、lease_owner、runtime_id、fencing_generation、phase、spool_bytes 和 sync_worker_registry 的进程心跳分开查，按 DB 时间判断。没有找到专门的 Worker 续租成功率 meter，检索 lease renewal outcome unknown、runner dropped 和 SYNC_DISPATCH_WAIT。
- GET /actuator/workerload 是按请求读取的 WorkerLoadEndpoint。instanceName 标识实例，cpuSystemPercent、cpuProcessPercent 为百分比，负数视为不可用。heapUsedBytes、heapMaxBytes、systemMemoryTotalBytes、systemMemoryFreeBytes 和 spoolDirBytes、spoolUsableBytes、spoolTotalBytes 以 B 计。spoolDir 是本机路径，限制访问。递归扫目录可能昂贵，缺目录或 I/O 失败可能读零。该端点没有时间序列留存。
- 告警起点建议，待业务 SLO 校准。跳过、force 错误、失租或未知写入出现即排查。盘用量达 70% 或持续两分钟净积压增长先定位。结合通道 90% 读取高水、主机余量和源历史窗口，不等到磁盘满。ACK pending 增长先查发送和续租，unflushed 增长查磁盘，apply gap 增长查限速、发送、回复、游标。源水位陈旧时单独报未知。

## 排障查询

以下三条 PromQL 依次显示每个实例的入缓冲吞吐量（MiB/s）、按触发方式统计的平均刷盘耗时（ms）、目标平均每组回包耗时（ms）。无事件的区间内平均值无定义。

```promql
sum by (instance) (rate(sync_source_received_bytes_sum[2m])) / 1048576

1000 * sum by (instance, path) (rate(sync_spool_force_seconds_sum[2m]))
  / sum by (instance, path) (rate(sync_spool_force_seconds_count[2m]))

1000 * sum by (instance) (rate(sync_cluster_target_reply_time_seconds_sum[2m]))
  / sum by (instance) (rate(sync_cluster_target_reply_time_seconds_count[2m]))
```

当源端积压增长而本机 apply gap 很小时，结合源端 INFO replication、发布耗时和刷盘耗时判断接收是否跟得上。当 apply gap 增长时，再看限速、目标队列、发送、回包和游标确认。目标端 INFO commandstats 只反映命令执行的一部分成本，需要和直写对照一起看。
