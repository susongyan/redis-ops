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

| 指标或计时器前缀 | 读法 |
|---|---|
| `sync_source_received_bytes_sum` | 成功发布到缓冲区的增量复制流累计字节，按命令起止位点计算，含协议开销 |
| `sync_inbox_publish_seconds` | 成功发布耗时，包含缓冲区等待和追加。仅显式配置逐条同步刷盘时包含每条的 force |
| `sync_spool_used_bytes`、`sync_spool_unflushed_bytes` | 活跃任务的 Spool 占用、待刷盘字节。保留的已消费段也可能占空间 |
| `sync_spool_force_seconds` | 命令段 force 调用。path 为 threshold 表示字节阈值或切段唤醒，timer 表示定时触发，locked 表示同步刷盘或关闭时排空 |
| `sync_spool_force_failures_total` | 后台刷盘 I/O 失败次数及逐条同步 force 失败次数 |
| `sync_spool_flush_pending_segments` | 已封段且等待刷盘的文件数。未刷字节总量沿用 `sync_spool_unflushed_bytes` |
| `sync_source_ack_pending_bytes` | 本连接已满足安全条件、尚未发送 ACK 的字节。无首次 ACK 时暂记为零 |
| `sync_source_ack_send_seconds` | 后台复制 ACK 发送计时。用 `_count` 统计成功发送次数，含心跳，不含首次同步握手 |
| `sync_source_ack_failures_total` | 后台 ACK 失败次数，含租约失效导致的退出 |
| `sync_received_ack_gap_bytes` | Worker 已接收位点减本机最近发出的复制 ACK 位点，不代表源端已收到 ACK |
| `sync_received_apply_gap_bytes` | Worker 已接收位点减本机记录的已应用位点。两个 gap 均按源通道算非负差再汇总，未知位点不计入，不含尚未读入 Worker 的积压 |
| `sync_apply_pacer_wait_seconds`、`sync_cluster_target_pipeline_wait_seconds` | 每个目标 Master 的限速等待和 Pipeline 容量等待，按各线程累计。两项均为 0 时不做速率限制 |
| `sync_cluster_target_queue_time_seconds` | 目标命令组从提交到开始写入 |
| `sync_cluster_target_send_time_seconds` | 每轮发送含编码、写 socket 及 flush |
| `sync_cluster_target_reply_time_seconds` | 每组从开始写到收到最后一条回复，包含发送和同一连接前序命令的影响，不能当成 Redis 执行时间 |
| `sync_cluster_target_rejected_groups_total`、`sync_cluster_target_io_failures_total` | 收到错误回复的组数、目标通道 I/O 故障次数 |
| `sync_cluster_window_cursor_time_seconds` | 集群增量游标确认耗时 |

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

## 临时双集群对照

仅在隔离的 Docker 测试机执行。每次调用脚本都会创建和移除临时 Redis 容器。五组依次执行，各用 72 个合成 Key，源与目标的槽分布不同。DIRECT 直写目标，CHANNEL 走实际目标通道，MEMORY 校验流式 RDB 和预热增量的结果，并确认任务没有创建日志文件，SPOOL 和 TMPFS 仅改变日志存储介质。TMPFS 依赖 Linux 的 /dev/shm，仅用于定位开销。

```bash
for mode in DIRECT CHANNEL MEMORY SPOOL TMPFS; do
  tmpfs=false
  if [[ "$mode" == TMPFS ]]; then tmpfs=true; fi
  SYNC_SPLIT_PROBE="$mode" SYNC_PROBE_TMPFS="$tmpfs" SYNC_PROBE_SECONDS=8 ./scripts/sync-cluster-it.sh --split-baseline
done
```

每种大小以每秒 1000 条为目标，发送端最多同时等待 12 个请求。完整链路每发 48 条检查各源 Master 的复制进度，单个源与其复制 ACK 相差达到 128 MiB 时暂停施压，guard_ms 单独报告这部分睡眠时间。它只用于保护测试集群的复制输出缓冲区。actual_ops 为窗口内客户端收到的成功回复速率，前两组直接统计目标回复，后三组统计源回复。confirmed_ops 按全部提交数除以含排空和游标追平的时间。每轮核对 72 个 Key 的最终值。节点 SET 统计可能包含游标脚本内部调用。jvm_cores 含压测客户端和 Worker 的 CPU，不能直接归因于 Worker。

补充对照可将上述 mode 改为 PSYNC 或 MEMORY_FAST。PSYNC 仅对新建的临时源集群启动三个复制会话，读取、解析并确认复制流，丢弃解析结果，等待源端观察到最终 ACK，校验的是源端合成值。它不写目标，不提供持久化保证，不能用作生产 ACK 策略。MEMORY_FAST 仅将 MEMORY 的单个目标 Master 带宽提高到 16,000 MiB/s。Linux 上 SYNC_CPU 行记录同机测试期间整台 runner 的空闲和 I/O 等待比例。


按 ADR-081、ADR-082，Cluster 增量每个目标 Master 共用一份 Pipeline 容量。监控中 `sync_cluster_target_pipeline_reserved` 采样入队后的排队加已发未回条数，`sync_cluster_target_pipeline_outstanding` 采样写出时的在途条数。两者的峰值可能发生在不同时刻。源端指标不能单独证明某个目标节点触发限速。

独立分支用 `[sync-stream]` 触发短测。前两组使用提交版本，后两组只在临时工作目录将准入容量扩大到两倍，网络在途上限不变。堆占用为测试 JVM 每秒采样，含压测客户端、Worker 和尚未回收的对象。若两组都未碰到 Pipeline 上限，吞吐差异不能归因于队列深度。
