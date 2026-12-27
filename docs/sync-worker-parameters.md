# Worker 参数手册

[设计入口](sync-worker-design.md) · [部署](sync-worker-deployment.md) · [指标](sync-worker-metrics.md)

## 如何确定实际值

先看任务行，再核进程启动配置。按仓库 [Config Data 规则](apollo-integration.md)，同键从高到低查命令行、JVM 系统属性、OS 环境、激活的 profile、可选 Apollo、普通导入的 ./config/、包内 YAML，最后是 Java 占位回退。额外配置位置的加载顺序也需核对。环境列为包内占位或同名大写下划线形式，直接覆盖属性与替换占位不同。接 Apollo 时不用 profile，避免同键多处发布。Worker 不读取 Platform 文件。没有把 Apollo 推送当作运行任务热调的依据。

表内键统一加 `sync.engine.`，均按**重启进程**管理。默认来自[包内 YAML](../redis-ops-sync-worker/sync-service/src/main/resources/application.yml)，示例来自[外置模板](../redis-ops-sync-worker/deploy/config/application.yml.example)，— 表示未填，空串与未填不同。[根 env](../deploy/conf/redis-ops.env.example) 也将租约、续期间隔、全量批量改为 30 s、5000 ms、100，包内分别是 60 s、10000 ms、1000。控制租约独立。默认 30 s 控制作业约 10 s 续，运行续租按模板为 5 s，按包内为 10 s。不要把模板中的实例名、数据目录或小批量直接复制到生产。

入口为 WorkerIdentity、WorkerHeartbeat、SyncControlWorker、NativeSyncRunnerManager、NativeSyncCoordinator、StandaloneSyncTaskRunnerFactory、ReplicationLimitsConfig、SplitKeySettingsConfig、SpoolRetentionWorker。硬校验不满足会在绑定、构造或首次使用时报错。标为建议的项目或调度周期没有统一业务上界校验。B 为字节，时间按列内单位。

| 属性 | 环境变量 | 包内 | 外置示例 | 约束、作用及误配后果 |
|---|---|---|---|---|
| `enabled` | `SYNC_ENGINE_ENABLED` | `true` | `true` | 布尔。关停轮询、恢复、心跳和清扫，不代替停机排空。 |
| `instance-id` | `SYNC_ENGINE_INSTANCE_ID` | `${HOSTNAME:local-sync}` | `worker-pro-01` | 非空稳定名，建议 ≤128 字符，空回退 local-sync。每次启动再拼 UUID，同名并发会覆盖注册行。 |
| `region-code` | `SYNC_ENGINE_REGION_CODE` | `空串` | `—` | 字符串，去首尾空白，超过 64 码点报空。资产区域，仅展示。 |
| `idc-code` | `SYNC_ENGINE_IDC_CODE` | `空串` | `—` | 同上，机房编码。两项配对填报，不能保证就近执行。 |
| `worker-ip` | `SYNC_ENGINE_WORKER_IP` | `空串` | `空串` | 单播 IP，空自动探测。容器须确认管理网可达，错误地址影响负载拉取。 |
| `heartbeat-interval-ms` | `SYNC_ENGINE_HEARTBEAT_INTERVAL_MS` | `15000` | `—` | 正 ms，进程上报 fixedDelay。给 Platform 失效窗留至少若干次重试。 |
| `poll-interval-ms` | `SYNC_ENGINE_POLL_INTERVAL_MS` | `500` | `500` | 正 ms，控制轮询 fixedDelay。调低增加 MySQL 开销，不能绕过派单。 |
| `precheck-concurrency` | `SYNC_ENGINE_PRECHECK_CONCURRENCY` | `1` | `—` | ≥1 个并发预检，每进程独立于运行槽。过大会集中 SCAN。 |
| `control-lease-seconds` | `SYNC_ENGINE_CONTROL_LEASE_SECONDS` | `30` | `30` | >0 s，每个控制作业独立 token，约每 1/3 周期续租，不能授予业务写权限。 |
| `lease-seconds` | `SYNC_ENGINE_LEASE_SECONDS` | `60` | `30` | ≥1 s，运行租约。大于续期间隔、最坏 DB 等待、GC 和安全边距之和，过大延长接管等待。 |
| `lease-renew-interval-ms` | `SYNC_ENGINE_LEASE_RENEW_INTERVAL_MS` | `10000` | `5000` | ≥1 ms，单独的运行续租线程 fixedDelay，关注整轮任务累积耗时。 |
| `lease-safety-margin-ms` | `SYNC_ENGINE_LEASE_SAFETY_MARGIN_MS` | `2000` | `2000` | ≥0 ms，从剩余租期扣除，余量非正会拒绝授权，0 无额外保护。 |
| `recovery-scan-batch-size` | `SYNC_ENGINE_RECOVERY_SCAN_BATCH_SIZE` | `10` | `—` | ≥1 条，单轮定向恢复扫描，调大不能突破本机槽位。 |
| `recovery-scan-interval-ms` | `SYNC_ENGINE_RECOVERY_SCAN_INTERVAL_MS` | `2000` | `2000` | 正 ms，定向恢复 fixedDelay，不改变原租约到期时间。 |
| `resume-fresh-full-on-backlog-gap` | `SYNC_ENGINE_RESUME_FRESH_FULL_ON_BACKLOG_GAP` | `true` | `true` | 布尔。恢复时无目标游标且源无法续传可同 epoch 重做该通道全量。有游标仍阻断，重做不清库。 |
| `absolute-expiry` | `SYNC_ENGINE_ABSOLUTE_EXPIRY` | `true` | `true` | 布尔。旧源相对过期改写，关掉可能在积压回放时延长寿命。 |
| `shutdown-drain-ms` | `SYNC_ENGINE_SHUTDOWN_DRAIN_MS` | `10000` | `—` | ≥0 ms，停机所有任务共享排空时间，0 不留等待。容器宽限需更长。 |
| `metric-interval-ms` | `SYNC_ENGINE_METRIC_INTERVAL_MS` | `1000` | `1000` | ≥1 ms，通道观测节流。过小增加 DB 压力，过大使判零和延迟信息陈旧。 |
| `max-concurrent-tasks` | `SYNC_ENGINE_MAX_CONCURRENT_TASKS` | `2` | `2` | ≥1 个运行槽每进程，准备中和仍占槽的暂停任务计入。核算堆、线程、盘再提高。 |
| `capacity-defer-seconds` | `SYNC_ENGINE_CAPACITY_DEFER_SECONDS` | `5` | `—` | s，实际至少 1。容量或租约冲突延后，非普通报错重试。 |
| `slot-handover-seconds` | `SYNC_ENGINE_SLOT_HANDOVER_SECONDS` | `300` | `—` | s，RESUME 遇已拆除仍持租 runner 且容量不足时的本地等待。负数禁自动交出，0 立即，非派单 TTL。 |
| `data-dir` | `SYNC_ENGINE_DATA_DIR` | `./data/sync` | `/var/lib/redis-ops-worker/spool` | 独占可写目录，按工作目录解析相对路径。换盘可能只能从目标游标续传。禁跨实例共享。 |
| `spool-encryption` | `SYNC_ENGINE_SPOOL_ENCRYPTION` | `NONE` | `—` | NONE 或 AES_GCM。前者无静态加密，后者需可用的 32 B 凭据密钥。改动前演练旧文件读取。 |
| `spool-retention-seconds` | `SYNC_ENGINE_SPOOL_RETENTION_SECONDS` | `86400` | `—` | 非负 s 建议，终态任务更新时间后的保留窗口，0 下次扫描即可清，显式清理请求可越过窗口。 |
| `spool-sweep-interval-ms` | `SYNC_ENGINE_SPOOL_SWEEP_INTERVAL_MS` | `30000` | `—` | 正 ms，各进程独立扫本地目录，频繁遍历有 I/O 成本。 |
| `segment-bytes` | `SYNC_ENGINE_SEGMENT_BYTES` | `268435456` | `268435456` | ≥1024 B，按通道切段，超大单记录可独占一段，不能代替总量限制。 |
| `fsync-interval-ms` | `SYNC_ENGINE_FSYNC_INTERVAL_MS` | `200` | `200` | ≥0 ms。0 逐条同步，否则后台定时唤醒，慢盘可超时积压。 |
| `fsync-batch-bytes` | `SYNC_ENGINE_FSYNC_BATCH_BYTES` | `67108864` | `67108864` | ≥1 B，后台刷盘唤醒线，切段也唤醒。不能当作未刷上限。 |
| `connect-timeout-ms` | `SYNC_ENGINE_CONNECT_TIMEOUT_MS` | `10000` | `10000` | 1…2147483647 ms，连接超时，过短导致握手、发现失败。 |
| `full-apply-concurrency` | `SYNC_ENGINE_FULL_APPLY_CONCURRENCY` | `4` | `4` | 1…64，全量并行度回退，任务正值优先。按源通道配池，受目标连接串行约束。 |
| `full-apply-queue-capacity` | `SYNC_ENGINE_FULL_APPLY_QUEUE_CAPACITY` | `2000` | `2000` | 条数 ≥ Worker 全量并发，Cluster 每源向上均分，至少 1，另有字节门。 |
| `full-apply-pipeline-size` | `SYNC_ENGINE_FULL_APPLY_PIPELINE_SIZE` | `1000` | `100` | 1…10000 条，全量批条数回退，字节预算可提前切批。 |
| `incremental-apply-pipeline-size` | `SYNC_ENGINE_INCREMENTAL_APPLY_PIPELINE_SIZE` | `1000` | `1000` | 1…10000 条，增量读取及目标 Pipeline 回退，任务热调优先。 |
| `replication-max-frame-bytes` | `SYNC_ENGINE_REPLICATION_MAX_FRAME_BYTES` | `134217728` | `134217728` | 1024…536870912 B，单复制帧，段重读限额由其加 56 B 派生。降低前检查存量段。 |
| `replication-max-arguments` | `SYNC_ENGINE_REPLICATION_MAX_ARGUMENTS` | `1048576` | `1048576` | 16…10000000 个参数每帧，限制解析数组。超限不能靠增大 Pipeline 解决。 |
| `transaction-max-commands` | `SYNC_ENGINE_TRANSACTION_MAX_COMMANDS` | `100000` | `100000` | 1…1000000 条，单个源事务组装上限，另受总字节限制。 |
| `transaction-max-bytes` | `SYNC_ENGINE_TRANSACTION_MAX_BYTES` | `134217728` | `134217728` | 1024…536870912 B，单个源事务组装上限，不截断事务。 |
| `full-apply-transaction-max-bytes` | `SYNC_ENGINE_FULL_APPLY_TRANSACTION_MAX_BYTES` | `4194304` | `4194304` | ≥1024 B，全量批字节预算，也供拆分批继承。不能限制单个大对象。 |
| `full-apply-queue-max-bytes` | `SYNC_ENGINE_FULL_APPLY_QUEUE_MAX_BYTES` | `67108864` | `—` | ≥1024 B，全量队列，Cluster 每通道至少 1024 B 向下均分。超预算单项独占额度通过。 |
| `full-apply-socket-timeout-ms` | `SYNC_ENGINE_FULL_APPLY_SOCKET_TIMEOUT_MS` | `300000` | `—` | ≥1000 ms，目标连接读等待，覆盖全量及增量。需容纳最大 RESTORE，注意 socket 整数范围。 |
| `full-apply-max-restore-bytes` | `SYNC_ENGINE_FULL_APPLY_MAX_RESTORE_BYTES` | `67108864` | `—` | ≥0 B，超过触发可拆集合路径，需策略允许，0 关闭拆分。全值路径仍需控制大小。 |
| `full-apply-split-batch-bytes` | `SYNC_ENGINE_FULL_APPLY_SPLIT_BATCH_BYTES` | `0` | `—` | B，≤0 继承全量批预算。启用拆分时有效值 ≥1024。 |
| `full-apply-split-batch-commands` | `SYNC_ENGINE_FULL_APPLY_SPLIT_BATCH_COMMANDS` | `512` | `—` | 条，开启拆分时 1…10000，元素批同时受字节约束。 |
| `full-apply-split-hard-cap-bytes` | `SYNC_ENGINE_FULL_APPLY_SPLIT_HARD_CAP_BYTES` | `503316480` | `—` | B，≥拆分阈值，限制整值路径。需低于目标 bulk 容量，过大值可跳过并告警，必须核对。 |
| `full-apply-split-stream-cap-bytes` | `SYNC_ENGINE_FULL_APPLY_SPLIT_STREAM_CAP_BYTES` | `0` | `—` | B，0 不额外封顶流式集合，否则 ≥拆分阈值。单元素和整值保护仍独立。 |
| `full-apply-unsupported-type-policy` | `SYNC_ENGINE_FULL_APPLY_UNSUPPORTED_TYPE_POLICY` | `FAIL` | `—` | 仅 SKIP（忽略大小写）选择跳过，其余按失败处理。作用于解析不支持类型，如 MODULE_2。 |
| `full-apply-precheck-sample-keys` | `SYNC_ENGINE_FULL_APPLY_PRECHECK_SAMPLE_KEYS` | `500` | `—` | ≥0 个键每源节点，0 关闭抽样，不能关闭启用拆分时的 bulk 校验。漏样不代表安全。 |
| `precheck-socket-timeout-ms` | `SYNC_ENGINE_PRECHECK_SOCKET_TIMEOUT_MS` | `30000` | `—` | 建议正 ms，预检命令连接读等待，与长写连接独立。过长占用预检槽。 |
| `precheck-downgrade-migration` | `SYNC_ENGINE_PRECHECK_DOWNGRADE_MIGRATION` | `false` | `—` | 布尔。仅放宽迁移源高于目标的版本门禁，DR 仍要求主次版本一致，不能消除命令降级风险。 |

## 仅 Java 绑定的项

仍加上述前缀。环境名按同一规则转换。以下均未填入两个 YAML。TargetResetter 对每个目标按键数计算 FLUSHDB 超时，取 base 加 max(0,keys) × perMillion / 1000000 向下取整，限制在 base 和 max 之间。握手另用 10 s。建议三个值为正且 max ≥ base，超时不能证明未执行。

| 属性 | 回退 | 作用 |
|---|---|---|
| `spool-sweep-initial-delay-ms` | 60000 | 首次清扫延时，非负 ms |
| `target-flush-base-timeout-seconds` | 30 | 基础 s |
| `target-flush-timeout-per-million-keys-seconds` | 60 | 每百万键增加 s |
| `target-flush-max-timeout-seconds` | 900 | 上界 s |
| `incremental-apply-batch-max-bytes` | 空串 | 已废弃，非空仅告警，不能限内存 |

## Platform 与管理网

同样按重启管理，环境名为大写且点、连字符转下划线。SyncDispatcher、SyncDispatchService、SyncService 和 SyncWorkerRegistryJanitor 各用自己的配置。以下并非 Worker 本机轮询参数。

| 键 | 默认 | 边界 |
|---|---|---|
| `platform.jobs.enabled` | true | 布尔，关闭该副本的调度，至少一台 Platform 开启 |
| `sync.dispatch.interval-ms` | 1000 | 正 ms，轮次结束后再等，互斥失败跳轮 |
| `sync.dispatch.ttl-seconds` | 30 | >0 s，未消费授权时效，过短反复派发 |
| `sync.worker.heartbeat-stale-seconds` | 60 | >0 s，注册在线门槛，失效不撤销运行租约 |
| `sync.worker.registry-retention-seconds` | 1800 | 建议大于失效窗，清理旧注册行 |
| `sync.worker.registry-purge-initial-delay-ms` | 120000 | 非负 ms，首次清理 |
| `sync.worker.registry-purge-interval-ms` | 600000 | 正 ms，后续清理间隔 |

Worker 默认 server.port 8081（SYNC_SERVICE_PORT），若 management.server.port 为正则上报管理端口。spring.task.scheduling.pool.size 默认 2。限制 health、info、prometheus、workerload 访问到管理网络。SYNC_FLYWAY_ENABLED 保持 false。DB_URL、SYNC_DB_USERNAME、SYNC_DB_PASSWORD 与 REDIS_OPS_CREDENTIAL_KEYS 从隔离配置注入，禁在日志或工单打印。

## 任务覆盖及预算演算

SyncService.create → SyncTask 常量 → sync_task（驼峰转下划线，命令策略存 command_policy_json）→ WorkerSyncTask → SyncApplyLimits。三个调优正数优先于 Worker 回退，新任务省略也会写入 Platform 默认值。用 SYNC_LIMITS 的 PREPARE、UPDATE 及 TASK / WORKER 核对。修改走带版本与幂等键的 limits 接口，活跃任务通过 RATE_LIMIT 通知，既有状态转换保留 desiredAction。不能只改数据库。

| API 字段 | 省略或范围 | 生效点 |
|---|---|---|
| relationId / sourceClusterId / targetClusterId / purpose | 有 ACTIVE 关系时取主备方向、DISASTER_RECOVERY，否则显式两端，目的默认 ADHOC | 创建时校验方向与资产，不能热切 |
| syncMode / sourceDb / targetDb | 新建 FULL_AND_INCREMENTAL。Cluster 仅 0，可省。单机和 Sentinel 必填非负 | 按端校验，恢复用原任务 |
| includePatterns / excludePatterns / confirmFullKeyspace | 各 ≤100 条，每条非空且 ≤1024 UTF-8 B。包含默认全选，排除默认空。包含缺省、空列表或有纯星号项须显式确认 | KeyFilter 按二进制 glob，命中任一包含且无排除。确认不能放开保留域 |
| workerInstance / clearWorkerAssignment | ≤128 字符。预检可指定，启动省略继承，显式清除与指定互斥 | 指定实例须在线，按稳定名称限制派单 |
| resetMode / allowTargetFlush / writeFenced / writeFenceNote | START 与 RESTART_FULL 默认 PRESERVE，FLUSH 需显式允许。重做省略隔离声明时继承原声明 | 每次新 epoch，清空需排除目标冲突。声明不能替代外部停写 |
| rateLimitOps / bandwidthLimitBytesPerSecond | 创建 50000 条/s、1073741824 B/s，更新明确给出，分别 0 不限、负数拒绝 | 增量动态。Cluster 目标每任务每 Master 共享，按发送命令和目标 RESP 字节，重发、广播逐节点计。单目标走 ApplyPacer，按源处理计量。全量不由此限速 |
| spoolLimitBytes | 创建 53687091200 B，更新提供正数 | SPOOL 硬限在创建本地对象时确定。Standalone 高水随当前任务值变，Cluster 通道按 prepare 分配固定。调参后必须检查日志及磁盘，不能当在线扩盘。MEMORY 仍需合法字段 |
| fullApplyConcurrency / fullApplyPipelineSize | 4、1000，范围 1…64、1…10000 | 仅 CREATED、CHECKING、READY、FAILED、BLOCKED 可能允许变动，按下一次准备或建池规划，暂停不开放 |
| incrementalApplyPipelineSize | 1000，1…10000 | 动态，缩小等在途回落，放大唤醒，按命令而非字节 |
| bufferMode | SPOOL 或 MEMORY，创建默认 SPOOL | 仅 fullSyncEpoch 为空且不在 CHECKING、READY 时可改，启动后换模式需新任务 |
| policyVersion / allowDestructiveCommands / allowSafeSplit / additionalBlockedCommands | 新建默认 v3、false、true、空集合 | 固化策略。旧缺省按 strict v1，不能靠修改 Worker 参数扩权 |

例如 4 个持续活跃目标 Master，设置 5000 条/s、26214400 B/s 时名义总上限约 20000 条/s、100 MiB/s。首批可突发，热点不能借用空闲节点额度。三个源通道分 3 GiB 时，每通道 max(段大小, 3 GiB / 3) 即 1 GiB，90% 为读取高水线。若总预算只有 300 MiB 而段为 256 MiB，则三通道硬限合计可达 768 MiB。额外预留 RDB、索引、保留段、其他任务和文件系统余量。单个 128 MiB 帧、事务展开、排队和在途引用可同时占堆，不能用命令窗口代替堆预算。
