# 数据同步设计分析（现状）

> **历史文档**。下文同步实现、配图及升级顺序保留供追溯，操作时使用[现行设计与九张时序图](sync-worker-design.md) · [参数](sync-worker-parameters.md) · [指标](sync-worker-metrics.md) · [运行手册](sync-operations-runbook.md)。旧抢占流程见 ADR-077 的定向派单替代方案，旧 pending / WATCH 流程已由 ADR-076 元数据 CAS 取代。业务写仍可能先行生效。MEMORY 直流见 ADR-081，目标共享窗口与每主限速见 ADR-078/082。

> 状态：已完成
> 范围：redis-ops-sync 数据面整体设计——控制面编排、全量/增量链路、正确性机制、安全、背压与可观测性
> 分析基准：2026-10-20 的数据面代码状态；所有 `文件:行号` 引用以该时点为准
> 2026-12-03 更新：目标侧两键模型（[ADR-040](adr/ADR-040-target-two-key-replay-model.md)）已落地，§5-4、§6 的
> "两段式 checkpoint" 一行、§10 的亮点 #1 与风险 #2 按 ADR 更新；其余内容与行号仍以基准为准
> 关联文档：[big-key-split-design.md](big-key-split-design.md)（大 key 拆分，设计评审中，本文 §10-#5 关联）、[apollo-integration.md](apollo-integration.md)

## 1. 系统定位与协作模型

三系统分工：**Platform**（管理端，业务控制面）→ **MySQL 控制表**（唯一协作媒介）→ **sync worker**（独立部署的数据面）→ **前端**（`redis-ops-frontend`，展示）。worker 不依赖 Platform 源码，只通过 `redis-ops-sync-contract`（0.3.4）共享枚举/策略/能力判定，通过 MySQL 表接收指令、回写状态。Worker 不执行 schema migration，升级顺序固定为 Platform 先行（README）。

```
Platform ──写──▶ async_job / sync_task ──轮询──▶ SyncControlWorker（500ms）
                                                      │ claim job
                                                      ▼
                                              NativeSyncCoordinator
                                                      │
                            ┌─────────────────────────┴──────────────────┐
                            ▼                                            ▼
                 StandaloneSyncTaskRunner                     ClusterSyncTaskRunner
                 （源/目标均非 Cluster）                    （每源 master 一 channel）
                            └───────────┬──────────────────────────────┘
                                        ▼
              源端 PSYNC 复制流 ──▶ 加密 spool（磁盘）──▶ 目标端 RESP 会话（fence 保护）
```

## 2. 模块划分

| 模块 | 职责 | 特点 |
|------|------|------|
| `sync-protocol` | RDB 流式解析、RESP 编解码、复制握手、命令规划 | 纯库、零 Spring 依赖、自带单测 |
| `sync-service` | 运行时：runner、控制轮询、spool、预检、持久化 | Spring Boot 3.3 / JDK 21 / MyBatis |
| `redis-ops-sync-contract` | 状态枚举、命令策略/能力、契约版本 | Platform 与 Worker 的共享语言 |

分层干净：协议层可独立测试，运行时层只做编排与生命周期。

## 3. 任务生命周期（控制面）

- **指令通道**：`async_job` 8 类 job_type（PRECHECK/START/RESUME/RESTART_FULL/PAUSE/FINISH/CANCEL/RATE_LIMIT），claim 规则区分指派认领（START，满槽时不抢无主作业）与 owner 路由（`claimRouted` 同步回收过期 `RUNNING`，满槽时 RESUME/RESTART_FULL 仅认领本机持租约任务）；满槽或租约暂被占用走 `defer` 延后（`capacity-defer-seconds`，默认 5s，不消耗 `attempts`，节流写 `WAITING_FOR_SLOT`/`WAITING_FOR_LEASE`）；真失败指数退避 `LEAST(60,POW(2,attempts))` 后转 FAILED，拉起类作业耗尽时追加 `CONTROL_JOB_EXHAUSTED` 任务事件（ADR-050，`WorkerControlJobMapper.java`）。
- **状态机**：15 态（`SyncContractStatus`），`WorkerSyncTransitionPolicy` 白名单约束 + `sync_task.version` 乐观锁写入，终态不可出；CAUGHT_UP 必须携带 rpoSeconds（`WorkerMyBatisSyncRepository.java:98`）。
- **并发治理**：槽位账本（`max-concurrent-tasks=2`，统计在建、关闭中及 `occupiesSlot()` 为真的活跃 runner）与租约解耦——`BLOCKED`/`FAILED` 僵尸在关完连接与在途写批次后释放并发槽、仅留 `active` 继续续租保住本地 spool 亲和，满槽等待 `RESUME` 超过 `slot-handover-seconds`（默认 300s，`RESTART_FULL` 立即）后释放租约移交空闲 worker（ADR-050）；单线程 MAX_PRIORITY 租约续期线程（5s 周期）；`NativeSyncRecoveryWorker` 每 2s 扫描租约过期的可恢复任务发起接管（本机满槽时跳过）。
- **启动副作用**：START 时由 coordinator 对目标逐节点 FLUSHALL/FLUSHDB（`TargetResetter`，每节点记 TARGET_FLUSH 事件）——目标库被清空是设计内行为，靠 precheck 的 DISTINCT_CLUSTERS 防误配。

## 4. 全量同步链路

```
PSYNC ? -1 → FULLRESYNC ─▶ RDB 边收边写加密 spool ─▶ ACK ─▶ 并行解析+多lane RESTORE
                                                                    │
                              whole-RDB checkpoint ◀────────────────┘
                                    │
              replaySpool（重放 RDB 传输期间积压的增量命令）→ PSYNC <replId> <offset> 续传 → applyLive
```

- **握手**：AUTH（密码 char[] 用后清零）→ PING → REPLCONF capa psync2 → PSYNC；支持 diskless（EOF marker）（`ReplicationHandshake.java:17-70`）。
- **RDB 解析**：流式、保留 RDB 原始编码直接拼 DUMP payload（附版本字节+CRC64），不做对象级反序列化；module/pre-GA 编码解析期即 fail-closed（`RdbStreamParser.java:87-88`）。
- **应用侧**：`FullRestorePool` N lane（默认 4）+ 有界队列（2000 条）+ pipeline 100 条/4MB 切批；每批 `WATCH fence → MULTI{N×RESTORE REPLACE ABSTTL + 进度 SET} → EXEC`，失败重连重试 3 次（`FullRestorePool.java:168-182`）。
- **checkpoint 粒度 = 整个 RDB**：全量应用完成才写一次 checkpoint（`StandaloneSyncTaskRunner.java:398-403`），失败即整轮重来——简单且正确（幂等 RESTORE），代价是大任务重跑成本高。

## 5. 增量同步链路

读线程（readLoop）与写线程（applyLive）经 `IncrementalInbox` 衔接：读线程每条命令先写 spool 再推进"已收到"offset，从不等写线程；写线程按游标从 spool 回放到已收到的位置，一条路径不论落后一条还是一小时的积压（ADR-054；此前的内存队列与溢出/恢复两态见 ADR-049）。`buffer_mode = MEMORY` 的任务（ADR-055，默认仍是 SPOOL）追平后改走内存相：命令只进按任务共享的内存池（预算 = JVM 最大堆的 25%，worker 级可配）、不再落盘，池满停读、停满断开源连接、降到一半再续传，进程内不回落 spool：

1. **读**：半帧防御——SocketTimeout 时帧内已消费字节则转 EOF，绝不推进 offset（`ReplicationCommandReader.java:39-48`）；帧首之前的 `\r`/`\n` 不算已消费——部分重同步成功后源端会把请求偏移处的最后一字节（上一帧结尾的 `\n`）再送一次，其后没有写入就是空闲，不是半帧（ADR-040 §5）。每条命令带 `[startOffset,endOffset)`。
2. **SPOOL 接收和确认**　`spool.append` 成功后推进已接收位点。源端 ACK 还受有效租约、已刷盘位点或已应用位点限制，见 ADR-048。
3. **事务组装**（v3 策略）：Assembler 管边界（MULTI/EXEC 配对，pending 上限 10,000 条/16MB，流内出现 DISCARD/WATCH 即 fail）→ Batcher 管去重与合批（`endOffset <= max(consumed, committed)` 丢弃重叠）→ Planner 管语义裁决（整单元先判：跨库/跨作用域/跨 slot/保留前缀，再逐命令规划）（`SourceTransactionPlanner.java:25-98`）。
4. **应用**　普通增量按任务的 `incremental_apply_pipeline_size` 条数取数。未显式配置时回退到 Worker 默认值 1000 条。任务级 OPS 和带宽控制发送频率。按 ADR-061，Cluster 目标按实时槽表分组，纯 SET 在本批命中的主节点上并发，节点内按序收发。按 ADR-040，先校验目标 fence 和 cursor，确认所有业务回复后再写 cursor。全部命令被跳过的批次只在内存推进 offset，cursor 由下一个含目标命令的批次顺带写入，或空闲 5 秒、暂停、drain 前补写。写目标之前，相对 TTL 命令（`EXPIRE`/`PEXPIRE`/`SET … EX|PX`/`SETEX`/`RESTORE key ttl`）在计划层按**源端时钟**改写为绝对时刻（`RelativeExpiryRewriter`，ADR-053）：时刻 = 读线程**收到该命令**时源端的钟——`IncrementalInbox` 为每条带相对 TTL 的命令记下自己的接收时刻（其他命令每 250 ms 记一个节拍样本，只作环满对折后的兜底；按已应用的 offset 截头），有源端时钟读数时直接存源端时刻，索引随 spool 落到 epoch 目录的密封边车 `receive-times.bin`（跟 spool 的 fsync 定时器每拍落盘、读线程 5 s 一次兜底、停机时钉住；重启只读回 spool 持久到的那一段，其后没来得及写进边车的"丢失段"按上一个进程最后一次 append 的时刻定，2026-12-19 修订），所以 spool 回放、重启后回放、事务内每条命令都按自己的接收时刻改写；源端时钟由 `SourceOffsetWatermark` 在读线程第一次 `read()`、每次重连后、之后至多每 60 s 在同一只读连接上 `INFO replication` 之后读 `TIME` 取得。
5. **多 DB 过滤**：跟踪复制流中的 SELECT，仅 `sourceDb` 的命令落目标（其余 skip），实现多 DB 源 → 单 DB 目的映射。

## 6. 正确性内核（本设计最有价值的部分）

四层机制互相咬合，解决"分布式下双写者与半提交"问题：

| 机制 | 实现 | 防什么 |
|------|------|--------|
| **MySQL 租约 + fencing_generation** | claim 原子 UPDATE，每次 claim 代数 +1（`WorkerSyncMapper.java:45-59`） | 双 worker 同时认为自己是 owner |
| **进程内 LeaseGuard** | 单调时钟，deadline = 租期 − 2000ms 安全边际，revoke 后不可复活 | 长 GC/JVM 暂停后的僵尸写 |
| **Redis fence 键** | `v1\|epoch\|generation\|runtimeId\|workerId`，写事务前 WATCH 校验四元组属主 | 旧 worker 在租约丢失后继续写目标 |
| **两键 fence + cursor（ADR-040）** | 每个任务（集群：每通道）在目标锚点只有 fence 与 cursor 两把键。fence 每次 runtime 启动发布一次，被目标以瞬时类错误（`CLUSTERDOWN`、`LOADING` 等）拒绝时按 1/2/4/8 秒退避、重开会话重试共 5 次（事件 `TARGET_FENCE_REFUSED`），仍被拒即 `BLOCKED_TARGET_UNREACHABLE` 并保留键，永久类拒绝照旧 FAILED；之后每批 `WATCH fence cursor` → 读校验 → `MULTI` 业务命令 + `SET cursor` → `EXEC`，3 次往返。写结果不确定（IO 异常）时重连、重读 cursor 后**重放一批**；命令被拒即 `BLOCKED_TARGET_COMMAND_REJECTED`，fence/cursor 值无法解析即 `BLOCKED_RESERVED_NAMESPACE`。基准版本是先写 `pending-batch-v2` 标记 → 执行 → 确认覆盖，读到 pending 即 BLOCKED_TARGET_BATCH_UNCONFIRMED 拒绝重放 | 旧 worker 的迟到写被 `WATCH` 拦下；"命令可能已执行"的歧义改用 fence 内的幂等重放（≤1 批）解决，不再需要 pending 标记与人工介入 |

epoch（fullSyncEpoch）隔离不同轮全量；generation 隔离同任务不同接管者。旧 worker 的迟到写会因 fence 属主不符在 EXEC 前被拦下（WATCH 失败 → FencingException → LEASE_LOST 路径）。

**崩溃恢复三级递降**：目标 checkpoint 直接续传（PSYNC continue）→ spool 重放（`forEachCommandAfter(applied)`）→ spool 元数据全量重跑；spool 目录被锁则 takeover 目录降级重放（`StandaloneSyncTaskRunner.java:314-345`）。续传时源端答 `FULLRESYNC <replId> <offset>` 且 replId、offset 都与通道停下时一致，说明全量之后源端没有传播过任何命令（Redis 拒绝位于 backlog 首字节之前的偏移，而 backlog 恰在本通道全量起点之后一字节创建，"全量后一条命令都没消费"的通道每次重连都是这个答复）：丢弃源端送来的 RDB、从原偏移继续（`SourceReplicationSession.startsAtOurOffset`），不再 `BLOCKED_REQUIRES_FULL_RESYNC`；replId 或 offset 不同照旧阻塞。

**spool 目录绑定 epoch（ADR-047）**：本地 spool 落在 `{data-dir}/{taskId}/epoch-{fullSyncEpoch}/`（集群再加 `{channel}/`），回放只会读到当前 epoch 的段。新 epoch 启动只用自己的目录，拿到目录锁后先清空再 fsync 目录；同 epoch 恢复继续用当前 epoch 的目录，只有本机从未有过该任务的 `epoch-*` 目录时才回退到升级前的旧布局目录（`takeover-<uuid>` 降级目录同样按 epoch 分）。被取代的 epoch 目录由 `SpoolRetentionWorker` 在下一轮清扫删除（目录锁可全部取得、且 60 秒内没有变化才删），事件 `SPOOL_EPOCH_PURGED current=<epoch> bytes=<n>`。

**spool 组提交与读写提速（ADR-048）**：`append` 不再逐条 `fdatasync`，改为定时（`sync.engine.fsync-interval-ms`，默认 200）刷盘，按字节的批量规则（`fsync-batch-bytes`，默认 64 MiB）只做兜底——一个间隔内攒满这么多才由追加者先刷，配 0 退回逐条刷；明文写吞吐约 950 → 25 万条/秒。发给源端的 ACK 不超过 `max(已落盘 offset, 目标已应用游标, 命令流起点)`，所以断电最多丢最后一个刷盘窗口内未被 ACK 的记录（从源端重取），已确认的不丢。非正常退出后 `prepare()` 校验最后一段的记录完整性和偏移连续性、截掉残尾；正常关闭留 `.clean` 标记让下次启动免检。RDB、`full.meta`、新建段、新建目录仍是强刷屏障。回放按记录头先跳过游标之前的记录（明文 25–32 万 → 45–69 万条/秒）；prune 走段尾缓存，扫描移出 spool 锁，spool 内统一 1 秒节流。

**限速按批与 spool 吸收积压（ADR-049，队列部分已由 ADR-054 改写）**：应用限速不再逐条 `parkNanos`（本机每条多付约 57µs 的定时器余量，配 5 万 ops/s 只跑到约 1.24 万），改为每批按"目标命令数 ÷ ops 限额""编码字节 ÷ 带宽限额"折算一个纳秒额度、一批只停一次，配多少就是多少；批的条数同时受 `min(配置值, ops 限额 / 5)` 约束，限速越低批越小。读线程不等队列位置：每条命令写 spool 后推进"已收到"offset（`IncrementalInbox`，两个 runner 共用；ADR-054 起没有内存队列，这条回放路径是唯一路径），写线程从 `max(已应用, 已交给写线程)` 的 offset 起用游标读 spool（`EncryptedSpool.replayCommands`，游标跨调用保留，不持 inbox 锁；游标落后很远或所在段已被清掉时，从内存里的定位标记——读线程每写 1 MiB 留一个——处往前找，最多读 1 MiB 记录的偏移），已收到的大于它而读到的为空 → `BLOCKED_REQUIRES_FULL_RESYNC`（spool 缺记录，不跳过）。写目标侧变慢（限速低于源端、目标抖动、暂停、全量导入）因此先由 spool 吸收到限额的 90%，不再一满就压源端复制缓冲；读线程自身上限（≈21 万条/秒/通道）以上的过载仍然压在源端。

## 7. 安全设计

- **静态凭据**：`redis_cluster_secret` 表 AES-256-GCM（IV=密文前 12B，AAD 绑定 secret_uuid），密钥环来自 `REDIS_OPS_CREDENTIAL_KEYS` 环境变量、禁空默认；明文只存 char[] 且 close 时清零（`WorkerCredentialDecryptor.java:24-81`）。
- **落盘数据**：spool 默认明文（`SYNC_ENGINE_SPOOL_ENCRYPTION=NONE`，换取同步热路径吞吐）；可显式配 `AES_GCM` 开启加密——per-task key = HMAC-SHA256(master, "redis-ops/sync-spool/v1"+taskId)，记录级随机 IV + GCM tag，AAD 绑定 taskId+kind+段号（防换段重放）；读取侧长度/CRC/认证三重校验，且按文件本身识别格式，切到 NONE 仍可恢复此前加密写出的 spool（ADR-048 起回放对游标之前的记录只读记录头就跳过，不再做 CRC/认证——它们本来就被丢弃；非正常退出后 `prepare()` 对最后一段做一次完整校验并截掉残尾）。
- **日志纪律**：错误消息截断脱敏入库；fence/checkpoint 解码 fail-closed 不回显原始字节。
- **保留命名空间**：`__redis_ops_sync_*` 前缀在源端 skip、目标端 precheck 扫描冲突 fail-closed。

## 8. 背压与限流（四层）

1. `IncrementalInbox`：没有内存队列，命令不驻留内存——读线程只写 spool，写线程按游标回放（ADR-054；取代 ADR-049 的队列与溢出/恢复两态，`INCREMENTAL_OVERFLOW` / `INCREMENTAL_RESUMED` 事件与 `sync_inbox_*` 计数器随之删除）。MEMORY 任务追平后在切换点之后改从内存池交付（ADR-055），游标过切换点前仍读 spool，续传点取 `max(游标, spool 末尾)`。是否被限速看通道表：本通道目标速率贴着任务限速而源速率更高即是被限速（限速是任务级的，多通道同时落后时把各通道 target 速率相加再比），各项都低于限值 = 目标真的慢；
2. spool 水位：≥ `spool_limit_bytes`×90% 时读循环停下（`ClusterSyncTaskRunner.Channel.readLoop`、`StandaloneSyncTaskRunner.readLoop`），**只在事务外停**：停下时把活动段封掉（`EncryptedSpool.sealActiveSegment`），applier 应用到段尾、prune 删掉它之后空间才回来，空闲的写线程也 prune（ADR-053，2026-12-19 修订；此前活动段只靠轮转关闭，限额 < 段大小 ÷ 0.9 时读线程会冻在线上）。一条记录或未闭合事务的余下部分放不进限额 → 写前抛 `BLOCKED_SPOOL_LIMIT_EXCEEDED`，任务 BLOCKED 而不是重连重写——读线程只受这里背压，从这里才传导到源端；
3. 源端复制积压：读线程停读后 ACK 停在原地，压力落在源端的 replica 输出缓冲（Redis 5 默认 `slave 256mb 64mb 60`），撑爆即断链；重连答 FULLRESYNC 就是 `BLOCKED_REQUIRES_FULL_RESYNC`；
4. 应用限速：`ApplyPacer` 按批计——每批按 ops、带宽两个限额各折算一个纳秒额度取大者，一批只 park 一次；批的条数上限 `min(配置值, max(1, ops 限额 / 5))`（ADR-049）。

含义：worker 永不丢数据，只会变慢。写目标侧变慢先由 spool 吸收，最多吸到 spool 限额的 90%（平台默认单任务 50 GiB，集群按源节点数均分）；超出读线程自身上限（≈21 万条/秒/通道）的部分仍然压在源端复制积压。

## 9. 可观测性

- **RPO**（ADR-043，`已实现`）：worker 不再向**源端**写任何数据（ADR-043 之前是每秒写一个心跳 key、沿复制流回来时提取时间戳）。读线程在**只读**连接上至多每秒读一次 `INFO replication`（`SourceOffsetWatermark`），记下源的 `master_replid` / `master_repl_offset`；采样时读数不超过 3 s、复制 id 相同且目标已应用的 offset 覆盖它，才算证明 `rpoSeconds = 0`（`rpoMethod = OFFSET_WATERMARK`，confidence `HIGH`）。其余情况 RPO 为空（`OFFSET_THROUGHPUT`，`MEDIUM`），只给按 offset 差/吞吐算出的估算；读数失败只计指标、退避 5 s 重试、每通道每分钟至多一条告警与任务事件，不影响任务状态。每次采样把结论（0 或空）同时写回任务的 `last_rpo_seconds`（不带状态与版本的观测列，集群任务取全部通道都证明才为 0），所以列表与详情头部的 RPO 等于最新一条采样；暂停期间应用停、采样不停，源端一有新写入 RPO 即为空。
- **过期时间对齐**（ADR-053，`已实现`）：相对 TTL 改写计数 `sync_absolute_expiry_rewritten_total{channel}`（改写条数）与 `sync_absolute_expiry_unavailable_total{channel}`（看到相对 TTL 但没有可用时间——比边车里最老的样本还早、对折后没有后继样本、源端时钟还没读到——这些命令保持相对，目标键会晚一个积压过期）；`sync_source_clock_unavailable_total{channel}` = 源端 `TIME` 读不出来的次数（只计数，不影响任务状态，保留上次读数、下一秒重试）；`sync_receive_time_journal_failed_total{channel}` = 接收时间索引的边车读不出或写不进的次数（读不出当作空、只计数；写不进下一拍重试、只计数）。
- 全量进度按 lane 级 stage/bytes/keys 每秒聚合入库（`FullSyncProgressTracker`）；指标、事件流水（sync_task_event）、Prometheus 端点齐备。

## 10. 设计评价

### 亮点

1. **正确性优先的一致取舍贯穿始终**：未知命令 fail-closed、半帧不推进 offset、fence 四元组属主校验、cursor 不可解析即停——歧义场景选择"停下来"；唯一例外是目标写结果不确定的批次，ADR-040 改为在同一 fence 内重放一批（幂等）而不是停下等人。
2. **平台解耦干净**：数据面零 API 依赖，MySQL 表即契约，worker 可独立发布。
3. **安全默认值高**：静态加密凭据 + 可选落盘 spool 加密（`AES_GCM`，默认 `NONE`）+ 密钥分层派生。
4. **协议层可测性好**：sync-protocol 纯库 + 完整单测（parser/planner/assembler 均有对应 Test）。

### 当前风险与局限（按严重度）

| # | 问题 | 依据 | 影响 |
|---|------|------|------|
| 1 | **目标端会话无读超时**：`TargetCommandSession` 构造只设 connect 超时，不设 `SoTimeout`（56-72 行）；且 socket read 不响应中断，`cancel()` 的 `shutdownNow()` 解除不了阻塞 | 全部目标写路径 | 目标端 TCP 半开/主从切换挂起时，apply 线程**无限期阻塞**，任务既不死也不推进，需重启进程 |
| 2 | **增量路径每批固定往返开销**：基准的两段式约 18 次往返/批（prepare + apply + confirm 三段 `WATCH`/`MULTI`/`EXEC`） | `apply()` 设计 | 小命令密集场景吞吐受限，单目标连接串行（Standalone）放大此问题。**已由 ADR-040 解决**：一批 3 次往返（集群按节点 `N+2`），瓶颈转移到 spool 逐命令 fsync；后者由 ADR-048 的组提交解除（约 950 → 25 万条/秒） |
| 3 | **全量失败整轮重来**：checkpoint 粒度=整个 RDB | §4 | 百 GB 级任务在 99% 处失败也要全重跑（无断点） |
| 4 | **Cluster 拓扑变化即 BLOCKED**（源 reshard、master 增减） | `ClusterSyncTaskRunner:839-856` | 迁移期间源集群 reshard 会中断同步，需人工恢复 |
| 5 | **值路径内存放大**：RDB 值在 worker 堆内约 4 份拷贝 + 队列按条数背压 | `RdbStreamParser:94-102`、`FullRestorePool:70` | 大 key 场景 OOM 风险——即已立项的 big-key-split 方案要解决的问题（后续单独评审） |
| 6 | 预检版本窗口 5.0–8.4、DR 要求版本一致、多 key 需 6.2+ | `SyncPrecheckExecutor` | 老版本目标受限；属产品边界而非缺陷 |

#1 建议独立立项修复（它不是大 key 问题，是当前设计的可用性隐患）；#5 的拆分方案已在 [big-key-split-design.md](big-key-split-design.md) 评审中，其 P0 三项前置修复（字节级背压、去访问器 clone、SoTimeout）恰好同时缓解 #1——后续评审大 key 方案时建议合并考虑。
