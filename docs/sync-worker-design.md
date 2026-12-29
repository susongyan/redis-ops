# Redis 同步 Worker 详细设计

[Hybrid M1 整合候选 · 隔离验收与发布限制](reports/hybrid-m1-release.md)

当前为 [M1 三模式](sync-hybrid-design.md)，按 [控制接口](sync-buffer-api.md) 和 ADR-084 至 088、091 执行，覆盖早期 ACK、自动恢复与暂停约定。新同事先按[部署](sync-worker-deployment.md)和[运行手册](sync-operations-runbook.md)准备独立环境，再按本文追踪一次请求。[参数](sync-worker-parameters.md) · [指标](sync-worker-metrics.md) · [实例](sync-worker-visibility.md) · [性能排查](sync-worker-performance.md) · [历史实测](benchmarks/worker/README.md) · [验收与维护](worker-doc-acceptance.md)

从以下源码目录按类名定位。方法名指生产入口，测试名对应同模块 src/test。以下图从[图源](../scripts/worker-sequences.py)生成，展示因果和互斥分支，不能当作耗时比例或一条必经链。

- [Platform 应用层](../redis-ops-platform/application/src/main/java/io/github/susongyan/redisops/platform/application/sync/) 和 [SQL](../redis-ops-platform/infrastructure/src/main/java/io/github/susongyan/redisops/platform/infrastructure/persistence/) 持有意图、派单、审计和任务版本。
- [共享契约](../redis-ops-sync-contract/) 限定状态和策略。[Worker 持久层](../redis-ops-sync-worker/sync-service/src/main/java/io/github/susongyan/redisops/worker/persistence/) 自行执行条件 SQL。[运行时](../redis-ops-sync-worker/sync-service/src/main/java/io/github/susongyan/redisops/worker/runtime/) 持有连接与线程。[协议层](../redis-ops-sync-worker/sync-protocol/) 负责二进制、复制、RDB 与命令规划，不依赖 Platform。
- 适用顺序为 [076 元数据 CAS](adr/ADR-076-sync-cursor-cas.md)、[077 定向领取](adr/ADR-077-sync-platform-dispatch.md)、[078 发送窗口](adr/ADR-078-sync-target-pipeline.md)、[079 结束边界](adr/ADR-079-sync-finish-boundary.md)、[080 后台刷盘与 ACK](adr/ADR-080-sync-async-flush-ack.md)、[081 MEMORY](adr/ADR-081-sync-memory-stream.md)、[082 目标限速](adr/ADR-082-sync-target-rate.md)。080 文档状态仍为进行中，以下只描述代码中存在的路径。旧图中的自主抢占、每批 WATCH、写 pending、MEMORY 先落盘和全任务共享 Cluster 速率均不再适用。

## 1　控制权与启动

![预检与启动](images/sync-worker-seq-start.svg)

| 事实 | 写者与条件 | 不能据此推断 |
|---|---|---|
| sync_task.version、desired_action、full_sync_epoch | Platform SyncService 按 If-Match 和幂等请求更新状态及 async_job。Worker 状态回报也用版本条件 | 请求成功不代表复制已开始。版本、全量轮次与租约代次不可替换 |
| sync_worker_registry | WorkerHeartbeat 以稳定实例名更新，进程 owner 追加 UUID，含 IP、管理端口、容量和位置 | 注册心跳不授予写权限，同名新进程不证明旧盘存在 |
| sync_task.dispatch_owner、dispatch_kind、dispatch_until、dispatch_job_id | SyncDispatcher 调 SyncDispatchService.dispatch，MySQL RR 短事务锁调度行，跳过已锁轮次，先计已领任务和有效预留，再条件写入。CONTROL 绑定 job，RECOVER 不带 job | 只有被派进程能领取，派单本身不代替领取 |
| async_job | WorkerControlJobMapper.claimRouted 仅选到期可领且派单有效、类型与当前进程匹配的行。独立 control token 续期、完成和重试。容量不足延后，不消耗普通失败预算 | 同一进程的两次领取也不能复用 token |
| sync_runtime | WorkerMyBatisSyncRepository.claimRuntime 锁意图并校验资格，CONTROL 可确保 runtime 行存在，RECOVER 需已过期旧租约且同事务消费派单。新 runtime_id、owner、fencing_generation 及 lease_until 约束续租、释放和运行观测 | generation 增长不会撤销已发 socket 请求，状态摘要不替代 Redis 恢复证据 |
| 目标元数据 | 每源通道的 fence 和 checkpoint。校验旧值后发布新代次，业务回复满足后再推进游标 | 不保证业务写和 CAS 一起成功，也不能从 MySQL 或源 ACK 重建丢失的目标游标 |

**选址**。SyncDispatchService.allowed/select 在有效租约下优先保持实际归属，fresh 的手工实例约束按稳定名匹配。已准备任务可以继承预检指派，清除须 clearWorkerAssignment。过期后考虑同进程和原实例盘亲和，旧进程无新心跳、上轮未领取授权则降优先级，随后按容量负载、名称排序。region/idc 只展示。Worker 无未指派兜底。检查 SyncDispatchMapper、WorkerPolicySql 和 WorkerMyBatisControlJobRepositoryTest。

**预检**。新建仅 FULL_AND_INCREMENTAL。SyncPrecheckExecutor.inspect 逐项检查不同资产、活动状态、版本、DB、拓扑、策略、连接、重置模式、协议大小及 SPOOL / HYBRID 空间。命令历史、降级风险、目标已有数据、复制输出缓冲和抽样是风险提示，不能证明未来每条都可回放。DR 校验 major.minor，迁移降级需显式放开。读报告顺序与执行顺序有别，RESERVED_NAMESPACE 最后执行。带 current 校验的控制预检可在其他必需检查通过后清理失效任务的保留键，删除前复核所有者与控制权。未知归属或活跃冲突阻断。不能把这一入口描述为完全只读。见 SyncPrecheckReservedKeysTest、SyncPrecheckDowngradeRiskTest。

**START**。SyncService.requestStart 检查 READY、十分钟内通过的报告、writeFenced=true 和预检一致的目标策略。已有轮次需输入 confirmTaskNo 并显式指定策略，核对手工指派、清空冲突并分配新 epoch。NativeSyncCoordinator.start/startFresh 拒绝缺失或错轮次，延后领取再查有效期。NativeSyncRunnerManager.prepare 先占本地槽、领取 runtime、纳入续租，再进行耗时准备。startPrepared 复核当前意图、租约和 START 报告。PRESERVE 默认不清库，仍会清理符合条件的自有保留元数据，业务同名键可能覆盖，源已删除的旧键可能残留。FLUSH 要求 allowTargetFlush 和冲突检查。TargetResetter 按实时主节点遍历，首次 DBSIZE 后、首条 FLUSHDB 前用独立事务 beginTargetFlush 记录 flush_started_epoch，逐主再查意图和租约。中途失败可能只清了部分节点，已有登记不足以证明结果，禁止自动再清一次。目标隔离、备份和变更确认由操作人落实，writeFenced 字段不能阻断外部业务流量。见 NativeSyncCoordinatorTest、TargetResetterTest。

### 状态与并发

- WorkerSyncTransitionPolicy 的常规链为 CREATED → CHECKING → READY → STARTING → FULL_SYNCING → INCR_SYNCING ↔ CAUGHT_UP。部分恢复可直达增量。检查失败可从 FAILED 重新预检，BLOCKED 需核对原因。两者不能按重试次数推断目标是否生效。
- FULL_SYNCING、INCR_SYNCING、CAUGHT_UP 可经 PAUSING → PAUSED → RESUMING。旧 RESTART_FULL 被拒，重新全量走人工预检和 START。调速不能覆盖过渡中的意图。INCR_SYNCING 或 CAUGHT_UP 可走 STOPPING → FINISHED。取消到 CANCELLED 的可用状态以控制器和状态策略为准，FINISHED、CANCELLED 无后继。详见 WorkerSyncTransitionPolicyTest。
- Spring 定时池默认 2。SyncControlWorker 轮询，按任务防后台动作重叠，预检有独立并发上限，START 用虚拟线程，其他动作可能占用轮询线程。每个作业另有续租虚拟线程。NativeSyncRunnerManager 有独立单线程 fixedDelay 轮询续租，准备中计入容量。活暂停仍占槽，已拆连接的 runner 可仍持租。容量和租约不是同一个计数。见 RunnerSlotOccupancyTest、SyncControlWorkerTest。
- StandaloneSyncTaskRunnerFactory.create 在任一端为 Cluster 时选 ClusterSyncTaskRunner，其他使用 StandaloneSyncTaskRunner，Sentinel 由 RedisDataEndpointResolver 解析。Standalone 一个、Cluster 每源通道一个两线程池，流式模式不要求两个线程都活跃。Cluster 每源可用任务全量并发数，池的线程数、队列、网络和内存随通道数放大，不能用 max-concurrent-tasks 当作线程数。ACK、刷盘、目标节点读写另有虚拟线程。

## 2　全量路径及共同的对象边界

![落盘全量](images/sync-worker-seq-spool.svg)

SPOOL 按任务、轮次与通道组织本机文件。握手后先接收 RDB，完成边界检查后可向源确认基准并并行追加增量。本地文件仅服务本次运行，重建执行者时从目标确认位置续接，禁止重放旧段或 RDB。用 EncryptedSpool 核对分段、长度、完整性与开关，名称不说明启用加密。运行中逐批检查跨段、跨批与批内连续性。不能拼接另一代的尾段，也不能按字节占用推导复制位点。见 EncryptedSpoolEpochLayoutTest、EncryptedSpoolTest。

![内存全量](images/sync-worker-seq-memory.svg)

MEMORY 在 RdbTransferInput 有界流上直接解析并写目标，无任务 RDB、命令段或接收时间 sidecar。校验 RDB 与长度或 EOF 标记、排空该通道写入并确认基准游标，才进入增量。可能先写入后发现尾部错误。增量由源应用线程按需拉取，慢目标直接反压复制链路。暂停或重启没有持久本地积压兜底。旧版 MEMORY 升级前先排空并停旧执行者，不依赖新代码接续旧格式。见 RdbTransferInputTest、MemoryBackpressureTest。

HYBRID 采用 MEMORY 全量路径。确认目标基准后才 ACK 快照并开始接收增量，此后使用与 SPOOL 相同的独立接收和运行期分段。全量期间监控源输出缓冲。三模式缺少有效基准时都禁止自动重取或重放 RDB。

共同约束由 RdbStreamParser、TargetEncodingResolver、FullRestorePool、ClusterFullRestorePool、SplitKeyRestoreWriter 实现。按目标能力选择 RDB 编码，检查数据库、二进制过滤、保留域、过期和 Function 兼容。常规 RESTORE REPLACE 使用绝对到期语义。条数、编码字节、在途和事务上限分别控制。可拆大集合需策略允许，按元素写临时键，最终在同槽切换并处理到期，单元素仍受限。整值回退受 hard cap，流式集合另受 stream cap。MODULE_2 等按策略失败或跳过，未知编码不能盲跳。降级编码不能保证未来所有命令兼容。出现 skipped、fallback 或部分恢复错误要按事件和校验任务对账。全量池进度只用于观察，不是断点提交。参照 RdbStreamParserSplitTest、RdbLegacyEncoderTest、FullRestoreQueueBudgetTest、SplitKeyRestoreWriterTest。

## 3　复制与确认

![增量确认](images/sync-worker-seq-ack.svg)

1. SourceReplicationSession 区分 FULLRESYNC 与 CONTINUE，核对 replId、复制字节和所选 DB。偏移按协议字节累计，续传请求要区分最后完整字节与下一字节。ReplicationCommandReader 限制单帧和参数数；SourceTransactionAssembler 另限事务条数、字节。命令、片段、整组和事务不是同一个提交单位。
2. 新建默认 v3，历史缺策略走 strict v1。v2 开放已规划多键，v3 才支持源 MULTI/EXEC，版本门禁也有差异。CommandPlanner、MultiKeyCommandPlanner、SourceTransactionPlanner 依据 KeyFilter、额外禁令、目标槽和安全拆分能力决策。跨范围事务、跨槽不可等价操作、未知脚本及增量 FLUSH 系列不能静默放行。事务不跨 EXEC 提交，Cluster 同槽成组不代表跨节点事务。旧源相对到期由 RelativeExpiryRewriter 结合源时钟和命令接收时刻处理，落盘模式由 ReceiveTimeJournal 维持回放时间依据。接收时刻只能近似源写入时刻。EXPIRE 类转 PEXPIREAT，目标 ≥6.2 可用 SET PXAT，旧目标可能拆 SET 和 PEXPIREAT，NX 或 GET 等不安全拆分保留相对时间。无时钟时仅计候选，日志缺失可能使用估算，核对过期差异。见 SourceTransactionPlannerTest、RelativeExpiryRewriterTest。
3. IncrementalInbox 接收完整帧。SPOOL 与 HYBRID 每通道独立刷盘，时间、切段和字节触发可合并。同步模式每次追加刷，异步模式 force 成功只发布已覆盖的完整记录，未刷段不得回收。处于事务外达到读取高水可停读，硬限仍独立。MEMORY 没有独立持久化上界。源 ACK 发送线程检查本地租约，增量 ACK 受本连接接收上界和目标已确认 C 限制。刷盘和应用可交叠，force 或延迟提交的过滤批次都不能单独推进 ACK。首次快照握手另计。
4. 对完全过滤的批次，DeferredCursor 允许应用位点先走，随携带批次、约 5 秒空闲或暂停、结束、排空补写。Spool 回收依据目标已确认位点，不能拿最新观测替代。DB 摘要和 RPO 判定见[指标](sync-worker-metrics.md)。

![共享窗口](images/sync-worker-seq-cluster.svg)

ClusterTargetRouter 按目标槽路由。ClusterTargetChannels 每任务每目标 Master 一个共享业务通道，队列加在途计入命令容量。组内不插队，可分次发送、跨组合并刷新。收到一条完整 RESP 回复即释放一格，错误回复也释放但不算成功。OPS 及目标 RESP 字节按该 Master 收费，广播逐节点、重发重新计算。任务总速率可随活跃 Master 数增加。单目标增量走单目标节流。限速不替代字节保护。

ClusterWriteWindow 允许同一可重放族的一对一连续写预读。其他命令保留批次边界。后组先成功只能暂存，按源提交连续前缀，锚点与目标业务槽分离。TargetCommandSession 使用 EVAL 在同槽比较原始 fence、原始 checkpoint 后更新元数据，不能重编码旧字节再比较。首次及重连读取，连接内可复用已确认状态。CursorDecision 检查 owner、epoch 和 generation，游标更靠前则跳过，等位点旧代可仅抬代次。业务写与 CAS 分两步，单机也存在窗口，不能承诺 exactly-once。见 ClusterTargetChannelsTest、ClusterWriteWindowTest、TargetCursorPipelineTest、CursorDecisionTest。

## 4　暂停、失联及不确定结果

![暂停恢复](images/sync-worker-seq-pause.svg)

所有通道进入增量后，暂停关闭新派发、接收、握手和 ACK。处理在途回复与延迟游标，断源并隔离队列。确认不了则暂停未确认。未完成全量只能保留原会话原地续跑。整任务恢复要求全部原通道确认身份、连续性并收到 CONTINUE 后才应用。FINISH 排空已接收内容，CANCEL 无排空保证。

![失租与接管](images/sync-worker-failure-takeover.svg)

LeaseGuard 使用单调时钟，续期按请求耗时扣减后再扣安全余量。超时或撤销不可复活，旧进程停止读取、ACK 和新写。DB 时钟决定另一进程何时能领取，调度与恢复另有等待。新 fence 阻止旧代元数据确认，不能撤销旧在途业务写。停机共享 shutdown-drain-ms，排空超时按未知处置。NativeSyncRecoveryWorker.recoverExpiredRuntimes 只处理本进程已获授权且存在容量的任务，STARTING 恢复核对清空登记，不能重新授权全量。见 LeaseGuardTest、NativeSyncRunnerManagerTest、NativeSyncRecoveryWorkerTest。

![主节点变化](images/sync-worker-seq-gap.svg)

Sentinel 每 3 秒、Cluster 每 5 秒异步查主，失败不推定换主。核对本轮 STARTING 后原通道和完整槽集，缺失或改变即阻断。同槽换主需从目标 C 核验复制历史、角色、backlog，PSYNC C+1。MOVED / ASK 不证明未发出。缺口或无基准禁止自动全量。人工重做要重新预检、核对残留与清空登记并确认新轮次。目标切主可能丢失已回包数据，仍须对账。

![业务或游标丢回包](images/sync-worker-seq-loss.svg)

| 路径 | TargetBatchApplier 与路由器的重试上限 |
|---|---|
| 两端非 Cluster | StandaloneSyncTaskRunner 使用默认最多一次业务重发。SessionBatch 普通 Pipeline，源事务用 MULTI/EXEC，已知部分拒绝阻断。丢业务回复而游标未推进时整批重发可能重复 INCR、追加等 |
| Cluster 源到单目标 | ClusterSyncTaskRunner.applyIncremental 构造 maxResends=0。重建连接不增加业务预算 |
| Cluster 目标 | 已确认组留在本批内。明确未发送或可重试拒绝仍受预算限制。共享组部分成功遇暂态拒绝、或可能写出后断线，不能同族安全重放则阻断。永久错误不靠重试解决 |
| 业务收齐而元数据回包丢失 | 重新读取状态并比对预期，已达则确认，需补游标时不重复业务。常规网络重建预算 3。SPOOL 已有可信 previous 且识别为传输中断时可等待重连或读控制态，写尝试仍有界。失租、错代、旧 pending 或不可证回退停止 |

进程崩溃会丢失内存中的分组确认。旧游标不证明后续业务未生效，不能据此盲目恢复非幂等写。见 TargetBatchApplierFailureTest、ClusterBatchRecoveryRedisTest 和 [故障手册](sync-worker-failure-takeover.md)。测试名是回归入口，实际执行子集另见验收记录。
