# Architecture Decision Records

- [ADR-091 三种缓冲模式统一开放](ADR-091-sync-three-modes.md)

- [ADR-083 TTL 治理在写入时检查过期条件](ADR-083-ttl-conditional-write.md)
- [ADR-088 同步恢复前验证日志、槽集合和本轮预检](ADR-088-sync-recovery-continuity.md)
- [ADR-087 暂停断开增量源连接并主动检查复制源](ADR-087-sync-pause-and-master-probe.md)
- [ADR-086 增量 Spool 只用于运行期缓冲](ADR-086-sync-runtime-spool.md)
- [ADR-085 全量失败后由人工重新启动](ADR-085-sync-manual-full-restart.md)
- [ADR-084 全量流式导入，增量使用 Spool](ADR-084-sync-hybrid-buffer.md)
- [ADR-082 增量限速按目标 Master 生效](ADR-082-sync-target-rate.md)
- [ADR-081 MEMORY 流式同步与目标通道容量](ADR-081-sync-memory-stream.md)
- [ADR-080 源通道后台刷盘与复制 ACK](ADR-080-sync-async-flush-ack.md)
- [ADR-079 普通同步结束与主备切换分开确认](ADR-079-sync-finish-boundary.md)
- [ADR-078 Cluster 增量 Pipeline 按目标 Master 滑动](ADR-078-sync-target-pipeline.md)
- [ADR-077 Platform 派单，Worker 定向领取](ADR-077-sync-platform-dispatch.md)
- [ADR-076 增量确认时原子比较目标元数据](ADR-076-sync-cursor-cas.md)
- [ADR-075 Cluster 增量共用目标通道，发送与重放分开判断](ADR-075-sync-shared-command-transport.md)
- [ADR-074 Worker 预检任务并发显式配置](ADR-074-sync-precheck-concurrency.md)
- [ADR-073 运行租约过期后优先尝试原实例](ADR-073-sync-recovery-affinity.md)
- [ADR-072 自动接管启动失败后保留过期租约记录](ADR-072-sync-takeover-retry.md)
- [ADR-071 暂停中失去运行实例时保留恢复边界](ADR-071-sync-orphaned-pause.md)
- [ADR-070 启动和重新全量不阻塞其他任务的控制轮询](ADR-070-sync-start-dispatch.md)
- [ADR-069 Cluster 增量写入按任务共享目标通道](ADR-069-sync-target-channels.md)
- [ADR-068 同一目标库的清空冲突检查](ADR-068-sync-target-flush-conflict.md)
- [ADR-067 Worker 位置仅作预留字段](ADR-067-sync-worker-preference.md)
- [ADR-066 清空目标库时的中断恢复](ADR-066-sync-flush-recovery.md)
- [ADR-065 同步 Worker 心跳上报部署位置](ADR-065-sync-worker-location.md)
- [ADR-064 各 Spool 独立执行定时刷盘](ADR-064-spool-flush-isolation.md)
- [ADR-063 预检独立执行与控制作业续租](ADR-063-sync-control-precheck-lease.md)
- [ADR-062 已确认清空目标库时省去启动前本任务旧键扫描](ADR-062-sync-flush-preparation.md)
- [ADR-061 Cluster 收发以逻辑批次为界](ADR-061-cluster-pipeline-window.md)
- [ADR-060 按实际目标节点并发和 Spool 高水位回收](ADR-060-sync-master-fanout.md)
- [ADR-059 SPOOL 增量期间隔离目标断联](ADR-059-spool-target-outage.md)
- [ADR-058 全量启动和重启的执行资格](ADR-058-fresh-start-ownership.md)
- [ADR-057 Cluster 增量按目标 Master 并发写入 SET](ADR-057-cluster-parallel-set.md)
- [ADR-056 Cluster 增量在同一批内重叠分块收发](ADR-056-cluster-incremental-pipeline.md)
- [ADR-055 任务级可选的增量内存直通：追平之后增量命令只在内存里转接，不再落盘](ADR-055-task-level-memory-incremental-buffer.md)
- [ADR-054 砍掉增量内存队列：读线程只写 spool，写线程只用游标回放](ADR-054-spool-only-incremental-inbox.md)
- [ADR-053 相对 TTL 命令按源端时钟改写为绝对过期时间](ADR-053-absolute-expiry-rewriting.md)
- [ADR-052 恢复先续传探测，源端无法续传的通道在本 epoch 内重做全量](ADR-052-resume-continuation-probe-and-channel-full-redo.md)
- [ADR-051 增量复制帧、参数、事务与 Spool 限额解耦与链路加固](ADR-051-incremental-replication-frame-and-transaction-limits.md)
- [ADR-050 并发槽位与租约解耦，以及控制作业等待延后](ADR-050-slot-accounting-and-control-job-deferral.md)
- [ADR-049 限速按批计，队列满时读线程改写 spool](ADR-049-batch-pacing-and-spool-overflow.md)
- [ADR-048 spool 组提交，以及回放与清理提速](ADR-048-spool-group-commit.md)
- [ADR-047 本地 spool 目录绑定 full_sync_epoch](ADR-047-epoch-bound-spool-directory.md)
- [ADR-046 目标端 `FLUSH` 改用实时拓扑解析并禁止零节点静默成功](ADR-046-target-flush-live-topology.md)
- [ADR-045 降级迁移增量阶段按目标端版本改写业务命令](ADR-045-downgrade-incremental-rewriting.md)
- [ADR-044 补齐命令表缺口，并收口预检查的历史命令风险](ADR-044-command-table-gaps.md)
- [ADR-043 去掉写向源端的 RPO 心跳，改用只读的复制偏移水位](ADR-043-source-offset-watermark.md)
- [ADR-042 迁移任务可从高版本迁到低版本，预检查改为列明风险](ADR-042-downgrade-migration-precheck.md)
- [ADR-041 全量负载按目标端版本编码，失败原因完整记录](ADR-041-target-version-payload-encoding.md)
- [ADR-040 目标侧两键模型与不确定批次的重放语义](ADR-040-target-two-key-replay-model.md)

ADR-040 onward are the sync-worker decisions kept in the `redis-ops-sync` split repository and
flowed back here; ADR-001 to ADR-039 were written in this repository.

- [ADR-039 同步跳过日志与任务事件携带 Redis Key 名](ADR-039-key-names-in-operational-logs.md)
- [ADR-038 用户触发的长任务在接收实例进程内执行](ADR-038-in-process-local-job-runner.md)
- [ADR-037 数据库会话时区交由数据库自身决定](ADR-037-database-session-timezone.md)
- [ADR-036 只读执行记录删除](ADR-036-read-only-record-deletion.md)
- [ADR-035 分析扫描自动优先副本](ADR-035-replica-advisory-scans.md)
- [ADR-034 命令目录按行协调](ADR-034-console-row-locking.md)
- [ADR-033 Cluster 无 Key 只读命令自动路由](ADR-033-console-keyless-reads.md)

- [ADR-032 Console 手动分组与独立命令策略](ADR-032-flat-console-catalog.md)

- [ADR-031 Console 命令树与逐次确认](ADR-031-console-command-tree.md)

- [ADR-027 治理预检可跳过与可暂停](ADR-027-governance-optional-preflight.md)
- [ADR-028 同步任务与主备关系的 IDC 校验边界](ADR-028-sync-idc-validation-boundary.md)
- [ADR-029 运维集群详情直接显示 Redis 密码](ADR-029-controlled-redis-password-reveal.md)
- [ADR-030 同步预检以实时 Redis 版本为准](ADR-030-live-sync-version-precheck.md)

- [ADR-026 Redis 5.0 源事务同步](ADR-026-redis5-source-transactions.md)

- [ADR-025 业务 Key 过滤与同步命令语义扩展（Accepted，分阶段实施）](ADR-025-sync-command-semantics.md)

- [ADR-024 审计变更详情](ADR-024-audit-change-details.md)

- [ADR-023 数据库命令准入与通用执行](ADR-023-database-command-admission.md)

- [ADR-022 操作身份快照](022-actor-snapshots.md)

ADR 记录会长期影响代码结构、运行方式、安全边界或迁移成本的决策。每个 ADR 一经接受不修改
历史结论；若需要改变，新增一个 superseding ADR，并在旧记录中链接。

实现专题：[Phase 2：采集、风险扫描与告警](../phase2-collector-risk-alert.md)。

## 状态

- `Proposed`：待讨论，不能作为实现依据。
- `Accepted`：已作为当前架构约束。
- `Superseded`：已被后续 ADR 取代，但保留历史原因。
- `Deprecated`：不再推荐，但尚未完全移除。

## 索引

| ADR | 状态 | 决策 |
|---|---|---|
| [ADR-020](ADR-020-author-package-prefix.md) | Accepted | 作者命名空间与 Maven groupId 统一 |
| [ADR-001](ADR-001-modular-monolith-and-separate-sync-worker.md) | Accepted | 模块化单体控制面与独立 Sync Worker |
| [ADR-002](ADR-002-mysql-lease-control-plane.md) | Accepted | 共享 MySQL 租约控制面与目标 Redis 最终 fence |
| [ADR-003](ADR-003-cluster-owned-encrypted-connection-secret.md) | Accepted | 集群内置加密连接秘密 |
| [ADR-004](ADR-004-fail-closed-sync-safety.md) | Accepted | 同步失败关闭与人工确认重建 |
| [ADR-005](ADR-005-utc-persistence-time-semantics.md) | Accepted | UTC 持久化时间语义 |
| [ADR-006](ADR-006-data-validation-sampling-and-big-key-safety.md) | Superseded | 数据校验采用抽样与大 Key 安全降级 |
| [ADR-007](ADR-007-validation-key-retention-for-remediation.md) | Accepted | 差异保留 Key 名称用于排障与数据订正 |
| [ADR-008](ADR-008-phase2-collector-and-observability.md) | Accepted | Phase 2 内置 Collector 与 Prometheus 指标边界 |
| [ADR-009](ADR-009-internal-key-retention-for-risk-and-slowlog.md) | Accepted | 企业内部风险扫描与慢日志保留原始 Key |
| [ADR-010](ADR-010-phase3-quality-governance.md) | Accepted | Phase 3 质量治理采用 Dry Run 与审批门禁 |
| [ADR-012](ADR-012-model-agnostic-ai-agent-integration.md) | Accepted | AI 分析采用模型无关抽象，A2A/ACP 通过适配器接入 |
| [ADR-015](ADR-015-analysis-advisory-delivery.md) | Accepted | 按请求触发辅助分析，外部失败直报，结果仅供人工参考 |
| [ADR-016](ADR-016-task-worker-observability.md) | Accepted | 任务级 Worker 实例、机器 IP 与租约状态观测 |
| [ADR-017](ADR-017-bounded-key-distribution.md) | Accepted | Platform 内按需执行、有界内存的 Key 分布分析 |
| [ADR-018](ADR-018-scan-batch-throttling.md) | Accepted | 分布分析按 SCAN COUNT 与批次最小间隔限速，旧参数只读兼容 |
| [ADR-019](ADR-019-local-identity-and-authentication-extensions.md) | Accepted | 本地用户授权与企业认证扩展边界（实现进行中） |
| [ADR-020](ADR-020-local-password-minimum.md) | Accepted | 本地密码最短六个字符，保留 BCrypt 字节上限与其他认证保护 |

## 新建模板

- [ADR-014：项目内部模块和包命名](ADR-014-project-local-package-names.md)（Accepted）

- [ADR-013：最小同步契约与独立仓库构建](ADR-013-minimal-sync-contract-repositories.md)（Accepted）

```markdown
# ADR-NNN：决策标题

- 状态：Proposed
- 日期：YYYY-MM-DD
- 决策者：
- 关联契约：

## 背景

## 决策

## 后果

## 替代方案与取舍

## 落地与验证
```

- [ADR-089 治理写入互斥和不可逆操作记账](ADR-089-governance-writer.md)
- [ADR-090 清理身份保护与按名授权](ADR-090-cleanup-mode.md)
